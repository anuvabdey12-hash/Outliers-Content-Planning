"""Persistent RAW DUMP filing and Review Collaterals approval workflows."""

from __future__ import annotations

import hashlib
import os
import re
import threading
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from .google_drive import DriveError, GoogleDriveManager, download_telegram_file
from .models import Status, utc_now
from .notion import NotionClient, NotionError
from .service import WorkflowError
from .storage import SQLiteStore

CONTENT_TYPES = ("Poster", "Reel", "After movie", "Carousel", "Other")
PLATFORMS = ("Instagram", "LinkedIn", "Twitter/X", "YouTube")
NOTION_COMPLETION_FIELDS = (
    "Owner", "Content Type", "Platforms", "Post Date", "Due Date", "Place", "Priority",
    "Caption_IG", "Caption_LI", "Caption_TW", "Notes",
)


class PipelineError(RuntimeError):
    """User-facing pipeline validation or integration failure."""


class ContentPipeline:
    def __init__(self, bot: Any, store: SQLiteStore) -> None:
        self.bot = bot
        self.store = store
        self.drive = GoogleDriveManager()
        self.notion = NotionClient()
        self.owner_options = tuple(
            value.strip() for value in os.getenv("CONTENT_OWNER_OPTIONS", "").split(",") if value.strip()
        )
        self.timezone = ZoneInfo(os.getenv("CONTENT_TIMEZONE", "Asia/Kolkata"))
        self._session_locks: dict[str, threading.RLock] = {}
        self._session_locks_guard = threading.Lock()

    def _session_lock(self, session_id: str) -> threading.RLock:
        with self._session_locks_guard:
            lock = self._session_locks.get(session_id)
            if lock is None:
                lock = threading.RLock()
                self._session_locks[session_id] = lock
            return lock

    @staticmethod
    def _session_id(chat_id: int, message_id: int) -> str:
        return hashlib.sha256(f"{chat_id}:{message_id}".encode()).hexdigest()[:10]

    def _save(self, session_id: str, session: dict[str, Any]) -> None:
        session.setdefault("owner_user_id", int(session.get("source", {}).get("user_id", 0)))
        if "status" not in session:
            session["status"] = self._session_status(session)
        self.store.save_workflow_session(session_id, session, utc_now())
        if session.get("batch_id"):
            values: dict[str, Any] = {"status": session["status"]}
            for field, key in (("year_name", "year_folder"), ("event_name", "event_folder"),
                               ("notion_page_id", "notion_page_id"), ("notion_page_url", "notion_page_url"),
                               ("task_name", "task_name"), ("content_id", "content_id")):
                if session.get(field):
                    values[key] = session[field]
            if session.get("drive_file_ids") or session.get("drive_links"):
                prefix = "edited" if session.get("kind") == "edited_review" else "raw"
                values[f"{prefix}_drive_file_ids"] = session["drive_file_ids"]
                values[f"{prefix}_drive_links"] = session.get("drive_links", [])
            self.store.update_batch(session["batch_id"], **values)

    @staticmethod
    def _session_status(session: dict[str, Any]) -> str:
        if session.get("status") in {"active", "completed", "cancelled"}:
            return session["status"]
        phase = session.get("phase")
        if phase == "cancelled":
            return "cancelled"
        if phase in {"deleted", "rejected"} or (phase == "done" and not session.get("notion_warning")):
            return "completed"
        return "active"

    @staticmethod
    def _source(message: dict[str, Any]) -> dict[str, Any]:
        return {
            "chat_id": int(message["chat"]["id"]),
            "message_id": int(message["message_id"]),
            "thread_id": message.get("message_thread_id"),
            "user_id": int(message.get("from", {}).get("id", 0)),
            "username": message.get("from", {}).get("username"),
            "first_name": message.get("from", {}).get("first_name", ""),
        }

    @staticmethod
    def _media(message: dict[str, Any]) -> dict[str, Any] | None:
        if message.get("photo"):
            return {"file_id": message["photo"][-1]["file_id"], "kind": "photo", "mime_type": "image/jpeg"}
        for kind in ("video", "animation", "document", "audio", "voice"):
            value = message.get(kind)
            if value:
                return {
                    "file_id": value["file_id"],
                    "kind": kind,
                    "file_name": value.get("file_name"),
                    "mime_type": value.get("mime_type"),
                }
        return None

    @classmethod
    def _media_items(cls, messages: list[dict[str, Any]]) -> list[dict[str, Any]]:
        result = []
        for message in messages:
            media = cls._media(message)
            if media:
                result.append({**media, "source_message_id": int(message["message_id"])})
        return result

    def begin_intake(
        self, message: dict[str, Any], update_id: int, brief: str | None = None,
        album_messages: list[dict[str, Any]] | None = None, generate_batch: bool = True,
    ) -> None:
        source = self._source(message)
        session_id = self._session_id(source["chat_id"], source["message_id"])
        with self._session_lock(session_id):
            self._begin_intake_locked(message, update_id, brief, album_messages, generate_batch)

    def _begin_intake_locked(
        self, message: dict[str, Any], update_id: int, brief: str | None = None,
        album_messages: list[dict[str, Any]] | None = None, generate_batch: bool = True,
    ) -> None:
        source = self._source(message)
        session_id = self._session_id(source["chat_id"], source["message_id"])
        if self.store.get_workflow_session(session_id):
            return
        caption = (brief if brief is not None else message.get("caption") or message.get("text") or "").strip()
        media_items = self._media_items(album_messages or [message])
        batch = None
        intake_drop = self.bot.is_intake_location(source["chat_id"], source.get("thread_id"))
        if generate_batch and intake_drop and (media_items or (caption and not caption.startswith("/"))):
            batch = self.store.create_batch(
                source["user_id"], source["chat_id"], source.get("thread_id"), source["message_id"], utc_now(),
            )
        media = media_items[0] if media_items else None
        title = caption[:90] if caption else (media.get("file_name") if media else "Idea from Telegram")
        session: dict[str, Any] = {
            "kind": "raw_intake", "phase": "loading_events", "destination": "raw",
            "source": source, "media": media, "media_items": media_items,
            "caption": caption, "title": title, "owner_user_id": source["user_id"], "status": "active",
            "batch_id": batch.get("batch_id") if batch else None,
            "update_id": update_id,
        }
        self._save(session_id, session)
        sent = self._send_flow_card(
            session, f"{self._breadcrumb(session)}\n⏳ Loading Drive folders...",
            {"inline_keyboard": []},
        )
        session["dialog_message_id"] = int(sent["message_id"])
        self._save(session_id, session)
        self._show_root_folders(session_id, session)

    def begin_final_dispatch(
        self, message: dict[str, Any], update_id: int,
        album_messages: list[dict[str, Any]] | None = None,
    ) -> None:
        source = self._source(message)
        session_id = self._session_id(source["chat_id"], source["message_id"])
        with self._session_lock(session_id):
            if self.store.get_workflow_session(session_id):
                return
            messages = album_messages or [message]
            media_items = self._media_items(messages)
            if not media_items:
                return
            caption = "\n".join(
                str(item.get("caption") or item.get("text") or "").strip()
                for item in messages if (item.get("caption") or item.get("text"))
            )
            replied_text = str((message.get("reply_to_message") or {}).get("text", ""))
            content_match = re.search(r"\bCNT-[a-z0-9][a-z0-9-]*\b", f"{caption}\n{replied_text}", re.IGNORECASE)
            content_id = content_match.group(0) if content_match else None
            submitter = f"telegram:{source['user_id']}"
            if content_id:
                try:
                    item = self.bot.service.get(content_id)
                except WorkflowError as exc:
                    self.bot.send_message(
                        source["chat_id"], f"Could not find {content_id}: {exc}",
                        message_thread_id=source.get("thread_id"),
                        reply_to_message_id=source["message_id"],
                    )
                    return
            else:
                title = caption or media_items[0].get("file_name") or "Final dispatch media"
                title = re.sub(r"\bCNT-[a-z0-9][a-z0-9-]*\b", "", title, flags=re.IGNORECASE).strip() or "Final dispatch media"
                item = self.bot.service.create(
                    title[:90], "telegram_final_dispatch", submitter,
                    idempotency_key=f"final-dispatch:{source['chat_id']}:{source['message_id']}",
                    status=Status.APPROVED, approver="manual final review", approved_at=utc_now(),
                    source_metadata={"telegram_final_dispatch": source}, brief=caption or None,
                )
                content_id = item.content_id
            session: dict[str, Any] = {
                "kind": "final_dispatch", "phase": "loading_events", "destination": "edited",
                "source": source, "media": media_items[0], "media_items": media_items,
                "caption": caption, "title": item.title, "content_id": content_id,
                "owner_user_id": source["user_id"], "status": "active", "update_id": update_id,
            }
            self._save(session_id, session)
            sent = self._send_flow_card(
                session, f"{self._breadcrumb(session)}\n⏳ Loading Drive folders...",
                {"inline_keyboard": []},
            )
            session["dialog_message_id"] = int(sent["message_id"])
            self._save(session_id, session)
            self._show_root_folders(session_id, session)

    def handle_new_message(self, message: dict[str, Any], update_id: int) -> bool:
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        thread_id = int(thread_id) if thread_id is not None else None
        if self.bot.is_intake_location(chat_id, thread_id):
            text = (message.get("text") or message.get("caption") or "").strip()
            if not text and not self._media(message):
                return True
            if text.startswith("/idea"):
                _, _, brief = text.partition(" ")
                if not brief.strip():
                    self.bot.send_message(chat_id, "Usage: /idea <idea or brief>")
                    return True
                try:
                    self.begin_intake(message, update_id, brief.strip(), generate_batch=False)
                except (DriveError, NotionError, PipelineError) as exc:
                    self.bot.send_message(
                        chat_id, f"Could not start filing: {exc}",
                        message_thread_id=thread_id,
                        reply_to_message_id=int(message["message_id"]),
                    )
                return True
            try:
                self.begin_intake(message, update_id)
            except (DriveError, NotionError, PipelineError) as exc:
                self.bot.send_message(
                    chat_id, f"Could not start filing: {exc}",
                    message_thread_id=thread_id,
                    reply_to_message_id=int(message["message_id"]),
                )
            return True
        return False

    def has_active_text_prompt(self, message: dict[str, Any]) -> bool:
        user_id = int(message.get("from", {}).get("id", 0))
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        thread_id = int(thread_id) if thread_id is not None else None
        reply = message.get("reply_to_message") or {}
        return self.store.find_workflow_prompt(
            chat_id, user_id, thread_id, int(reply.get("message_id", 0)) or None,
        ) is not None

    def handle_reply(self, message: dict[str, Any]) -> bool:
        reply = message.get("reply_to_message") or {}
        user_id = int(message.get("from", {}).get("id", 0))
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        thread_id = int(thread_id) if thread_id is not None else None
        prompt = self.store.find_workflow_prompt(
            chat_id, user_id, thread_id, int(reply.get("message_id", 0)) or None,
        )
        if not prompt:
            return False
        session_id = prompt["session_id"]
        with self._session_lock(session_id):
            return self._handle_reply_locked(message)

    def _handle_reply_locked(self, message: dict[str, Any]) -> bool:
        reply = message.get("reply_to_message") or {}
        user_id = int(message.get("from", {}).get("id", 0))
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        thread_id = int(thread_id) if thread_id is not None else None
        prompt = self.store.find_workflow_prompt(
            chat_id, user_id, thread_id, int(reply.get("message_id", 0)) or None,
        )
        if not prompt:
            return False
        session_id = prompt["session_id"]
        session = self.store.get_workflow_session(session_id)
        if not session:
            self.store.delete_workflow_prompts(session_id)
            return True
        field = prompt["input_field"]
        source_thread = session["source"].get("thread_id")
        replied_to_prompt = int(reply.get("message_id", 0)) == int(prompt["prompt_message_id"])
        if not field.startswith("notion:") and thread_id != source_thread and not replied_to_prompt:
            return False
        value = (message.get("text") or "").strip()
        if field.startswith("notion:"):
            property_name = field.partition(":")[2]
            try:
                if not value:
                    raise PipelineError("Enter a value or choose Skip/Next on the card.")
                if property_name in {"Post Date", "Due Date"}:
                    value = self.notion.normalize_date(value)
                self._write_notion_value(session_id, session, property_name, value)
                self._advance_notion_form(session_id, session)
            except Exception as exc:
                error_message = self.bot.send_message(
                    chat_id, f"Could not save that Notion value: {exc}",
                    message_thread_id=message.get("message_thread_id"),
                    reply_to_message_id=int(message["message_id"]),
                    reply_markup={"force_reply": True, "selective": True},
                )
                self.store.replace_workflow_prompt(
                    session_id, int(error_message["message_id"]), chat_id, thread_id,
                    user_id, field,
                )
            return True
        try:
            if not value:
                raise PipelineError("Please reply with text.")
            if field == "root_folder_name":
                self._show_progress(session_id, session, "⏳ Creating root folder...")
                folder = self.drive.ensure_folder(value, self.drive.root_folder_id)
                session.update({
                    "year_id": folder.id, "year_name": folder.name,
                    "root_page": int(session.get("folder_page", 0)),
                    "folder_level": "subfolder", "folder_page": 0,
                })
                self._save(session_id, session)
                self._show_subfolders(session_id, session)
            elif field == "subfolder_name":
                self._show_progress(session_id, session, "⏳ Creating subfolder...")
                folder = self.drive.ensure_folder(value, session["year_id"])
                self._select_event(session_id, session, folder.id, folder.name)
            elif field == "owner":
                session["owner"] = value
                self._save(session_id, session)
                self._show_content_types(session_id, session)
            elif field == "content_type":
                session["content_type"] = value
                self._save(session_id, session)
                self._show_platforms(session_id, session)
            elif field == "post_date":
                try:
                    value = self.notion.normalize_date(value)
                except NotionError as exc:
                    raise PipelineError(str(exc)) from exc
                session["post_date"] = value
                self._save(session_id, session)
                self._show_progress(session_id, session, "⏳ Preparing QC card...")
                self._create_qc_item(session_id, session)
            self.store.delete_workflow_prompts(session_id)
        except (DriveError, NotionError, PipelineError, ValueError) as exc:
            error_message = self.bot.send_message(
                chat_id, f"Could not use that value: {exc}",
                message_thread_id=thread_id,
                reply_to_message_id=int(message["message_id"]),
                reply_markup={"force_reply": True, "selective": True},
            )
            self.store.replace_workflow_prompt(
                session_id, int(error_message["message_id"]), chat_id, thread_id,
                user_id, field,
            )
        return True

    def handle_callback(self, callback: dict[str, Any]) -> bool:
        parts = callback.get("data", "").split(":")
        if len(parts) >= 3:
            with self._session_lock(parts[2]):
                return self._handle_callback_locked(callback)
        return self._handle_callback_locked(callback)

    def _handle_callback_locked(self, callback: dict[str, Any]) -> bool:
        data = callback.get("data", "")
        if data.startswith("nm:"):
            try:
                self._handle_notion_match_callback(callback)
            except Exception as exc:
                self._show_callback_error(callback, exc, wizard=True)
            return True
        if data.startswith("nf:"):
            try:
                self._handle_notion_callback(callback)
            except Exception as exc:
                self._show_callback_error(callback, exc, wizard=True)
            return True
        if data.startswith("nt:"):
            try:
                self._handle_notion_recovery_callback(callback)
            except Exception as exc:
                self._show_callback_error(callback, exc, wizard=True)
            return True
        if data.startswith("wf:"):
            try:
                self._handle_wizard_callback(callback)
            except Exception as exc:
                self._show_callback_error(callback, exc, wizard=True)
            return True
        if data.startswith("qcv:"):
            try:
                self._handle_qc_callback(callback)
            except Exception as exc:
                self._show_callback_error(callback, exc, wizard=False)
            return True
        return False

    def _show_callback_error(self, callback: dict[str, Any], error: Exception, wizard: bool) -> None:
        message = callback.get("message", {})
        chat_id = int(message.get("chat", {}).get("id", 0))
        data = callback.get("data", "").split(":")
        session_id = data[2] if len(data) > 2 else ""
        session = self.store.get_workflow_session(session_id) if session_id else None
        if wizard and session:
            if self._session_status(session) != "active":
                self._edit_session_card(
                    session, f"{self._breadcrumb(session)}\n✅ This task is already finalized.",
                    {"inline_keyboard": []},
                )
                return
            if session.get("notion_match_pending"):
                session["notion_warning"] = str(error)
                self._save(session_id, session)
                self._show_notion_match_card(session_id, session)
                return
            markup = (
                {"inline_keyboard": self._notion_recovery_keyboard(session_id) + self._recovery_keyboard(session_id)["inline_keyboard"]}
                if session.get("drive_file_ids") and session.get("notion_warning")
                else self._recovery_keyboard(session_id)
                if session.get("phase") == "done" and session.get("drive_file_ids")
                else {"inline_keyboard": [self._nav_row(session_id)]}
            )
            try:
                error_text = f"{self._breadcrumb(session)}\n⚠️ {str(error)[:700]}"
                if session.get("drive_file_ids") and session.get("notion_warning"):
                    error_text = (
                        f"{self._breadcrumb(session)}\n✅ Saved to Google Drive: {session.get('drive_link', '')}\n"
                        f"⚠️ Notion update needs attention: {str(error)[:600]}"
                    )
                self._edit_session_card(
                    session, error_text, markup,
                )
                return
            except Exception:
                pass
        if chat_id:
            self.bot.send_message(
                chat_id, f"⚠️ {str(error)[:900]}",
                message_thread_id=message.get("message_thread_id"),
                reply_to_message_id=int(message.get("message_id", 0)) or None,
            )

    def _handle_wizard_callback(self, callback: dict[str, Any]) -> None:
        parts = callback.get("data", "").split(":", 3)
        if len(parts) < 3:
            raise PipelineError("Invalid filing action")
        _, action, session_id, value = (parts + [""])[:4]
        session = self.store.get_workflow_session(session_id)
        if not session:
            raise PipelineError("This filing session has expired")
        self._check_submitter(callback, session)
        session["last_picker_user_id"] = int(callback.get("from", {}).get("id", 0))
        if action == "dest":
            if value not in {"raw", "edited"}:
                raise PipelineError("Invalid destination bucket")
            if value == "edited" and not self._has_media(session):
                raise PipelineError("Edited QC filing needs a photo, video, or document")
            self._push_history(session, session_id)
            session["destination"] = value
            self._save(session_id, session)
            self._show_root_folders(session_id, session)
        elif action == "load":
            self._show_progress(session_id, session, "⏳ Loading Drive folders...")
            self._show_root_folders(session_id, session)
        elif action == "loadyears":
            self._show_progress(session_id, session, "⏳ Loading Drive folders...")
            self._show_root_folders(session_id, session)
        elif action == "page":
            self._show_progress(session_id, session, "⏳ Loading Drive folders...")
            self._change_folder_page(session_id, session, value)
        elif action == "rootfolder":
            self._push_history(session, session_id)
            self._show_progress(session_id, session, "⏳ Loading subfolders...")
            folder = next((f for f in self.drive.list_root_folders() if f.id == value), None)
            if not folder:
                raise PipelineError("That root folder is no longer available")
            session.update({
                "year_id": folder.id, "year_name": folder.name,
                "root_page": int(session.get("folder_page", 0)), "folder_level": "subfolder", "folder_page": 0,
            })
            self._save(session_id, session)
            self._show_subfolders(session_id, session)
        elif action == "subfolder":
            self._push_history(session, session_id)
            self._show_progress(session_id, session, "⏳ Loading bucket choices...")
            folder = next((f for f in self.drive.list_event_folders(session["year_id"]) if f.id == value), None)
            if not folder:
                raise PipelineError("That subfolder is no longer available")
            self._select_event(session_id, session, folder.id, folder.name)
        elif action == "bucket":
            if value not in {"raw", "edited"}:
                raise PipelineError("Invalid bucket")
            if value == "edited" and not self._has_media(session):
                raise PipelineError("Edited QC filing needs a photo, video, or document")
            self._push_history(session, session_id)
            session["destination"] = value
            self._show_progress(session_id, session, "⏳ Creating or opening bucket folder...")
            bucket = self.drive.ensure_bucket_folder(session["event_id"], value)
            bucket_prefix = "raw" if value == "raw" else "edited"
            session[f"{bucket_prefix}_folder_id"] = bucket.id
            session[f"{bucket_prefix}_folder_link"] = bucket.web_view_link
            self._save(session_id, session)
            self._select_bucket(session_id, session)
        elif action in {"newfolder", "newsubfolder"}:
            self._push_history(session, session_id)
            field = "root_folder_name" if action == "newfolder" else "subfolder_name"
            prompt = "Reply with the new root folder name." if action == "newfolder" else "Reply with the new subfolder name."
            self._prompt_text(session_id, session, field, prompt)
        elif action == "newyear":
            self._prompt_text(session_id, session, "root_folder_name", "Reply with the new root folder name.")
        elif action == "year":
            self._push_history(session, session_id)
            self._show_progress(session_id, session, "⏳ Loading subfolders...")
            folder = next((f for f in self.drive.list_root_folders() if f.id == value), None)
            if not folder:
                raise PipelineError("That root folder is no longer available")
            session.update({"year_id": folder.id, "year_name": folder.name, "folder_level": "subfolder", "folder_page": 0})
            self._save(session_id, session)
            self._show_subfolders(session_id, session)
        elif action == "newevent":
            self._prompt_text(session_id, session, "subfolder_name", "Reply with the new subfolder name.")
        elif action == "event":
            folder = next((f for f in self.drive.list_event_folders(session["year_id"]) if f.id == value), None)
            if not folder:
                raise PipelineError("That subfolder is no longer available")
            self._select_event(session_id, session, folder.id, folder.name)
        elif action == "recent":
            destinations = self.store.recent_destinations(int(session["owner_user_id"]))
            index = int(value)
            if index < 0 or index >= len(destinations):
                raise PipelineError("That recent destination is no longer available")
            destination = destinations[index]
            session.update({key: item for key, item in destination.items() if key != "bucket"})
            session["destination"] = destination["bucket"]
            self._show_progress(session_id, session, "⏳ Opening recent Drive destination...")
            bucket = self.drive.ensure_bucket_folder(session["event_id"], session["destination"])
            bucket_prefix = "raw" if session["destination"] == "raw" else "edited"
            session[f"{bucket_prefix}_folder_id"] = bucket.id
            session[f"{bucket_prefix}_folder_link"] = bucket.web_view_link
            self._select_bucket(session_id, session)
        elif action == "back":
            self._show_progress(session_id, session, "⏳ Returning to the previous step...")
            self._go_back(session_id, session)
        elif action == "cancel":
            self.store.delete_workflow_prompts(session_id)
            if session.get("recovery_operation") == "move":
                session.pop("recovery_operation", None)
                original = session.pop("recovery_original", {})
                session.update(original)
                session["phase"] = "done"
                self._save(session_id, session)
                self._edit_session_card(
                    session, f"{self._breadcrumb(session)}\nUpload remains at {session.get('drive_link', '')}",
                    self._recovery_keyboard(session_id),
                )
                return
            session["phase"] = "cancelled"
            session["status"] = "cancelled"
            self._save(session_id, session)
            self._edit_or_send(session, f"{self._breadcrumb(session)}\n❌ Filing cancelled.", {"inline_keyboard": []})
        elif action == "move":
            self._start_move(session_id, session)
        elif action == "delete":
            self._delete_upload(session_id, session)
        elif action == "movebucket":
            session["destination"] = value
            self._show_progress(session_id, session, "⏳ Loading Drive folders...")
            self._show_root_folders(session_id, session)
        elif action == "owner":
            self._push_history(session, session_id)
            if value == "other":
                self._prompt_text(session_id, session, "owner", "Reply with the owner name.")
            else:
                index = int(value)
                session["owner"] = self.owner_options[index]
                self._save(session_id, session)
                self._show_content_types(session_id, session)
        elif action == "type":
            self._push_history(session, session_id)
            choice = CONTENT_TYPES[int(value)]
            if choice == "Other":
                self._prompt_text(session_id, session, "content_type", "Reply with the content type.")
            else:
                session["content_type"] = choice
                self._save(session_id, session)
                self._show_platforms(session_id, session)
        elif action == "platform":
            index = int(value)
            selected = set(session.get("platforms", []))
            platform = PLATFORMS[index]
            selected.remove(platform) if platform in selected else selected.add(platform)
            session["platforms"] = [name for name in PLATFORMS if name in selected]
            self._save(session_id, session)
            self._show_platforms(session_id, session)
        elif action == "platformdone":
            self._push_history(session, session_id)
            session["phase"] = "date"
            self._save(session_id, session)
            self._show_dates(session_id, session)
        elif action == "date":
            self._push_history(session, session_id)
            self._show_progress(session_id, session, "⏳ Preparing QC card...")
            today = datetime.now(self.timezone).date()
            session["post_date"] = (today + timedelta(days=int(value))).isoformat()
            self._save(session_id, session)
            self._create_qc_item(session_id, session)
        elif action == "dateskip":
            self._push_history(session, session_id)
            session["post_date"] = None
            self._save(session_id, session)
            self._show_progress(session_id, session, "⏳ Preparing QC card...")
            self._create_qc_item(session_id, session)
        elif action == "dateother":
            self._push_history(session, session_id)
            self._prompt_text(session_id, session, "post_date", "Enter a date such as YYYY-MM-DD, DD/MM/YYYY, or Jan 07 2026.")
        elif action == "retryraw":
            if session.get("phase") not in {"raw_error", "raw_finalizing"}:
                raise PipelineError("This raw filing is not awaiting retry")
            session["phase"] = "raw_finalizing"
            self._save(session_id, session)
            self._finalize_raw(session_id, session)
        elif action == "retryfinal":
            if session.get("phase") not in {"finalization_error", "finalizing"}:
                raise PipelineError("This approval is not awaiting retry")
            session["phase"] = "finalizing"
            self._save(session_id, session)
            self._finalize_approval(session_id, session)
        elif action == "retrydispatch":
            if session.get("kind") != "final_dispatch" or session.get("phase") != "final_dispatch_error":
                raise PipelineError("This Final Dispatch filing is not awaiting retry")
            self._finalize_final_dispatch(session_id, session)
        else:
            raise PipelineError("Unknown filing action")

    def _check_submitter(self, callback: dict[str, Any], session: dict[str, Any]) -> None:
        user_id = int(callback.get("from", {}).get("id", 0))
        owner_id = int(session.get("owner_user_id", session["source"]["user_id"]))
        qc_admin = bool(session.get("qc_message_id")) and self._is_admin_callback(callback)
        if user_id != owner_id and not qc_admin:
            raise PipelineError("🔒 Locked: Only the person who started this upload can interact with it.")
        if self._session_status(session) != "active":
            raise PipelineError("✅ This task is already finalized.")

    def _is_admin_callback(self, callback: dict[str, Any]) -> bool:
        user_id = int(callback.get("from", {}).get("id", 0))
        message = callback.get("message", {})
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        return (
            user_id in self.bot.config.admin_user_ids
            and chat_id == self.bot.config.admin_chat_id
            and self.bot.config.admin_thread_id is not None
            and thread_id == self.bot.config.admin_thread_id
        )

    @staticmethod
    def _breadcrumb(session: dict[str, Any]) -> str:
        bucket = "Edited" if session.get("destination") == "edited" else "Raw Content"
        breadcrumb = f"📍 {session.get('year_name') or '?'} › {session.get('event_name') or '?'} › {bucket}"
        if session.get("batch_id"):
            breadcrumb = f"🆔 Batch: {session['batch_id']}\n" + breadcrumb
        if session.get("kind") == "final_dispatch" and session.get("content_id"):
            breadcrumb = f"🆔 Content: {session['content_id']}\n" + breadcrumb
        count = len(session.get("media_items", []))
        return f"{breadcrumb}\n📦 {count} files" if count > 1 else breadcrumb

    @staticmethod
    def _has_media(session: dict[str, Any]) -> bool:
        return bool(session.get("media_items") or session.get("media"))

    @staticmethod
    def _nav_row(session_id: str) -> list[dict[str, str]]:
        return [
            {"text": "⬅️ Back", "callback_data": f"wf:back:{session_id}"},
            {"text": "❌ Cancel", "callback_data": f"wf:cancel:{session_id}"},
        ]

    def _push_history(self, session: dict[str, Any], session_id: str) -> None:
        snapshot = {key: session.get(key) for key in (
            "phase", "destination", "year_id", "year_name", "event_id", "event_name",
            "raw_folder_id", "raw_folder_link", "edited_folder_id", "edited_folder_link",
        )}
        history = session.setdefault("step_history", [])
        if not history or history[-1] != snapshot:
            history.append(snapshot)
            session["step_history"] = history[-12:]
        self._save(session_id, session)

    def _show_progress(self, session_id: str, session: dict[str, Any], text: str) -> None:
        self._edit_session_card(session, f"{self._breadcrumb(session)}\n{text}", {"inline_keyboard": []})

    def _edit_session_card(self, session: dict[str, Any], text: str, markup: dict[str, Any]) -> None:
        if session.get("qc_message_id"):
            self._edit_qc_card(session, text, markup)
        else:
            self._edit_or_send(session, text, markup)

    def _show_root_folders(self, session_id: str, session: dict[str, Any], reset_page: bool = True) -> None:
        self._show_folder_page(session_id, session, "root", reset_page)

    def _show_subfolders(self, session_id: str, session: dict[str, Any], reset_page: bool = True) -> None:
        self._show_folder_page(session_id, session, "subfolder", reset_page)

    def _show_folder_page(self, session_id: str, session: dict[str, Any], level: str, reset_page: bool) -> None:
        if level == "root":
            folders = self.drive.list_root_folders()
            session["folder_parent_id"] = self.drive.root_folder_id
            session["folder_level"] = "root"
            session["phase"] = "root_folders"
            title = "Choose a root folder:"
            action = "rootfolder"
            add_action = "newfolder"
            add_label = "➕ New Folder"
        else:
            parent_id = session.get("year_id")
            if not parent_id:
                raise PipelineError("Choose a root folder first")
            folders = self.drive.list_event_folders(parent_id)
            session["folder_parent_id"] = parent_id
            session["folder_level"] = "subfolder"
            session["phase"] = "subfolders"
            title = "Choose a subfolder:"
            action = "subfolder"
            add_action = "newsubfolder"
            add_label = "➕ New Subfolder"
        if reset_page:
            session["folder_page"] = 0
        page_size = 6
        total_pages = max(1, (len(folders) + page_size - 1) // page_size)
        page = max(0, min(int(session.get("folder_page", 0)), total_pages - 1))
        session["folder_page"] = page
        self._save(session_id, session)
        visible = folders[page * page_size:(page + 1) * page_size]
        rows: list[list[dict[str, str]]] = []
        if level == "root" and page == 0 and session.get("kind") != "final_dispatch":
            for index, destination in enumerate(self.store.recent_destinations(int(session["owner_user_id"]))):
                bucket_name = "Edited" if destination.get("bucket") == "edited" else "Raw"
                label = f"⚡ {destination.get('year_name', '?')} › {destination.get('event_name', '?')} › {bucket_name}"
                rows.append([{"text": label, "callback_data": f"wf:recent:{session_id}:{index}"}])
        rows.extend([[{"text": folder.name, "callback_data": f"wf:{action}:{session_id}:{folder.id}"}] for folder in visible])
        rows.append([{"text": add_label, "callback_data": f"wf:{add_action}:{session_id}"}])
        rows.append([
            {"text": "⬅️ Back", "callback_data": f"wf:page:{session_id}:back"},
            {"text": "Next ➡️", "callback_data": f"wf:page:{session_id}:next"},
            {"text": "❌ Cancel", "callback_data": f"wf:cancel:{session_id}"},
        ])
        self._edit_or_send(session, f"{self._breadcrumb(session)}\n{title} ({page + 1}/{total_pages})", {"inline_keyboard": rows})

    def _change_folder_page(self, session_id: str, session: dict[str, Any], direction: str) -> None:
        level = session.get("folder_level", "root")
        page = int(session.get("folder_page", 0))
        if direction == "next":
            session["folder_page"] = page + 1
        elif direction == "back" and page > 0:
            session["folder_page"] = page - 1
        elif direction == "back" and level == "subfolder":
            session["folder_page"] = int(session.get("root_page", 0))
            self._save(session_id, session)
            self._show_root_folders(session_id, session, reset_page=False)
            return
        else:
            session["folder_page"] = 0
        self._save(session_id, session)
        if level == "root":
            self._show_root_folders(session_id, session, reset_page=False)
        else:
            self._show_subfolders(session_id, session, reset_page=False)

    def _show_buckets(self, session_id: str, session: dict[str, Any]) -> None:
        rows = [[{"text": "📥 Raw", "callback_data": f"wf:bucket:{session_id}:raw"}]]
        rows.append([{"text": "✨ Edited", "callback_data": f"wf:bucket:{session_id}:edited"}])
        rows.append(self._nav_row(session_id))
        session["phase"] = "bucket"
        self._save(session_id, session)
        self._edit_or_send(session, f"{self._breadcrumb(session)}\nChoose the upload bucket:", {"inline_keyboard": rows})

    def _go_back(self, session_id: str, session: dict[str, Any]) -> None:
        self.store.delete_workflow_prompts(session_id)
        history = session.get("step_history", [])
        if not history:
            self._edit_or_send(session, f"{self._breadcrumb(session)}\nYou are at the first step.", {"inline_keyboard": [self._nav_row(session_id)]})
            return
        snapshot = history.pop()
        session.update({key: value for key, value in snapshot.items() if key != "phase"})
        session["step_history"] = history
        self._save(session_id, session)
        phase = snapshot.get("phase")
        if phase == "done" and session.get("recovery_operation") == "move":
            session.pop("recovery_operation", None)
            session.pop("recovery_original", None)
            session["phase"] = "done"
            self._save(session_id, session)
            self._edit_session_card(
                session, f"{self._breadcrumb(session)}\nUpload remains at {session.get('drive_link', '')}",
                self._recovery_keyboard(session_id),
            )
        elif phase in {"root_folders", "year"}:
            self._show_root_folders(session_id, session, reset_page=False)
        elif phase == "subfolders":
            self._show_subfolders(session_id, session, reset_page=False)
        elif phase == "bucket":
            self._show_buckets(session_id, session)
        elif phase == "owner":
            self._show_owners(session_id, session)
        elif phase == "content_type":
            self._show_content_types(session_id, session)
        elif phase == "platforms":
            self._show_platforms(session_id, session)
        elif phase == "date":
            self._show_dates(session_id, session)
        else:
            self._show_subfolders(session_id, session, reset_page=False) if session.get("year_id") else self._show_root_folders(session_id, session, reset_page=False)

    def _start_move(self, session_id: str, session: dict[str, Any]) -> None:
        if not session.get("drive_file_ids"):
            raise PipelineError("This item has no Drive upload to move")
        self._push_history(session, session_id)
        session["recovery_original"] = {
            key: session.get(key) for key in (
                "destination", "year_id", "year_name", "event_id", "event_name",
                "raw_folder_id", "raw_folder_link", "edited_folder_id", "edited_folder_link",
            )
        }
        session["recovery_operation"] = "move"
        session.update({"phase": "root_folders", "folder_level": "root", "folder_page": 0})
        self._save(session_id, session)
        self._show_root_folders(session_id, session)

    def _recovery_keyboard(self, session_id: str) -> dict[str, Any]:
        return {"inline_keyboard": [
            [{"text": "📁 Move Folder", "callback_data": f"wf:move:{session_id}"}],
            [{"text": "🗑️ Delete Upload", "callback_data": f"wf:delete:{session_id}"}],
        ]}

    @staticmethod
    def _notion_recovery_keyboard(session_id: str) -> list[list[dict[str, str]]]:
        return [
            [{"text": "🔄 Retry Notion Sync", "callback_data": f"nt:retry:{session_id}"}],
            [{"text": "🔗 Open Notion Manually", "callback_data": f"nt:open:{session_id}"}],
            [{"text": "⏭️ Skip Notion Log", "callback_data": f"nt:skip:{session_id}"}],
        ]

    def _delete_upload(self, session_id: str, session: dict[str, Any]) -> None:
        self._show_progress(session_id, session, "⏳ Moving upload to Drive trash...")
        for file_id in session.get("drive_file_ids", []):
            self.drive.trash_file(file_id)
        session["phase"] = "deleted"
        session["status"] = "completed"
        self._save(session_id, session)
        self._edit_session_card(session, f"{self._breadcrumb(session)}\n🗑️ Upload moved to Google Drive trash.", {"inline_keyboard": []})

    def _select_event(self, session_id: str, session: dict[str, Any], folder_id: str, name: str) -> None:
        session.update({
            "event_id": folder_id, "event_name": name,
        })
        self._save(session_id, session)
        if session.get("kind") == "final_dispatch":
            session["destination"] = "edited"
            self._show_progress(session_id, session, "⏳ Opening the event's Edited folder...")
            bucket = self.drive.ensure_bucket_folder(folder_id, "edited")
            session.update({"edited_folder_id": bucket.id, "edited_folder_link": bucket.web_view_link})
            self._save(session_id, session)
            self._finalize_final_dispatch(session_id, session)
            return
        self._show_buckets(session_id, session)

    def _select_bucket(self, session_id: str, session: dict[str, Any]) -> None:
        if session.get("kind") == "final_dispatch":
            session["destination"] = "edited"
            bucket = self.drive.ensure_bucket_folder(session["event_id"], "edited")
            session.update({"edited_folder_id": bucket.id, "edited_folder_link": bucket.web_view_link})
            self._save(session_id, session)
            self._finalize_final_dispatch(session_id, session)
            return
        destination = {
            "year_id": session["year_id"], "year_name": session["year_name"],
            "event_id": session["event_id"], "event_name": session["event_name"],
            "bucket": session.get("destination", "raw"),
        }
        picker_id = int(session.get("last_picker_user_id", session["source"]["user_id"]))
        self.store.add_recent_destination(picker_id, destination, utc_now())
        self._save(session_id, session)
        if session.get("recovery_operation") == "move":
            self._move_upload(session_id, session)
            return
        if session["destination"] == "raw":
            session["phase"] = "raw_finalizing"
            self._save(session_id, session)
            self._finalize_raw(session_id, session)
        else:
            self._show_owners(session_id, session)

    def _move_upload(self, session_id: str, session: dict[str, Any]) -> None:
        self._show_progress(session_id, session, "⏳ Moving files in Google Drive...")
        bucket_key = "Edited" if session.get("destination") == "edited" else "Raw Content"
        folder_id = session["edited_folder_id"] if bucket_key == "Edited" else session["raw_folder_id"]
        links = [self.drive.move_file(file_id, folder_id) for file_id in session.get("drive_file_ids", [])]
        session.update({
            "drive_links": links,
            "drive_link": links[0] if links else session.get("drive_link", ""),
            "drive_parent_id": folder_id,
            "phase": "done",
            "status": "completed",
        })
        page_id = session.get("notion_page_id")
        if page_id:
            self._show_progress(session_id, session, "⏳ Updating the linked Notion row...")
            notion_update: dict[str, Any] = {}
            if "URL" in self.notion.schema:
                notion_update["URL"] = session.get("drive_link")
            elif "Notes" in self.notion.schema:
                prior_notes = session.get("caption", "")
                notion_update["Notes"] = f"{prior_notes}\nDrive upload moved to {session.get('drive_link', '')}".strip()
            if notion_update:
                self.notion.upsert_task(session["task_name"], notion_update, page_id=page_id)
        session.pop("recovery_operation", None)
        session.pop("recovery_original", None)
        self._save(session_id, session)
        text = f"{self._breadcrumb(session)}\n✅ Moved upload: {session.get('drive_link', '')}"
        self._edit_session_card(session, text, {"inline_keyboard": []})

    def _show_owners(self, session_id: str, session: dict[str, Any]) -> None:
        rows = [[{"text": name, "callback_data": f"wf:owner:{session_id}:{index}"}]
                for index, name in enumerate(self.owner_options)]
        rows.append([{"text": "Other", "callback_data": f"wf:owner:{session_id}:other"}])
        rows.append(self._nav_row(session_id))
        session["phase"] = "owner"
        self._save(session_id, session)
        self._edit_or_send(session, f"{self._breadcrumb(session)}\nChoose the content owner:", {"inline_keyboard": rows})

    def _show_content_types(self, session_id: str, session: dict[str, Any]) -> None:
        rows = [
            [{"text": name, "callback_data": f"wf:type:{session_id}:{index}"}]
            for index, name in enumerate(CONTENT_TYPES)
        ]
        rows.append(self._nav_row(session_id))
        session["phase"] = "content_type"
        self._save(session_id, session)
        self._edit_or_send(session, f"{self._breadcrumb(session)}\nChoose the content type:", {"inline_keyboard": rows})

    def _show_platforms(self, session_id: str, session: dict[str, Any]) -> None:
        selected = set(session.get("platforms", []))
        rows = [[{
            "text": ("✅ " if name in selected else "") + name,
            "callback_data": f"wf:platform:{session_id}:{index}",
        }] for index, name in enumerate(PLATFORMS)]
        rows.append([{"text": "Done", "callback_data": f"wf:platformdone:{session_id}"}])
        rows.append(self._nav_row(session_id))
        session["phase"] = "platforms"
        self._save(session_id, session)
        self._edit_or_send(session, f"{self._breadcrumb(session)}\nChoose one or more platforms, then select Done:", {"inline_keyboard": rows})

    def _show_dates(self, session_id: str, session: dict[str, Any]) -> None:
        today = datetime.now(self.timezone).date()
        keyboard = {"inline_keyboard": [
        [{"text": f"📅 Today ({today.isoformat()})", "callback_data": f"wf:date:{session_id}:0"}],
        [{"text": f"📅 Tomorrow ({(today + timedelta(days=1)).isoformat()})", "callback_data": f"wf:date:{session_id}:1"}],
        [{"text": f"📅 +3 Days ({(today + timedelta(days=3)).isoformat()})", "callback_data": f"wf:date:{session_id}:3"}],
        [{"text": f"📅 +7 Days ({(today + timedelta(days=7)).isoformat()})", "callback_data": f"wf:date:{session_id}:7"}],
        [{"text": "⌨️ Custom Date", "callback_data": f"wf:dateother:{session_id}"}], [
            {"text": "⬅️ Back", "callback_data": f"wf:back:{session_id}"},
            {"text": "⏭️ Skip", "callback_data": f"wf:dateskip:{session_id}"},
            {"text": "❌ Cancel", "callback_data": f"wf:cancel:{session_id}"},
        ]]}
        session["phase"] = "date"
        self._save(session_id, session)
        self._edit_or_send(session, f"{self._breadcrumb(session)}\nChoose a post date:", keyboard)

    def _prompt_text(self, session_id: str, session: dict[str, Any], field: str, text: str) -> None:
        session["phase"] = f"await_{field}"
        self._save(session_id, session)
        source = session["source"]
        self._edit_or_send(
            session, f"{self._breadcrumb(session)}\n{text}",
            {"inline_keyboard": [[
                {"text": "⬅️ Back", "callback_data": f"wf:back:{session_id}"},
                {"text": "⏭️ Skip", "callback_data": f"wf:dateskip:{session_id}"},
                {"text": "❌ Cancel", "callback_data": f"wf:cancel:{session_id}"},
            ]]} if field == "post_date" else {"inline_keyboard": [self._nav_row(session_id)]},
        )
        prompt = self.bot.send_message(
            int(source["chat_id"]), text,
            message_thread_id=source.get("thread_id"),
            reply_to_message_id=int(session.get("dialog_message_id") or source["message_id"]),
            reply_markup={"force_reply": True, "selective": True},
        )
        self.store.save_workflow_prompt(
            int(prompt["message_id"]), int(source["chat_id"]), int(source["user_id"]),
            session_id, field, source.get("thread_id"),
        )

    @staticmethod
    def _prompt_label(field: str) -> str:
        return {
            "year_name": "Reply with a year, for example 2026.",
            "event_name": "Reply with the event folder name.",
            "owner": "Reply with the owner name.",
            "content_type": "Reply with the content type.",
            "post_date": "Enter a date such as YYYY-MM-DD, DD/MM/YYYY, or Jan 07 2026.",
            "root_folder_name": "Reply with the new root folder name.",
            "subfolder_name": "Reply with the new subfolder name.",
        }.get(field, "Reply with the requested value.")

    def _send_flow_card(self, session: dict[str, Any], text: str, markup: dict[str, Any]) -> Any:
        source = session["source"]
        return self.bot.send_message(
            int(source["chat_id"]), text,
            message_thread_id=source.get("thread_id"),
            reply_to_message_id=int(source["message_id"]), reply_markup=markup,
        )

    def _edit_or_send(self, session: dict[str, Any], text: str, markup: dict[str, Any]) -> None:
        if not text.startswith("📍 "):
            text = f"{self._breadcrumb(session)}\n{text}"
        if session.get("qc_message_id"):
            self._edit_qc_card(session, text, markup)
            session["last_dialog_text"] = text
            self._save(self._session_id(int(session["source"]["chat_id"]), int(session["source"]["message_id"])), session)
            return
        chat_id = int(session["source"]["chat_id"])
        message_id = session.get("dialog_message_id")
        if message_id:
            self.bot.api.call("editMessageText", {
                "chat_id": chat_id, "message_id": int(message_id), "text": text, "reply_markup": markup,
            })
        else:
            sent = self._send_flow_card(session, text, markup)
            session["dialog_message_id"] = int(sent["message_id"])
        session["last_dialog_text"] = text
        self._save(self._session_id(chat_id, int(session["source"]["message_id"])), session)

    def _create_qc_item(self, session_id: str, session: dict[str, Any]) -> None:
        session["phase"] = "creating_qc"
        session["required_approvals"] = self.bot.config.required_approvals
        self._save(session_id, session)
        title_base = session.get("content_type") or session.get("title") or "Edited media"
        item_title = f"{session['event_name']} - {title_base}"
        item = self.bot.service.create(
            item_title, "edited_asset", f"telegram:{session['source']['user_id']}",
            idempotency_key=f"pipeline-session:{session_id}",
            source_metadata={"telegram": session["source"], "file_id": session["media"]["file_id"]},
            owner=session["owner"], channels=session.get("platforms", []),
            brief=session.get("caption") or None, draft_copy=session.get("caption") or "Edited asset awaiting QC",
            status=Status.QC_PENDING,
        )
        session["content_id"] = item.content_id
        session["task_name"] = item_title
        session["phase"] = "ready_qc"
        self._save(session_id, session)
        self._send_media_qc_card(session_id, session)

    def _send_media_qc_card(self, session_id: str, session: dict[str, Any]) -> None:
        source = session["source"]
        admin_chat = self.bot.config.admin_chat_id
        required = self._required_approvals(session, self.bot.config.required_approvals)
        caption = self._qc_caption(session, 0)
        keyboard = self._qc_keyboard(session_id, 0, required)
        message_ids = [int(media.get("source_message_id", source["message_id"])) for media in session.get("media_items", [])]
        multiple = len(message_ids) > 1
        payload: dict[str, Any] = {"chat_id": admin_chat, "from_chat_id": int(source["chat_id"])}
        if multiple:
            payload["message_ids"] = message_ids
        else:
            payload["message_id"] = message_ids[0] if message_ids else int(source["message_id"])
        if self.bot.config.admin_thread_id is not None:
            payload["message_thread_id"] = self.bot.config.admin_thread_id
        if int(source["chat_id"]) == admin_chat:
            payload["reply_to_message_id"] = int(source["message_id"])
        result = self.bot.api.call("copyMessages" if multiple else "copyMessage", payload)
        first = result[0] if multiple else result
        qc_message_id = int(first["message_id"])
        session["qc_message_id"] = qc_message_id
        session["phase"] = "setting_qc_card"
        self._save(session_id, session)
        self.bot.api.call("editMessageCaption", {
            "chat_id": admin_chat, "message_id": qc_message_id,
            "caption": caption[:1024], "reply_markup": keyboard,
        })
        session["phase"] = "awaiting_qc"
        self._save(session_id, session)

    @staticmethod
    def _required_approvals(session: dict[str, Any], default: int) -> int:
        return max(1, int(session.get("required_approvals", default)))

    def _qc_caption(self, session: dict[str, Any], votes: int) -> str:
        media = session.get("media") or {}
        label = session.get("content_type") or media.get("file_name") or session.get("title", "Edited content")
        owner = session.get("owner") or "not selected"
        platforms = ", ".join(session.get("platforms", [])) or "not selected"
        posted = session.get("caption") or "No caption or notes supplied."
        required = self._required_approvals(session, self.bot.config.required_approvals)
        approval_label = f"✅ Approved ({required}/{required})" if votes >= required else f"✅ Approve ({votes}/{required})"
        return (
            f"{self._breadcrumb(session)}\nQC: {session.get('event_name', 'Event')} - {label}\n"
            f"Owner: {owner}\nPlatforms: {platforms}\nPost date: {session.get('post_date') or 'not set'}\n\n"
            f"Notes: {posted}\n\n{approval_label}"
        )

    @staticmethod
    def _qc_keyboard(session_id: str, votes: int, required: int, retry: bool = False) -> dict[str, Any]:
        if retry:
            return {"inline_keyboard": [[{"text": "Retry Drive + Notion sync", "callback_data": f"qcv:retry:{session_id}"}]]}
        return {"inline_keyboard": [
            [{"text": f"✅ Approve ({votes}/{required})", "callback_data": f"qcv:approve:{session_id}"}],
            [{"text": "✏️ Request Changes", "callback_data": f"qcv:changes:{session_id}"}],
            [{"text": "❌ Reject", "callback_data": f"qcv:reject:{session_id}"}],
        ]}

    def _sync_or_offer_notion_match(
        self, session_id: str, session: dict[str, Any], task_name: str,
        values: dict[str, Any], status_intent: str,
    ) -> dict[str, Any] | None:
        existing_page_id = session.get("notion_page_id")
        if existing_page_id:
            page = self.notion.link_upload_to_task(
                existing_page_id, session.get("batch_id"), session.get("drive_link", ""),
                status_intent, content_id=session.get("content_id"),
            )
            session["notion_page_id"] = page["id"]
            session["notion_page_url"] = page.get("url", "")
            session["task_name"] = self.notion.page_text(page, "Task") or task_name
            return page
        matches = self.notion.search_matching_tasks(
            session.get("event_name", ""),
            " ".join(str(value) for value in (session.get("caption", ""), session.get("title", ""), task_name)),
            limit=100,
        )
        if matches:
            session["notion_match_candidate_ids"] = [page["id"] for page in matches]
            session["notion_match_task_name"] = task_name
            session["notion_match_values"] = values
            session["notion_match_status_intent"] = status_intent
            session["notion_match_pending"] = True
            session["phase"] = "notion_match"
            session["status"] = "active"
            self._save(session_id, session)
            return None
        page = self.notion.upsert_task(task_name, values)
        session["notion_page_id"] = page["id"]
        session["notion_page_url"] = page.get("url", "")
        session["task_name"] = task_name
        return page

    def _show_notion_match_card(self, session_id: str, session: dict[str, Any]) -> None:
        ids = session.get("notion_match_candidate_ids", [])
        rows: list[list[dict[str, str]]] = []
        for index, page_id in enumerate(ids[:3]):
            page = self.notion.get_page(page_id)
            title = self.notion.page_text(page, "Task") or "Untitled Notion task"
            rows.append([{"text": f"🔗 Link to: {title[:45]}", "callback_data": f"nm:link:{session_id}:{index}"}])
        if ids:
            rows.append([{"text": "📋 Pick Another Existing Task", "callback_data": f"nm:more:{session_id}:0"}])
        rows.extend([
            [{"text": "➕ Create New Notion Row", "callback_data": f"nm:new:{session_id}"}],
            [{"text": "⏭️ Skip Notion Log", "callback_data": f"nm:skip:{session_id}"}],
        ])
        self._edit_session_card(
            session, f"{self._breadcrumb(session)}\nDrive upload is saved. Choose an existing task to link, create a new row, or skip logging:",
            {"inline_keyboard": rows},
        )

    def _show_notion_match_list(self, session_id: str, session: dict[str, Any], offset: int) -> None:
        ids = session.get("notion_match_candidate_ids", [])
        visible = ids[offset:offset + 10]
        rows: list[list[dict[str, str]]] = []
        for index, page_id in enumerate(visible, start=offset):
            page = self.notion.get_page(page_id)
            title = self.notion.page_text(page, "Task") or "Untitled Notion task"
            rows.append([{"text": f"🔗 {title[:55]}", "callback_data": f"nm:link:{session_id}:{index}"}])
        nav: list[dict[str, str]] = []
        if offset:
            nav.append({"text": "⬅️ Back", "callback_data": f"nm:more:{session_id}:{max(0, offset - 10)}"})
        if offset + 10 < len(ids):
            nav.append({"text": "Next ➡️", "callback_data": f"nm:more:{session_id}:{offset + 10}"})
        nav.append({"text": "❌ Cancel", "callback_data": f"nm:back:{session_id}"})
        rows.append(nav)
        self._edit_session_card(session, f"{self._breadcrumb(session)}\nChoose an existing Notion task:", {"inline_keyboard": rows})

    def _handle_notion_match_callback(self, callback: dict[str, Any]) -> None:
        parts = callback.get("data", "").split(":")
        if len(parts) < 3:
            raise PipelineError("Invalid Notion match action")
        action, session_id = parts[1], parts[2]
        session = self.store.get_workflow_session(session_id)
        if not session or not session.get("notion_match_pending"):
            raise PipelineError("This Notion match choice has expired")
        self._check_submitter(callback, session)
        if action == "more":
            self._show_notion_match_list(session_id, session, int(parts[3]))
            return
        if action == "back":
            self._show_notion_match_card(session_id, session)
            return
        if action == "skip":
            session.pop("notion_warning", None)
            session.pop("notion_match_pending", None)
            session["notion_skipped"] = True
            session["phase"] = "done"
            session["status"] = "completed"
            self._save(session_id, session)
            self._edit_session_card(
                session, f"{self._breadcrumb(session)}\n✅ Saved to Google Drive (Notion log skipped).\n🔗 {session.get('drive_link', '')}",
                {"inline_keyboard": []},
            )
            return
        if action == "new":
            self._show_progress(session_id, session, "⏳ Creating a new Notion row...")
            page = self.notion.upsert_task(session["notion_match_task_name"], session["notion_match_values"])
        elif action == "link":
            index = int(parts[3])
            ids = session.get("notion_match_candidate_ids", [])
            if index < 0 or index >= len(ids):
                raise PipelineError("That Notion task is no longer available")
            self._show_progress(session_id, session, "⏳ Linking this upload to the existing Notion task...")
            page = self.notion.link_upload_to_task(
                ids[index], session.get("batch_id"), session.get("drive_link", ""),
                session.get("notion_match_status_intent", "in_progress"), content_id=session.get("content_id"),
            )
        else:
            raise PipelineError("Unknown Notion match action")
        session["notion_page_id"] = page["id"]
        session["notion_page_url"] = page.get("url", "")
        if action == "link":
            session["task_name"] = self.notion.page_text(page, "Task") or session["notion_match_task_name"]
        session.pop("notion_match_pending", None)
        session.pop("notion_warning", None)
        self._save(session_id, session)
        self._show_notion_completion(session_id, session, page)

    def _show_notion_completion(self, session_id: str, session: dict[str, Any], page: dict[str, Any]) -> None:
        self._show_progress(session_id, session, "⏳ Checking Notion for empty columns...")
        page, missing = self.notion.missing_properties(page["id"], list(NOTION_COMPLETION_FIELDS))
        session["notion_page_id"] = page["id"]
        session["notion_page_url"] = page.get("url", "")
        session["notion_missing_fields"] = missing
        if session.get("kind") == "final_dispatch":
            item = self.bot.service.get(session["content_id"])
            item.source_metadata = item.source_metadata or {}
            item.source_metadata["notion"] = {"page_id": page["id"], "url": page.get("url", "")}
            item.updated_at = utc_now()
            self.store.save(item)
        session["phase"] = "notion_missing" if missing else "done"
        session["status"] = "active" if missing else "completed"
        self._save(session_id, session)
        recovery = self._recovery_keyboard(session_id)["inline_keyboard"] if session.get("drive_file_ids") else []
        if missing:
            text = (
                f"{self._breadcrumb(session)}\n✅ Saved to Google Drive: {session.get('drive_link', '')}\n"
                "Known Notion fields are synced.\n\n"
                "Still empty in Notion:\n" + "\n".join(f"• {name}" for name in missing)
            )
            rows = [
                [{"text": "🔗 Open & Fill in Notion", "callback_data": f"nf:open:{session_id}"}],
                [{"text": "📝 Fill Empty Fields Here", "callback_data": f"nf:fill:{session_id}"}],
            ]
            rows.extend(recovery)
            markup = {"inline_keyboard": rows}
        else:
            text = f"{self._breadcrumb(session)}\n✅ Drive and Notion are complete.\n🔗 {session.get('drive_link', '')}"
            markup = {"inline_keyboard": []}
        self._edit_session_card(session, text, markup)

    def _show_drive_result(self, session_id: str, session: dict[str, Any]) -> None:
        session["phase"] = "done"
        session["status"] = "active"
        self._save(session_id, session)
        warning = session.get("notion_warning")
        text = f"{self._breadcrumb(session)}\n✅ Drive upload complete.\n🔗 {session.get('drive_link', '')}"
        if warning:
            text += f"\n⚠️ Notion update needs attention: {str(warning)[:700]}"
        rows = self._notion_recovery_keyboard(session_id) if warning else []
        rows.extend(self._recovery_keyboard(session_id)["inline_keyboard"])
        self._edit_session_card(session, text, {"inline_keyboard": rows})

    def _handle_notion_recovery_callback(self, callback: dict[str, Any]) -> None:
        parts = callback.get("data", "").split(":", 2)
        if len(parts) != 3:
            raise PipelineError("Invalid Notion recovery action")
        _, action, session_id = parts
        session = self.store.get_workflow_session(session_id)
        if not session:
            raise PipelineError("This upload session has expired")
        self._check_submitter(callback, session)
        session["last_picker_user_id"] = int(callback.get("from", {}).get("id", 0))
        if not session.get("drive_file_ids") or not session.get("drive_link"):
            raise PipelineError("This session has no saved Drive upload to log")
        if action == "open":
            page_url = session.get("notion_page_url") or self.notion.database_url
            self.bot.send_message(
                int(callback.get("message", {}).get("chat", {}).get("id", session["source"]["chat_id"])),
                f"🔗 Open the Notion database to log this Drive upload: {page_url}\nDrive file: {session['drive_link']}",
                message_thread_id=callback.get("message", {}).get("message_thread_id"),
                reply_to_message_id=int(callback.get("message", {}).get("message_id", 0)) or None,
            )
        elif action == "skip":
            session.pop("notion_warning", None)
            session.pop("notion_pending_values", None)
            session["notion_skipped"] = True
            session["phase"] = "done"
            session["status"] = "completed"
            self._save(session_id, session)
            self._edit_session_card(
                session,
                f"{self._breadcrumb(session)}\n✅ Saved to Google Drive (Notion log skipped).\n🔗 {session['drive_link']}",
                {"inline_keyboard": []},
            )
        elif action == "retry":
            self._show_progress(session_id, session, "⏳ Retrying Notion sync from the saved Drive upload...")
            task_name = session.get("task_name")
            values = session.get("notion_pending_values")
            if not task_name or not isinstance(values, dict):
                raise PipelineError("Saved Notion retry details are missing")
            try:
                status_intent = str(values.get("Status") or "in_progress")
                page = self._sync_or_offer_notion_match(session_id, session, task_name, values, status_intent)
                session.pop("notion_warning", None)
                self._save(session_id, session)
                if session.get("notion_match_pending"):
                    self._show_notion_match_card(session_id, session)
                elif page:
                    self._show_notion_completion(session_id, session, page)
            except Exception as exc:
                session["notion_warning"] = str(exc)
                self._save(session_id, session)
                self._show_drive_result(session_id, session)
        else:
            raise PipelineError("Unknown Notion recovery action")

    def _handle_notion_callback(self, callback: dict[str, Any]) -> None:
        parts = callback.get("data", "").split(":", 3)
        if len(parts) < 3:
            raise PipelineError("Invalid Notion form action")
        _, action, session_id, value = (parts + [""])[:4]
        session = self.store.get_workflow_session(session_id)
        if not session:
            raise PipelineError("This Notion form has expired")
        self._check_submitter(callback, session)
        user_id = int(callback.get("from", {}).get("id", 0))
        session["last_picker_user_id"] = user_id
        self._save(session_id, session)
        if action == "open":
            page_url = session.get("notion_page_url")
            if not page_url:
                raise PipelineError("Notion did not return a page URL")
            fields = ", ".join(session.get("notion_missing_fields", []))
            self.bot.send_message(
                int(callback.get("message", {}).get("chat", {}).get("id", session["source"]["chat_id"])),
                f"🔗 Open & fill this Notion task: {page_url}\nPlease complete: {fields}",
                message_thread_id=callback.get("message", {}).get("message_thread_id"),
                reply_to_message_id=int(callback.get("message", {}).get("message_id", 0)) or None,
            )
        elif action == "fill":
            self.store.delete_workflow_prompts(session_id)
            session["phase"] = "notion_filling"
            session["notion_fill_index"] = 0
            session.pop("notion_current_value", None)
            self._save(session_id, session)
            self._render_notion_field(session_id, session)
        elif action == "skip":
            self._advance_notion_form(session_id, session)
        elif action == "next":
            fields = session.get("notion_missing_fields", [])
            index = int(session.get("notion_fill_index", 0))
            field = fields[index] if index < len(fields) else None
            if field and self.notion.schema.get(field, {}).get("type") == "multi_select":
                self._write_notion_value(session_id, session, field, session.get("notion_current_value", []))
            self._advance_notion_form(session_id, session)
        elif action == "back":
            self.store.delete_workflow_prompts(session_id)
            index = max(0, int(session.get("notion_fill_index", 0)) - 1)
            session["notion_fill_index"] = index
            session.pop("notion_current_value", None)
            self._save(session_id, session)
            if index == 0:
                self._render_notion_field(session_id, session)
            else:
                self._render_notion_field(session_id, session)
        elif action == "cancel":
            self.store.delete_workflow_prompts(session_id)
            self._show_notion_completion(session_id, session, self.notion.get_page(session["notion_page_id"]))
        elif action == "set":
            options = session.get("notion_current_options", [])
            index = int(value)
            if index < 0 or index >= len(options):
                raise PipelineError("That Notion option is no longer available")
            field = session["notion_missing_fields"][int(session["notion_fill_index"])]
            self._write_notion_value(session_id, session, field, options[index])
            self._advance_notion_form(session_id, session)
        elif action == "toggle":
            options = session.get("notion_current_options", [])
            index = int(value)
            if index < 0 or index >= len(options):
                raise PipelineError("That Notion option is no longer available")
            selected = set(session.get("notion_current_value", []))
            selected.symmetric_difference_update({options[index]})
            session["notion_current_value"] = [entry for entry in options if entry in selected]
            self._save(session_id, session)
            self._render_notion_field(session_id, session)
        elif action == "date":
            today = datetime.now(self.timezone).date()
            value_date = (today + timedelta(days=int(value))).isoformat()
            field = session["notion_missing_fields"][int(session["notion_fill_index"])]
            self._write_notion_value(session_id, session, field, value_date)
            self._advance_notion_form(session_id, session)
        elif action == "dateinput":
            field = session["notion_missing_fields"][int(session["notion_fill_index"])]
            self._prompt_notion_text(session_id, session, field, "Reply with a date in YYYY-MM-DD format.")
        elif action == "textinput":
            field = session["notion_missing_fields"][int(session["notion_fill_index"])]
            self._prompt_notion_text(session_id, session, field, f"Reply with a value for {field}.")
        else:
            raise PipelineError("Unknown Notion form action")

    def _show_notion_summary(self, session_id: str, session: dict[str, Any]) -> None:
        missing = session.get("notion_missing_fields", [])
        rows = [
            [{"text": "🔗 Open & Fill in Notion", "callback_data": f"nf:open:{session_id}"}],
            [{"text": "📝 Fill Empty Fields Here", "callback_data": f"nf:fill:{session_id}"}],
        ]
        if session.get("drive_file_ids"):
            rows.extend(self._recovery_keyboard(session_id)["inline_keyboard"])
        text = f"{self._breadcrumb(session)}\nStill empty in Notion:\n" + "\n".join(f"• {name}" for name in missing)
        self._edit_session_card(session, text, {"inline_keyboard": rows})

    def _render_notion_field(self, session_id: str, session: dict[str, Any]) -> None:
        fields = session.get("notion_missing_fields", [])
        index = int(session.get("notion_fill_index", 0))
        if index >= len(fields):
            self._show_notion_completion(session_id, session, self.notion.get_page(session["notion_page_id"]))
            return
        field = fields[index]
        definition = self.notion.schema.get(field, {})
        kind = definition.get("type", "rich_text")
        options = definition.get(kind, {}).get("options", [])
        session["notion_current_options"] = [entry["name"] for entry in options if entry.get("name")]
        if field == "Owner" and kind == "rich_text":
            session["notion_current_options"] = list(self.owner_options)
        elif field == "Content Type" and kind == "rich_text":
            session["notion_current_options"] = list(CONTENT_TYPES[:-1])
        self._save(session_id, session)
        rows: list[list[dict[str, str]]] = []
        if kind in {"select", "status"}:
            for option_index, option in enumerate(session["notion_current_options"]):
                rows.append([{"text": option, "callback_data": f"nf:set:{session_id}:{option_index}"}])
        elif kind == "multi_select":
            selected = set(session.get("notion_current_value", []))
            for option_index, option in enumerate(session["notion_current_options"]):
                prefix = "✅ " if option in selected else ""
                rows.append([{"text": f"{prefix}{option}", "callback_data": f"nf:toggle:{session_id}:{option_index}"}])
        elif kind == "date":
            today = datetime.now(self.timezone).date()
            rows.append([{"text": f"📅 Today ({today.isoformat()})", "callback_data": f"nf:date:{session_id}:0"}])
            rows.append([{"text": f"📅 Tomorrow ({(today + timedelta(days=1)).isoformat()})", "callback_data": f"nf:date:{session_id}:1"}])
            rows.append([{"text": f"📅 +3 Days ({(today + timedelta(days=3)).isoformat()})", "callback_data": f"nf:date:{session_id}:3"}])
            rows.append([{"text": f"📅 +7 Days ({(today + timedelta(days=7)).isoformat()})", "callback_data": f"nf:date:{session_id}:7"}])
            rows.append([{"text": "⌨️ Custom Date", "callback_data": f"nf:dateinput:{session_id}"}])
        elif field in {"Owner", "Content Type"} and kind == "rich_text":
            for option_index, option in enumerate(session["notion_current_options"]):
                rows.append([{"text": option, "callback_data": f"nf:set:{session_id}:{option_index}"}])
            rows.append([{"text": "Enter another value…", "callback_data": f"nf:textinput:{session_id}"}])
        if kind == "date":
            rows.append([
                {"text": "⬅️ Back", "callback_data": f"nf:back:{session_id}"},
                {"text": "⏭️ Skip", "callback_data": f"nf:skip:{session_id}"},
                {"text": "❌ Cancel", "callback_data": f"nf:cancel:{session_id}"},
            ])
        else:
            rows.append([
                {"text": "Skip", "callback_data": f"nf:skip:{session_id}"},
                {"text": "⬅️ Back", "callback_data": f"nf:back:{session_id}"},
                {"text": "Next ➡️", "callback_data": f"nf:next:{session_id}"},
                {"text": "❌ Cancel", "callback_data": f"nf:cancel:{session_id}"},
            ])
        prompt = f"{self._breadcrumb(session)}\n📝 Notion field {index + 1}/{len(fields)}: {field}"
        if kind not in {"select", "status", "multi_select", "date"} and field not in {"Owner", "Content Type"}:
            prompt += "\nReply with a value, or use Skip/Next."
        else:
            prompt += "\nChoose a value, or use Skip/Next."
        self._edit_session_card(session, prompt, {"inline_keyboard": rows})
        if kind not in {"select", "status", "multi_select", "date"}:
            self._prompt_notion_text(session_id, session, field, f"Enter {field}:")

    def _prompt_notion_text(self, session_id: str, session: dict[str, Any], field: str, prompt_text: str) -> None:
        if field in {"Post Date", "Due Date"}:
            footer = [
                {"text": "⬅️ Back", "callback_data": f"nf:back:{session_id}"},
                {"text": "⏭️ Skip", "callback_data": f"nf:skip:{session_id}"},
                {"text": "❌ Cancel", "callback_data": f"nf:cancel:{session_id}"},
            ]
        else:
            footer = [
                {"text": "Skip", "callback_data": f"nf:skip:{session_id}"},
                {"text": "⬅️ Back", "callback_data": f"nf:back:{session_id}"},
                {"text": "Next ➡️", "callback_data": f"nf:next:{session_id}"},
                {"text": "❌ Cancel", "callback_data": f"nf:cancel:{session_id}"},
            ]
        self._edit_session_card(
            session, f"{self._breadcrumb(session)}\nNotion field: {field}\n{prompt_text}",
            {"inline_keyboard": [footer]},
        )
        if session.get("qc_message_id"):
            prompt_chat_id = self.bot.config.admin_chat_id
            prompt_thread_id = self.bot.config.admin_thread_id
            reply_to = int(session["qc_message_id"])
        else:
            prompt_chat_id = int(session["source"]["chat_id"])
            prompt_thread_id = session["source"].get("thread_id")
            reply_to = int(session.get("dialog_message_id") or session["source"]["message_id"])
        prompt_user_id = int(session.get("last_picker_user_id", session["source"]["user_id"]))
        prompt = self.bot.send_message(
            prompt_chat_id, prompt_text,
            message_thread_id=prompt_thread_id,
            reply_to_message_id=reply_to,
            reply_markup={"force_reply": True, "selective": True},
        )
        self.store.save_workflow_prompt(
            int(prompt["message_id"]), prompt_chat_id,
            prompt_user_id, session_id, f"notion:{field}", prompt_thread_id,
        )

    def _write_notion_value(self, session_id: str, session: dict[str, Any], field: str, value: Any) -> None:
        self._show_progress(session_id, session, f"⏳ Saving {field} to Notion...")
        self.notion.upsert_task(session["task_name"], {field: value}, page_id=session["notion_page_id"])
        session.pop("notion_current_value", None)
        self._save(session_id, session)

    def _advance_notion_form(self, session_id: str, session: dict[str, Any]) -> None:
        self.store.delete_workflow_prompts(session_id)
        session["notion_fill_index"] = int(session.get("notion_fill_index", 0)) + 1
        session.pop("notion_current_value", None)
        self._save(session_id, session)
        self._render_notion_field(session_id, session)

    def _handle_qc_callback(self, callback: dict[str, Any]) -> None:
        parts = callback.get("data", "").split(":", 2)
        if len(parts) != 3:
            raise PipelineError("Invalid QC action")
        _, action, session_id = parts
        session = self.store.get_workflow_session(session_id)
        if not session:
            raise PipelineError("This QC item no longer exists")
        user_id = int(callback.get("from", {}).get("id", 0))
        message = callback.get("message", {})
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        if user_id not in self.bot.config.admin_user_ids:
            raise PipelineError("Only configured admins can review this item")
        if self._session_status(session) != "active":
            raise PipelineError("✅ This task is already finalized.")
        if chat_id != self.bot.config.admin_chat_id:
            raise PipelineError("This QC card is outside the admin review chat")
        if self.bot.config.admin_thread_id is None or thread_id != self.bot.config.admin_thread_id:
            raise PipelineError("This QC card is outside the Review Collaterals topic")
        if action == "approve":
            if session.get("phase") != "awaiting_qc":
                raise PipelineError("This QC item is no longer awaiting approval")
            admin = callback.get("from", {})
            label = admin.get("username") or " ".join(filter(None, [admin.get("first_name"), admin.get("last_name")])) or str(user_id)
            added = self.store.add_approval_vote(session_id, user_id, label, utc_now())
            votes = self.store.approval_votes(session_id)
            count = len(votes)
            required = self._required_approvals(session, self.bot.config.required_approvals)
            if not added:
                return
            if count < required:
                self._edit_qc_card(session, self._qc_caption(session, count), self._qc_keyboard(session_id, count, required))
                return
            session["approvers"] = votes[:required]
            session["phase"] = "finalizing"
            self._save(session_id, session)
            self._edit_qc_card(session, f"{self._breadcrumb(session)}\n⏳ Uploading to Drive & syncing Notion...", {"inline_keyboard": []})
            self._finalize_approval(session_id, session)
        elif action == "changes":
            if session.get("phase") != "awaiting_qc":
                raise PipelineError("This QC item is no longer awaiting review")
            prompt = self.bot.send_message(
                chat_id,
                "Please reply with the requested changes as text.",
                message_thread_id=self.bot.config.admin_thread_id,
                reply_to_message_id=int(message["message_id"]),
                reply_markup={"force_reply": True, "selective": True},
            )
            item = self.bot.service.get(session["content_id"])
            self.store.save_pending_revision(
                int(prompt["message_id"]), chat_id, user_id, item.content_id, item.draft_revision,
                self.bot.config.admin_thread_id,
            )
            session["phase"] = "revision_requested"
            session["revision_requested_by"] = user_id
            self._save(session_id, session)
            self._edit_qc_card(
                session,
                self._qc_caption(session, len(self.store.approval_votes(session_id))) + "\n\n✏️ Changes requested.",
                {"inline_keyboard": []},
            )
        elif action == "reject":
            if session.get("phase") != "awaiting_qc":
                raise PipelineError("This QC item is no longer awaiting review")
            item = self.bot.service.transition(
                session["content_id"], Status.CANCELLED, f"telegram:{user_id}", admin=True,
            )
            session["phase"] = "rejected"
            session["status"] = "completed"
            self._save(session_id, session)
            self._edit_qc_card(session, self._qc_caption(session, len(self.store.approval_votes(session_id))) + "\n\n❌ Rejected.", {"inline_keyboard": []})
        elif action == "retry":
            if session.get("phase") not in {"finalization_error", "finalizing"}:
                raise PipelineError("This item is not waiting for a sync retry")
            session["phase"] = "finalizing"
            self._save(session_id, session)
            self._edit_qc_card(session, "⏳ Retrying Drive + Notion sync...", {"inline_keyboard": []})
            self._finalize_approval(session_id, session)
        else:
            raise PipelineError("Unknown QC action")

    def _finalize_final_dispatch(self, session_id: str, session: dict[str, Any]) -> None:
        temp_path: Path | None = None
        try:
            self._show_progress(session_id, session, "⏳ Uploading final files to the event's Edited folder...")
            bucket = self.drive.ensure_bucket_folder(session["event_id"], "edited")
            uploads = []
            media_items = session.get("media_items") or [session["media"]]
            for index, media in enumerate(media_items):
                temp_path, downloaded_name = download_telegram_file(self.bot.config.token, media["file_id"])
                file_name = self._drive_file_name(session, media, downloaded_name, index)
                uploaded = self.drive.upload_file(
                    temp_path, bucket.id, file_name=file_name,
                    mime_type=media.get("mime_type"),
                    idempotency_key=f"final-dispatch-{session_id}-{index}",
                    content_id=session["content_id"],
                )
                uploads.append(uploaded)
                session.update({
                    "drive_file_ids": [file.id for file in uploads],
                    "drive_links": [file.web_view_link for file in uploads],
                    "drive_link": uploads[0].web_view_link,
                    "drive_parent_id": bucket.id,
                    "edited_folder_id": bucket.id,
                    "edited_folder_link": bucket.web_view_link,
                })
                self._save(session_id, session)
                temp_path.unlink(missing_ok=True)
                temp_path = None

            links = [file.web_view_link for file in uploads]
            item = self.bot.service.get(session["content_id"])
            item.asset_links = list(dict.fromkeys((item.asset_links or []) + links))
            item.source_metadata = item.source_metadata or {}
            item.source_metadata["final_dispatch"] = {
                "chat_id": session["source"]["chat_id"],
                "thread_id": session["source"].get("thread_id"),
                "message_id": session["source"]["message_id"],
                "event_name": session.get("event_name"),
                "drive_file_ids": session.get("drive_file_ids", []),
            }
            item.updated_at = utc_now()
            self.store.save(item)

            file_label = uploads[0].name if uploads else session.get("title", "Final files")
            task_name = f"{session['event_name']} - [{session['content_id']}] {file_label}"
            existing_page = self.notion.get_task_by_marker(session["content_id"])
            if existing_page:
                session["notion_page_id"] = existing_page["id"]
                session["task_name"] = self.notion.page_text(existing_page, "Task") or task_name
            else:
                session["task_name"] = task_name
            notes = f"[{session['content_id']}]"
            if session.get("caption"):
                notes = f"{notes}\n{session['caption']}"
            if len(uploads) > 1:
                notes += "\nAdditional assets:\n" + "\n".join(links[1:])
            values = {
                "URL": links[0] if links else bucket.web_view_link,
                "Raw data received": True,
                "Status": "Done",
                "Notes": notes,
            }
            session["notion_pending_values"] = values
            session["phase"] = "final_dispatch_notion"
            self._save(session_id, session)
            page = self._sync_or_offer_notion_match(
                session_id, session, session["task_name"], values, "done",
            )
            session.pop("notion_warning", None)
            if session.get("notion_match_pending"):
                session["phase"] = "notion_match"
                session["status"] = "active"
                self._save(session_id, session)
                self._show_notion_match_card(session_id, session)
            elif page:
                self._show_notion_completion(session_id, session, page)
            else:
                self._show_drive_result(session_id, session)
        except Exception as exc:
            if session.get("drive_file_ids"):
                session["notion_warning"] = str(exc)
                self._save(session_id, session)
                self._show_drive_result(session_id, session)
            else:
                session["phase"] = "final_dispatch_error"
                session["last_error"] = str(exc)
                self._save(session_id, session)
                self._edit_session_card(session, f"{self._breadcrumb(session)}\n⚠️ Final Dispatch filing failed: {exc}", {
                    "inline_keyboard": [[{"text": "🔄 Retry filing", "callback_data": f"wf:retrydispatch:{session_id}"}]],
                })
        finally:
            if temp_path:
                try:
                    temp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _finalize_raw(self, session_id: str, session: dict[str, Any]) -> None:
        temp_path: Path | None = None
        try:
            self._show_progress(session_id, session, "⏳ Uploading to Drive & syncing Notion...")
            raw_folder = self.drive.ensure_bucket_folder(session["event_id"], "raw")
            session.update({"raw_folder_id": raw_folder.id, "raw_folder_link": raw_folder.web_view_link})
            drive_link = raw_folder.web_view_link
            file_name = session.get("title") or "Raw idea"
            media_items = session.get("media_items") or ([session["media"]] if session.get("media") else [])
            uploads = []
            for index, media in enumerate(media_items):
                temp_path, downloaded_name = download_telegram_file(self.bot.config.token, media["file_id"])
                file_name = self._drive_file_name(session, media, downloaded_name, index)
                uploaded = self.drive.upload_file(
                    temp_path, raw_folder.id, file_name=file_name,
                    mime_type=media.get("mime_type"), idempotency_key=f"raw-{session_id}-{index}",
                    batch_id=session.get("batch_id"),
                )
                uploads.append(uploaded)
                session.update({
                    "drive_link": uploads[0].web_view_link,
                    "drive_links": [file.web_view_link for file in uploads],
                    "drive_file_ids": [file.id for file in uploads],
                    "drive_parent_id": raw_folder.id,
                })
                self._save(session_id, session)
                temp_path.unlink(missing_ok=True)
                temp_path = None
            if uploads:
                drive_link = uploads[0].web_view_link
            batch_prefix = f"[{session['batch_id']}] " if session.get("batch_id") else ""
            task_name = f"{session['event_name']} - {batch_prefix}{file_name}"
            links = [upload.web_view_link for upload in uploads] or [drive_link]
            file_ids = [upload.id for upload in uploads]
            session.update({
                "task_name": task_name, "drive_link": drive_link,
                "drive_links": links, "drive_file_ids": file_ids,
                "drive_parent_id": raw_folder.id,
            })
            self._save(session_id, session)
            page: dict[str, Any] | None = None
            try:
                notion_values: dict[str, Any] = {"Raw data received": True, "Status": "In Progress"}
                submitter = session["source"].get("username") or session["source"].get("first_name") or str(session["source"]["user_id"])
                notion_values["Overseen By"] = submitter
                batch_note = f"[{session['batch_id']}]" if session.get("batch_id") else ""
                if session.get("caption") or batch_note:
                    notion_values["Notes"] = " ".join(part for part in (batch_note, session.get("caption", "")) if part)
                if len(uploads) > 1:
                    extra_links = "\nAdditional assets:\n" + "\n".join(upload.web_view_link for upload in uploads[1:])
                    notion_values["Notes"] = (notion_values.get("Notes", "") + extra_links).strip()
                notion_values["URL"] = drive_link
                session["notion_pending_values"] = notion_values
                self._save(session_id, session)
                page = self._sync_or_offer_notion_match(
                    session_id, session, task_name, notion_values, "in_progress",
                )
            except Exception as exc:
                session["notion_warning"] = str(exc)
            self._save(session_id, session)
            item = self.bot.service.create(
                task_name, "telegram_raw", f"telegram:{session['source']['user_id']}",
                idempotency_key=f"raw-content:{session_id}",
                source_metadata={
                    "telegram": {**session["source"], "batch_id": session.get("batch_id")},
                    "file_id": media_items[0].get("file_id") if media_items else None,
                },
                brief=session.get("caption") or None, asset_links=links,
            )
            session["content_id"] = item.content_id
            session["phase"] = "notion_check"
            self._save(session_id, session)
            if session.get("notion_match_pending"):
                session["phase"] = "notion_match"
                session["status"] = "active"
                self._save(session_id, session)
                self._show_notion_match_card(session_id, session)
            elif page:
                self._show_notion_completion(session_id, session, page)
            else:
                self._show_drive_result(session_id, session)
            notification = (
                f"🆔 Batch: {session.get('batch_id', 'not assigned')}\nNew raw content filed for {session['event_name']}: {drive_link}\n"
                "Suggested formats: Reels, Carousel, Poster, After movie."
            )
            self.bot.send_message(int(session["source"]["chat_id"]), notification, message_thread_id=None)
        except Exception as exc:
            if session.get("drive_link"):
                session["notion_warning"] = str(exc)
                self._save(session_id, session)
                self._show_drive_result(session_id, session)
            else:
                session["phase"] = "raw_error"
                session["last_error"] = str(exc)
                self._save(session_id, session)
                self._edit_text(session, f"⚠️ Filing failed: {exc}", {"inline_keyboard": [[
                    {"text": "Retry filing", "callback_data": f"wf:retryraw:{session_id}"},
                ]]})
        finally:
            if temp_path:
                try:
                    temp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _drive_file_name(self, session: dict[str, Any], media: dict[str, Any], downloaded: str, index: int) -> str:
        custom_name = (media.get("file_name") or "").strip()
        filename = custom_name or Path(downloaded).name
        if media.get("kind") == "photo" and not custom_name:
            event = re.sub(r"[^\w.-]+", "_", session.get("event_name", "Event")).strip("_") or "Event"
            day = datetime.now(self.timezone).strftime("%Y%m%d")
            stem = Path(filename).stem or f"file_{index}.jpg"
            suffix = Path(filename).suffix or ".jpg"
            prefix = f"{event}_{day}_"
            if not stem.startswith(prefix):
                filename = f"{prefix}{stem}{suffix}"
        return filename

    def _finalize_approval(self, session_id: str, session: dict[str, Any]) -> None:
        temp_path: Path | None = None
        try:
            edited_folder = self.drive.ensure_bucket_folder(session["event_id"], "edited")
            media_items = session.get("media_items") or [session["media"]]
            uploads = []
            for index, media in enumerate(media_items):
                temp_path, downloaded_name = download_telegram_file(self.bot.config.token, media["file_id"])
                file_name = self._drive_file_name(session, media, downloaded_name, index)
                uploaded = self.drive.upload_file(
                    temp_path, edited_folder.id, file_name=file_name,
                    mime_type=media.get("mime_type"), idempotency_key=f"edited-{session_id}-{index}",
                    batch_id=session.get("batch_id"),
                )
                uploads.append(uploaded)
                session.update({
                    "drive_link": uploads[0].web_view_link,
                    "drive_links": [file.web_view_link for file in uploads],
                    "drive_file_ids": [file.id for file in uploads],
                    "drive_parent_id": edited_folder.id,
                    "edited_folder_id": edited_folder.id,
                    "edited_folder_link": edited_folder.web_view_link,
                })
                self._save(session_id, session)
                temp_path.unlink(missing_ok=True)
                temp_path = None
            upload = uploads[0]
            file_name = upload.name
            session.update({
                "drive_link": upload.web_view_link,
                "drive_links": [file.web_view_link for file in uploads],
                "drive_file_ids": [file.id for file in uploads],
                "drive_parent_id": edited_folder.id,
                "edited_folder_id": edited_folder.id,
                "edited_folder_link": edited_folder.web_view_link,
            })
            self._save(session_id, session)
            approvers = session.get("approvers") or self.store.approval_votes(session_id)
            required = self._required_approvals(session, self.bot.config.required_approvals)
            approvers = approvers[:required]
            if len(approvers) < required:
                raise PipelineError(f"Need {required} distinct admin approvals before syncing")
            names = ", ".join(vote["admin_label"] for vote in approvers)
            content_type = session.get("content_type") or file_name
            task_name = f"{session['event_name']} - {content_type}"
            if session.get("batch_id") and f"[{session['batch_id']}]" not in task_name:
                task_name = f"[{session['batch_id']}] {task_name}"
            session["task_name"] = task_name
            self._save(session_id, session)
            page: dict[str, Any] | None = None
            try:
                lower_type = content_type.lower()
                initiative = "Video" if "video" in lower_type or "reel" in lower_type or "after movie" in lower_type else "Collateral"
                notion_type = content_type
                notes = " ".join(part for part in (
                    f"[{session['batch_id']}]" if session.get("batch_id") else "",
                    session.get("caption", ""),
                ) if part)
                if len(uploads) > 1:
                    notes = (notes + "\nAdditional assets:\n" + "\n".join(file.web_view_link for file in uploads[1:])).strip()
                values = {
                    "Initiative": initiative,
                    "Overseen By": names,
                    "Notes": notes,
                    "Owner": session.get("owner") or "",
                    "Priority": "Medium",
                    "Raw data received": True,
                    "Status": "Done",
                    "URL": upload.web_view_link,
                    "Content Type": notion_type,
                    "Platforms": session.get("platforms", []),
                    "Post Date": session.get("post_date"),
                    "Posted": False,
                }
                session["notion_pending_values"] = values
                self._save(session_id, session)
                page = self._sync_or_offer_notion_match(
                    session_id, session, task_name, values, "done",
                )
                session.pop("notion_warning", None)
            except Exception as exc:
                session["notion_warning"] = str(exc)
            session.update({"task_name": session.get("task_name") or task_name, "phase": "done"})
            item = self.bot.service.get(session["content_id"])
            if item.status == Status.QC_PENDING:
                self.bot.service.transition(
                    item.content_id, Status.APPROVED,
                    "telegram:" + ",".join(str(vote["admin_id"]) for vote in approvers), admin=True,
                )
            item.asset_links = session["drive_links"]
            item.updated_at = utc_now()
            self.store.save(item)
            session["phase"] = "notion_check"
            self._save(session_id, session)
            if session.get("notion_match_pending"):
                session["phase"] = "notion_match"
                session["status"] = "active"
                self._save(session_id, session)
                self._show_notion_match_card(session_id, session)
            elif page:
                self._show_notion_completion(session_id, session, page)
            else:
                self._show_drive_result(session_id, session)
        except Exception as exc:
            session["phase"] = "finalization_error"
            session["last_error"] = str(exc)
            self._save(session_id, session)
            text = self._qc_caption(session, len(self.store.approval_votes(session_id))) + f"\n\n⚠️ Approval saved; Drive/Notion sync needs retry: {exc}"
            required = self._required_approvals(session, self.bot.config.required_approvals)
            self._edit_qc_card(session, text, self._qc_keyboard(session_id, len(self.store.approval_votes(session_id)), required, retry=True))
        finally:
            if temp_path:
                try:
                    temp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _edit_qc_card(self, session: dict[str, Any], caption: str, markup: dict[str, Any]) -> None:
        if not session.get("qc_message_id"):
            return
        payload: dict[str, Any] = {
            "chat_id": self.bot.config.admin_chat_id,
            "message_id": int(session["qc_message_id"]),
            "caption": caption[:1024],
            "reply_markup": markup,
        }
        self.bot.api.call("editMessageCaption", payload)


    def on_revision_request(self, content_id: str, note: str) -> None:
        for session_id, session in self.store.list_workflow_sessions():
            if session.get("content_id") == content_id:
                with self._session_lock(session_id):
                    session = self.store.get_workflow_session(session_id) or session
                    session["phase"] = "revision_requested"
                    session["revision_request"] = note
                    self._save(session_id, session)
                return

    def resume_finalizing(self) -> None:
        for session_id, session in self.store.list_workflow_sessions():
            with self._session_lock(session_id):
                try:
                    if session.get("phase") == "raw_finalizing":
                        self._finalize_raw(session_id, session)
                    elif session.get("phase") == "finalizing":
                        self._finalize_approval(session_id, session)
                    elif session.get("phase") == "ready_qc" and not session.get("qc_message_id"):
                        self._send_media_qc_card(session_id, session)
                    elif session.get("phase") == "setting_qc_card" and session.get("qc_message_id"):
                        required = self._required_approvals(session, self.bot.config.required_approvals)
                        self._edit_qc_card(session, self._qc_caption(session, 0), self._qc_keyboard(session_id, 0, required))
                        session["phase"] = "awaiting_qc"
                        self._save(session_id, session)
                except Exception as exc:
                    session["last_error"] = str(exc)
                    self._save(session_id, session)

    def _edit_text(self, session: dict[str, Any], text: str, markup: dict[str, Any]) -> None:
        if not session.get("dialog_message_id"):
            return
        if not text.startswith("📍 "):
            text = f"{self._breadcrumb(session)}\n{text}"
        self.bot.api.call("editMessageText", {
            "chat_id": int(session["source"]["chat_id"]),
            "message_id": int(session["dialog_message_id"]),
            "text": text[:4000], "reply_markup": markup,
        })
