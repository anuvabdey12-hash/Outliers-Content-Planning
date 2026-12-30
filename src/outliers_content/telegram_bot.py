"""Telegram long-polling adapter for content intake and admin QC."""

from __future__ import annotations

import os
import re
import threading
import time
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime
from dataclasses import dataclass
from typing import Any

import httpx

from .content_pipeline import ContentPipeline
from .google_drive import DriveError
from .http_client import LONG_POLL_TIMEOUT, request_with_retry
from .models import Status
from .notion import NotionError
from .service import ContentService, WorkflowError
from .storage import SQLiteStore


class TelegramError(RuntimeError):
    """Telegram API or configuration failure."""


_AUTO_THREAD = object()


@dataclass(frozen=True, slots=True)
class TelegramConfig:
    token: str
    admin_chat_id: int
    admin_user_ids: frozenset[int]
    required_approvals: int
    intake_chat_ids: frozenset[int]
    intake_thread_ids: frozenset[int]
    admin_thread_id: int | None
    final_dispatch_thread_id: int | None
    database_path: str

    @classmethod
    def from_env(cls, database_path: str | None = None) -> "TelegramConfig":
        token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
        admin_chat = os.getenv("TELEGRAM_ADMIN_CHAT_ID", "").strip()
        admin_ids = os.getenv("TELEGRAM_ADMIN_IDS", "").strip()
        required_approvals = os.getenv("TELEGRAM_REQUIRED_APPROVALS", "").strip()
        intake_ids = os.getenv("TELEGRAM_INTAKE_CHAT_IDS", "").strip()
        intake_thread_ids = os.getenv("TELEGRAM_INTAKE_THREAD_IDS", "").strip()
        admin_thread_id = os.getenv("TELEGRAM_ADMIN_THREAD_ID", "").strip()
        final_dispatch_thread_id = os.getenv("TELEGRAM_FINAL_DISPATCH_THREAD_ID", "").strip()
        if not token or not admin_chat or not admin_ids:
            raise TelegramError(
                "Set TELEGRAM_BOT_TOKEN, TELEGRAM_ADMIN_CHAT_ID, and TELEGRAM_ADMIN_IDS; "
                "keep values in the local environment, not in Git."
            )
        try:
            parsed_admin_ids = frozenset(int(value.strip()) for value in admin_ids.split(",") if value.strip())
            parsed_intake_ids = frozenset(int(value.strip()) for value in intake_ids.split(",") if value.strip())
            parsed_intake_thread_ids = frozenset(
                int(value.strip()) for value in intake_thread_ids.split(",") if value.strip()
            )
            parsed_admin_chat = int(admin_chat)
            parsed_admin_thread = int(admin_thread_id) if admin_thread_id else None
            parsed_final_dispatch_thread = int(final_dispatch_thread_id) if final_dispatch_thread_id else None
        except ValueError as exc:
            raise TelegramError("Telegram chat and user IDs must be integers, comma-separated where needed") from exc
        if not parsed_admin_ids:
            raise TelegramError("TELEGRAM_ADMIN_IDS must include at least one distinct admin user ID")
        try:
            required_count = int(required_approvals) if required_approvals else min(2, len(parsed_admin_ids))
        except ValueError as exc:
            raise TelegramError("TELEGRAM_REQUIRED_APPROVALS must be an integer") from exc
        if required_count < 1 or required_count > len(parsed_admin_ids):
            raise TelegramError(
                "TELEGRAM_REQUIRED_APPROVALS must be at least 1 and no greater than the number of configured admins"
            )
        return cls(
            token=token,
            admin_chat_id=parsed_admin_chat,
            admin_user_ids=parsed_admin_ids,
            required_approvals=required_count,
            intake_chat_ids=parsed_intake_ids,
            intake_thread_ids=parsed_intake_thread_ids,
            admin_thread_id=parsed_admin_thread,
            final_dispatch_thread_id=parsed_final_dispatch_thread,
            database_path=database_path or os.getenv("OUTLIERS_DB_PATH", "data/outliers.db"),
        )


class TelegramAPI:
    def __init__(self, token: str, timeout: int = 15) -> None:
        self.base_url = f"https://api.telegram.org/bot{token}/"
        self.timeout = timeout

    def call(
        self, method: str, payload: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
    ) -> Any:
        try:
            response = request_with_retry(
                "POST", self.base_url + method, json=payload or {},
                headers={"Content-Type": "application/json"},
                timeout=timeout or httpx.Timeout(connect=5.0, read=self.timeout, write=15.0, pool=5.0),
            )
            result = response.json()
        except (httpx.HTTPError, ValueError, RuntimeError) as exc:
            raise TelegramError(f"Telegram request failed during {method}: {exc}") from exc
        if not result.get("ok"):
            code = result.get("error_code", response.status_code)
            raise TelegramError(f"Telegram rejected {method} ({code}): {result.get('description', 'unknown error')}")
        return result.get("result")


class TelegramBot:
    def __init__(self, config: TelegramConfig, store: SQLiteStore | None = None) -> None:
        self.config = config
        self.store = store or SQLiteStore(config.database_path)
        self.service = ContentService(self.store)
        self.api = TelegramAPI(config.token)
        self.pipeline = ContentPipeline(self, self.store)
        self.album_buffers: dict[tuple[int, str], dict[str, Any]] = {}
        self.executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="outliers-work")
        self._ordered_tasks: dict[tuple[Any, ...], Future[None]] = {}
        self._ordered_tasks_lock = threading.Lock()

    def _run_background(self, function: Any, *args: Any) -> None:
        try:
            function(*args)
        except Exception as exc:
            print(f"Telegram background task: {exc}")

    def _submit(self, function: Any, *args: Any) -> None:
        self.executor.submit(self._run_background, function, *args)

    def _submit_ordered(self, key: tuple[Any, ...], function: Any, *args: Any) -> None:
        with self._ordered_tasks_lock:
            previous = self._ordered_tasks.get(key)
            future = self.executor.submit(self._run_after, previous, function, args)
            self._ordered_tasks[key] = future

        def clear(completed: Future[None]) -> None:
            with self._ordered_tasks_lock:
                if self._ordered_tasks.get(key) is completed:
                    self._ordered_tasks.pop(key, None)

        future.add_done_callback(clear)

    def _run_after(self, previous: Future[None] | None, function: Any, args: tuple[Any, ...]) -> None:
        if previous is not None:
            try:
                previous.result()
            except Exception:
                pass
        self._run_background(function, *args)

    def close(self) -> None:
        self.executor.shutdown(wait=False, cancel_futures=True)

    def run(self) -> None:
        offset = int(self.store.get_state("telegram_update_offset", "0"))
        print("Telegram bot is polling. Press Ctrl+C to stop.")
        self._submit(self.pipeline.resume_finalizing)
        self._submit(self.deliver_pending_qc)
        while True:
            try:
                updates = self.api.call(
                    "getUpdates",
                    {"offset": offset, "timeout": 20, "allowed_updates": ["message", "callback_query"]},
                    timeout=LONG_POLL_TIMEOUT,
                )
                for update in updates:
                    self.handle_update(update)
                    offset = int(update["update_id"]) + 1
                    self.store.set_state("telegram_update_offset", str(offset))
                self.flush_albums()
            except KeyboardInterrupt:
                print("Telegram bot stopped.")
                self.close()
                return
            except (TelegramError, DriveError, NotionError) as exc:
                print(f"Telegram adapter: {exc}")
                time.sleep(0.5)

    def handle_update(self, update: dict[str, Any]) -> None:
        if "callback_query" in update:
            self.handle_callback(update["callback_query"])
        elif "message" in update:
            message = update["message"]
            group_id = message.get("media_group_id")
            chat_id = int(message.get("chat", {}).get("id", 0))
            thread_id = message.get("message_thread_id")
            thread_id = int(thread_id) if thread_id is not None else None
            # Review Collaterals is deliberately manual-only. Drop every inbound
            # update before prompt lookup or album buffering.
            if self.is_review_location(chat_id, thread_id):
                return
            reply = message.get("reply_to_message") or {}
            has_pending_text = self.pipeline.has_active_text_prompt(message) or bool(
                self.store.find_pending_revision(
                    chat_id, int(message.get("from", {}).get("id", 0)), thread_id,
                    int(reply.get("message_id", 0)) or None,
                )
            )
            is_final_dispatch = self.is_final_dispatch_location(chat_id, thread_id)
            if group_id and not has_pending_text and (self.is_intake_location(chat_id, thread_id) or is_final_dispatch):
                key = (chat_id, str(group_id))
                album = self.album_buffers.setdefault(key, {"messages": [], "last_seen": time.monotonic(), "update_id": int(update["update_id"])})
                if all(int(existing["message_id"]) != int(message["message_id"]) for existing in album["messages"]):
                    album["messages"].append(message)
                album["last_seen"] = time.monotonic()
                album["update_id"] = max(album["update_id"], int(update["update_id"]))
                return
            key = ("message", chat_id, thread_id, int(message.get("from", {}).get("id", 0)))
            self._submit_ordered(key, self.handle_message, message, int(update["update_id"]))

    def flush_albums(self) -> None:
        now = time.monotonic()
        ready = [key for key, album in self.album_buffers.items() if now - album["last_seen"] >= 1.5]
        for key in ready:
            album = self.album_buffers.pop(key)
            messages = sorted(album["messages"], key=lambda item: int(item["message_id"]))
            if not messages:
                continue
            first = messages[0]
            key = (
                "message", int(first["chat"]["id"]), first.get("message_thread_id"),
                int(first.get("from", {}).get("id", 0)),
            )
            self._submit_ordered(key, self._process_album, messages, album["update_id"])

    def _process_album(self, messages: list[dict[str, Any]], update_id: int) -> None:
        first = messages[0]
        first_thread = first.get("message_thread_id")
        try:
            if self.is_intake_location(int(first["chat"]["id"]), first_thread):
                self.pipeline.begin_intake(first, update_id, album_messages=messages)
            elif self.is_final_dispatch_location(int(first["chat"]["id"]), first_thread):
                self.pipeline.begin_final_dispatch(first, update_id, album_messages=messages)
        except (TelegramError, DriveError, NotionError) as exc:
            self.send_message(
                int(first["chat"]["id"]), f"Could not start filing: {exc}",
                message_thread_id=first.get("message_thread_id"),
                reply_to_message_id=int(first["message_id"]),
            )

    def handle_message(self, message: dict[str, Any], update_id: int) -> None:
        user = message.get("from", {})
        if user.get("is_bot"):
            return
        user_id = int(user.get("id", 0))
        chat = message.get("chat", {})
        chat_id = int(chat.get("id", 0))
        thread_id = message.get("message_thread_id")
        thread_id = int(thread_id) if thread_id is not None else None
        if self.is_review_location(chat_id, thread_id):
            return
        text = (message.get("text") or message.get("caption") or "").strip()

        reply = message.get("reply_to_message") or {}
        is_intake_location = self.is_intake_location(chat_id, thread_id)
        # SQLite prompt state takes priority over intake and review routing.
        if self.pipeline.handle_reply(message):
            return

        pending = self.store.find_pending_revision(
            chat_id, user_id, thread_id, int(reply.get("message_id", 0)) or None,
        )
        if pending:
            prompt_id = int(pending["prompt_message_id"])
            if not text:
                error_message = self.send_message(
                    chat_id, "Please include the requested changes as text.",
                    message_thread_id=thread_id,
                    reply_to_message_id=int(message["message_id"]),
                    reply_markup={"force_reply": True, "selective": True},
                )
                self.store.delete_pending_revision(prompt_id)
                self.store.save_pending_revision(
                    int(error_message["message_id"]), chat_id, user_id,
                    pending["content_id"], int(pending["revision"]), thread_id,
                )
                return
            try:
                item = self.service.transition(
                    pending["content_id"], Status.REVISION_REQUESTED, f"telegram:{user_id}",
                    note=text, admin=True, expected_revision=int(pending["revision"]),
                )
                self.pipeline.on_revision_request(item.content_id, text)
                self.store.delete_pending_revision(prompt_id)
                self.send_message(chat_id, f"Changes recorded for {item.content_id}. The creator can revise it now.", message_thread_id=thread_id)
            except WorkflowError as exc:
                error_message = self.send_message(
                    chat_id, f"Could not record changes: {exc}",
                    message_thread_id=thread_id,
                    reply_to_message_id=int(message["message_id"]),
                    reply_markup={"force_reply": True, "selective": True},
                )
                self.store.delete_pending_revision(prompt_id)
                self.store.save_pending_revision(
                    int(error_message["message_id"]), chat_id, user_id,
                    pending["content_id"], int(pending["revision"]), thread_id,
                )
            return

        batch_prompt = self.store.find_batch_prompt(
            chat_id, thread_id, user_id, int(reply.get("message_id", 0)) or None,
        )
        if batch_prompt:
            self._handle_batch_text_reply(batch_prompt, message, text)
            return

        command, _, command_arg = text.partition(" ")
        command = command.split("@", 1)[0].lower()
        if command == "/batch":
            if command_arg.strip():
                self._show_batch_id(command_arg.strip(), chat_id, thread_id, user_id)
            else:
                self._show_batch_list(chat_id, thread_id, 0)
            return
        if command == "/notion":
            if not command_arg.strip():
                self._show_notion_batch_list(chat_id, thread_id)
            elif command_arg.strip().upper().startswith("OUT-"):
                self._show_batch_id(command_arg.strip(), chat_id, thread_id, user_id)
            else:
                batch = self.store.get_batch_for_notion_page(command_arg.strip())
                if batch:
                    self._show_batch_id(batch["batch_id"], chat_id, thread_id, user_id)
                else:
                    self.send_message(chat_id, "No linked OUT-XXXX batch was found for that Notion page.", message_thread_id=thread_id)
            return
        if command == "/unposted":
            self._show_unposted(chat_id, thread_id)
            return

        if command == "/id":
            thread_value = str(thread_id) if thread_id is not None else "none (General or non-topic message)"
            self.send_message(
                chat_id,
                f"chat_id={chat_id}\nmessage_thread_id={thread_value}\nyour_user_id={user_id}",
                message_thread_id=thread_id,
                reply_to_message_id=int(message["message_id"]),
            )
            return
        if command == "/help":
            self.send_message(chat_id, "Send an idea, link, or media in RAW DUMP to create a tracked batch. Send final/edited media in Final Dispatch to file it under an event's Edited folder; include its CNT-... ID in the caption or reply to link existing content. Review Collaterals is manual-only and ignored by the bot. Use /batch [OUT-XXXX] or /notion [OUT-XXXX|page_id] to view and edit linked rows, and /unposted to review tasks not marked Posted. Use /idea <idea> for a command-based capture (without a batch ID). Admins can use /qc <content_id> to send a QC card.")
            return
        if command == "/qc":
            if user_id not in self.config.admin_user_ids:
                self.send_message(chat_id, "Only configured admins can send QC cards.")
                return
            try:
                sent = self.send_qc_card(command_arg.strip())
                if not sent:
                    self.send_message(chat_id, "A QC card for this draft revision was already sent.")
            except (TelegramError, WorkflowError) as exc:
                self.send_message(chat_id, str(exc))
            return

        if command == "/idea":
            self.pipeline.handle_new_message(message, update_id)
            return
        if text.startswith("/"):
            return

        # A media message in RAW DUMP starts a single filing card (albums are
        # grouped before they reach this handler).
        if is_intake_location and self.pipeline._media(message):
            self.pipeline.handle_new_message(message, update_id)
            return

        if self.is_final_dispatch_location(chat_id, thread_id):
            if self.pipeline._media(message):
                self.pipeline.begin_final_dispatch(message, update_id)
            return

        # The intake and admin topics may share a supergroup. Route intake
        # updates before looking for admin change replies so thread 50 can
        # never enter that handler.
        if is_intake_location:
            self.pipeline.handle_new_message(message, update_id)
            return

        self.pipeline.handle_new_message(message, update_id)

    def capture(
        self,
        message: dict[str, Any],
        update_id: int,
        title: str,
        source_type: str,
        file_ids: list[str],
        brief: str | None = None,
    ) -> None:
        chat = message["chat"]
        user = message.get("from", {})
        chat_id = int(chat["id"])
        message_id = int(message["message_id"])
        user_id = int(user.get("id", 0))
        metadata = {
            "telegram": {
                "chat_id": chat_id,
                "message_id": message_id,
                "message_thread_id": message.get("message_thread_id"),
                "update_id": update_id,
                "file_ids": file_ids,
                "username": user.get("username"),
            }
        }
        item = self.service.create(
            title, source_type, f"telegram:{user_id}",
            idempotency_key=f"telegram-message:{chat_id}:{message_id}",
            brief=brief,
            source_metadata=metadata,
        )
        self.send_message(chat_id, f"Captured {item.content_id} ({item.status.value}).")

    @staticmethod
    def media_file_ids(message: dict[str, Any]) -> tuple[list[str], str]:
        if message.get("photo"):
            return [message["photo"][-1]["file_id"]], "photo"
        for kind in ("video", "animation", "document", "audio", "voice"):
            if message.get(kind):
                return [message[kind]["file_id"]], kind
        return [], ""

    def deliver_pending_qc(self) -> None:
        for item in self.store.list_items(Status.QC_PENDING.value):
            if item.source_type == "edited_asset":
                continue
            self.send_qc_card(item.content_id)

    def send_qc_card(self, content_id: str) -> bool:
        if not content_id:
            raise TelegramError("Usage: /qc <content_id>")
        item = self.service.get(content_id)
        if item.status != Status.QC_PENDING:
            raise TelegramError(f"{content_id} is {item.status.value}; QC cards require QC_PENDING")
        if self.store.qc_notification_sent(item.content_id, item.draft_revision):
            return False
        lines = [
            *([f"🆔 Batch: {batch['batch_id']}"] if (batch := self.store.get_batch_for_content(item.content_id)) else []),
            f"QC review: {item.content_id}",
            f"Title: {item.title}",
            f"Revision: {item.draft_revision}",
            f"Channels: {', '.join(item.channels or []) or 'not set'}",
            f"Audience: {item.target_audience or 'not set'}",
            "",
            item.draft_copy or "Draft copy is empty.",
        ]
        if item.asset_links:
            lines.extend(["", "Assets:", *item.asset_links])
        body = "\n".join(lines)
        if len(body) > 3800:
            body = body[:3780] + "\n… (truncated; open the content record for the full draft)"
        keyboard = {"inline_keyboard": [
            [{"text": "Approve", "callback_data": f"approve:{item.content_id}:{item.draft_revision}"}],
            [{"text": "Request changes", "callback_data": f"revise:{item.content_id}:{item.draft_revision}"}],
        ]}
        sent = self.send_message(self.config.admin_chat_id, body, reply_markup=keyboard)
        self.store.mark_qc_notification_sent(item.content_id, item.draft_revision, self.config.admin_chat_id, int(sent["message_id"]))
        return True

    def _batch_allowed(self, batch: dict[str, Any], user_id: int) -> bool:
        # Batch views and Notion field edits are collaborative. Destructive
        # actions are checked separately against TELEGRAM_ADMIN_IDS.
        return True

    def _show_notion_batch_list(self, chat_id: int, thread_id: int | None) -> None:
        linked = [batch for batch in self.store.list_batches(50) if batch.get("notion_page_id")]
        if not linked:
            self.send_message(chat_id, "No linked Notion rows have been recorded yet.", message_thread_id=thread_id)
            return
        rows = [[{"text": f"📝 {batch['batch_id']}", "callback_data": f"batch:view:{batch['batch_id']}"}] for batch in linked[:10]]
        rows.append([{"text": "❌ Cancel", "callback_data": "batch:cancel"}])
        self.send_message(chat_id, "Linked Notion rows:", {"inline_keyboard": rows}, message_thread_id=thread_id)

    def _show_batch_id(self, batch_id: str, chat_id: int, thread_id: int | None, user_id: int) -> None:
        batch = self.store.get_batch(batch_id)
        if not batch:
            self.send_message(chat_id, f"Batch {batch_id.upper()} was not found.", message_thread_id=thread_id)
            return
        if not self._batch_allowed(batch, user_id):
            self.send_message(chat_id, "🔒 Only the uploader or a configured admin can open this batch.", message_thread_id=thread_id)
            return
        page = None
        try:
            if batch.get("notion_page_id"):
                page = self.pipeline.notion.get_page(batch["notion_page_id"])
            else:
                page = self.pipeline.notion.get_task(batch["batch_id"])
                if page:
                    batch["notion_page_id"] = page["id"]
                    batch["notion_page_url"] = page.get("url", "")
                    batch["task_name"] = self.pipeline.notion.page_text(page, "Task")
                    self.store.update_batch(batch["batch_id"], notion_page_id=page["id"], notion_page_url=page.get("url", ""), task_name=batch["task_name"])
        except NotionError as exc:
            notion_warning = f"Notion lookup unavailable: {exc}"
        else:
            notion_warning = "Notion task not found yet." if not page else ""
        if page:
            task = self.pipeline.notion.page_text(page, "Task") or batch.get("task_name") or "(untitled)"
            status = self.pipeline.notion.page_text(page, "Status") or "(empty)"
            owner = self.pipeline.notion.page_text(page, "Owner") or "(empty)"
            post_date = self.pipeline.notion.page_text(page, "Post Date") or "(empty)"
            platforms = self.pipeline.notion.page_text(page, "Platforms") or "(empty)"
            posted = page.get("properties", {}).get("Posted", {}).get("checkbox", False)
            posted_text = "✅ Posted" if posted else "⏳ Not Posted Yet"
        else:
            task, status, owner, post_date, platforms, posted_text = (
                batch.get("task_name") or "(not logged)", "(unknown)", "(empty)", "(empty)", "(empty)", "⏳ Not Posted Yet",
            )
        lines = [
            f"🆔 Batch ID: {batch['batch_id']}",
            f"Event Path: {batch.get('year_folder') or '?'} › {batch.get('event_folder') or '?'}",
            f"Uploader: {batch['owner_user_id']}",
            "Raw Drive Links:", *(batch.get("raw_drive_links") or ["(none)"]),
            "Edited Drive Links:", *(batch.get("edited_drive_links") or ["(none)"]),
            "", f"Live Notion Status — Task: {task} | Status: {status} | Owner: {owner}",
            f"Post Date: {post_date} | Platforms: {platforms} | {posted_text}",
        ]
        if notion_warning:
            lines.append(f"⚠️ {notion_warning}")
        buttons: list[list[dict[str, str]]] = []
        if page:
            buttons.append([{"text": "✏️ Edit Notion Details", "callback_data": f"batch:edit:{batch['batch_id']}"}])
        if batch.get("raw_drive_file_ids") or batch.get("edited_drive_file_ids"):
            buttons.append([{"text": "📁 Move Drive Files", "callback_data": f"batch:move:{batch['batch_id']}"}])
        if user_id in self.config.admin_user_ids:
            buttons.append([{"text": "🗑️ Admin: Delete Batch (Drive + Notion)", "callback_data": f"batch:delete:{batch['batch_id']}"}])
        if batch.get("notion_page_url"):
            buttons.append([{"text": "🔗 Open Notion", "url": batch["notion_page_url"]}])
        self.send_message(chat_id, "\n".join(lines), {"inline_keyboard": buttons} if buttons else None, message_thread_id=thread_id)

    def _show_batch_list(self, chat_id: int, thread_id: int | None, offset: int) -> None:
        rows = self.store.list_batches(10, offset)
        if not rows and offset == 0:
            self.send_message(chat_id, "No batches have been recorded yet.", message_thread_id=thread_id)
            return
        keyboard = [[{"text": f"🆔 {row['batch_id']}", "callback_data": f"batch:view:{row['batch_id']}"}] for row in rows]
        nav = []
        if offset > 0:
            nav.append({"text": "⬅️ Back", "callback_data": f"batch:list:{max(0, offset - 10)}"})
        if len(rows) == 10:
            nav.append({"text": "Next ➡️", "callback_data": f"batch:list:{offset + 10}"})
        nav.append({"text": "❌ Cancel", "callback_data": "batch:cancel"})
        keyboard.append(nav)
        self.send_message(chat_id, "Recent content batches:", {"inline_keyboard": keyboard}, message_thread_id=thread_id)

    def _show_unposted(self, chat_id: int, thread_id: int | None, offset: int = 0) -> None:
        try:
            pages = self.pipeline.notion.list_unposted_tasks()
        except NotionError as exc:
            self.send_message(chat_id, f"Could not query unposted Notion tasks: {exc}", message_thread_id=thread_id)
            return
        today = datetime.now(self.pipeline.timezone).date()
        entries: list[tuple[str, str]] = []
        for page in pages:
            task = self.pipeline.notion.page_text(page, "Task") or "(untitled)"
            notes = self.pipeline.notion.page_text(page, "Notes")
            match = re.search(r"\bOUT-\d{4,}\b", f"{task} {notes}", flags=re.IGNORECASE)
            if not match:
                continue
            batch_id = match.group(0).upper()
            post_date = self.pipeline.notion.page_text(page, "Post Date") or "(no date)"
            flagged = ""
            try:
                if datetime.fromisoformat(post_date).date() <= today:
                    flagged = "⚠️ "
            except ValueError:
                pass
            owner = self.pipeline.notion.page_text(page, "Owner") or "(unassigned)"
            entries.append((batch_id, f"{flagged}{batch_id} · {task} · {post_date} · {owner}"))
        if not entries:
            self.send_message(chat_id, "No unposted Notion tasks with a batch ID were found.", message_thread_id=thread_id)
            return
        visible = entries[offset:offset + 10]
        rows = [[{"text": f"🆔 {batch_id}", "callback_data": f"batch:view:{batch_id}"}] for batch_id, _ in visible]
        nav = []
        if offset > 0:
            nav.append({"text": "⬅️ Back", "callback_data": f"batch:unposted:{max(0, offset - 10)}"})
        if offset + 10 < len(entries):
            nav.append({"text": "Next ➡️", "callback_data": f"batch:unposted:{offset + 10}"})
        nav.append({"text": "❌ Cancel", "callback_data": "batch:cancel"})
        rows.append(nav)
        body = "Unposted content:\n" + "\n".join(line for _, line in visible)
        self.send_message(chat_id, body, {"inline_keyboard": rows}, message_thread_id=thread_id)

    def _batch_edit_menu(self, batch: dict[str, Any], chat_id: int, thread_id: int | None) -> None:
        fields = [
            ("Post Date", "post_date"), ("Owner", "owner"), ("Status", "status"),
            ("Content Type", "content_type"), ("Platforms", "platforms"), ("Place", "place"),
            ("Notes", "notes"), ("Posted", "posted"),
            ("Instagram Caption", "caption_ig"), ("LinkedIn Caption", "caption_li"), ("X Caption", "caption_tw"),
        ]
        rows = [[{"text": label, "callback_data": f"batch:field:{batch['batch_id']}:{field}"}] for label, field in fields]
        rows.append([{"text": "⬅️ Back", "callback_data": f"batch:view:{batch['batch_id']}"}, {"text": "❌ Cancel", "callback_data": "batch:cancel"}])
        self.send_message(chat_id, f"🆔 Batch {batch['batch_id']} — choose a Notion field to edit:", {"inline_keyboard": rows}, message_thread_id=thread_id)

    def _handle_batch_text_reply(self, prompt: dict[str, Any], message: dict[str, Any], text: str) -> None:
        chat_id = int(message["chat"]["id"])
        thread_id = message.get("message_thread_id")
        user_id = int(message.get("from", {}).get("id", 0))
        prompt_id = int(prompt["prompt_message_id"])
        try:
            if not text:
                raise NotionError("Please enter a value as text.")
            batch = self.store.get_batch(prompt["batch_id"])
            if not batch:
                raise TelegramError("This batch no longer exists.")
            if not batch.get("notion_page_id"):
                page = self.pipeline.notion.get_task(batch["batch_id"])
                if not page:
                    raise NotionError("The Notion row for this batch was not found.")
                batch["notion_page_id"] = page["id"]
            field = prompt["input_field"]
            notion_field = {"post_date": "Post Date", "owner": "Owner", "status": "Status", "content_type": "Content Type", "platforms": "Platforms", "place": "Place", "notes": "Notes", "posted": "Posted", "caption_ig": "Caption_IG", "caption_li": "Caption_LI", "caption_tw": "Caption_TW"}[field]
            value: Any = text.strip()
            if field == "post_date":
                value = self.pipeline.notion.normalize_date(value)
            elif field == "status":
                value = self.pipeline.notion.resolve_status_option(value)
                if not value:
                    raise NotionError("That value does not match a Status option in the Notion database.")
            elif field in {"owner", "content_type", "place"}:
                definition = self.pipeline.notion.schema.get(notion_field, {})
                if definition.get("type") in {"select", "status"}:
                    value = self.pipeline.notion.resolve_select_option(notion_field, value)
                    if not value:
                        raise NotionError(f"That value does not match an available {notion_field} option.")
            elif field == "posted":
                normalized = value.casefold()
                if normalized not in {"yes", "no", "true", "false", "posted", "not posted", "1", "0"}:
                    raise NotionError("Reply yes or no for Posted.")
                value = normalized in {"yes", "true", "posted", "1"}
            elif field == "platforms":
                definition = self.pipeline.notion.schema.get("Platforms", {}).get("multi_select", {})
                choices = {option.get("name", "").casefold(): option.get("name", "") for option in definition.get("options", [])}
                requested = [part.strip() for part in value.split(",") if part.strip()]
                unknown = [part for part in requested if part.casefold() not in choices]
                if unknown:
                    raise NotionError("Unknown platform option(s): " + ", ".join(unknown))
                value = [choices[part.casefold()] for part in requested]
            page = self.pipeline.notion.update_task(batch["notion_page_id"], {notion_field: value})
            self.store.update_batch(batch["batch_id"], notion_page_id=page["id"], notion_page_url=page.get("url", ""))
            self.store.delete_batch_prompt(prompt_id)
            self.send_message(chat_id, f"✅ Updated {notion_field} for {batch['batch_id']}.", message_thread_id=thread_id)
            self._show_batch_id(batch["batch_id"], chat_id, thread_id, user_id)
        except (NotionError, TelegramError, KeyError) as exc:
            error = self.send_message(chat_id, f"⚠️ {exc}\nPlease reply with a corrected value.", message_thread_id=thread_id, reply_to_message_id=int(message["message_id"]), reply_markup={"force_reply": True, "selective": True})
            self.store.delete_batch_prompt(prompt_id)
            self.store.save_batch_prompt(int(error["message_id"]), chat_id, thread_id, user_id, prompt["batch_id"], prompt["input_field"])

    def handle_batch_callback(self, callback: dict[str, Any]) -> bool:
        data = callback.get("data", "")
        if not data.startswith("batch:"):
            return False
        message = callback.get("message", {})
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        user_id = int(callback.get("from", {}).get("id", 0))
        parts = data.split(":")
        try:
            action = parts[1]
            if action == "cancel":
                self.send_message(chat_id, "Batch action cancelled.", message_thread_id=thread_id)
                return True
            if action == "list":
                self._show_batch_list(chat_id, thread_id, int(parts[2]))
                return True
            if action == "unposted":
                self._show_unposted(chat_id, thread_id, int(parts[2]))
                return True
            batch = self.store.get_batch(parts[2]) if len(parts) > 2 else None
            if not batch:
                raise TelegramError("This batch no longer exists.")
            if not self._batch_allowed(batch, user_id):
                raise TelegramError("🔒 Only the uploader or a configured admin can manage this batch.")
            if action == "view":
                self._show_batch_id(batch["batch_id"], chat_id, thread_id, user_id)
            elif action == "edit":
                if not batch.get("notion_page_id"):
                    page = self.pipeline.notion.get_task(batch["batch_id"])
                    if not page:
                        raise NotionError("The Notion row for this batch was not found.")
                    task_name = self.pipeline.notion.page_text(page, "Task")
                    self.store.update_batch(batch["batch_id"], notion_page_id=page["id"], notion_page_url=page.get("url", ""), task_name=task_name)
                    batch["notion_page_id"] = page["id"]
                    batch["task_name"] = task_name
                self._batch_edit_menu(batch, chat_id, thread_id)
            elif action == "field":
                field = parts[3]
                labels = {"post_date": "Post Date (YYYY-MM-DD)", "owner": "Owner", "status": "Status", "content_type": "Content Type", "posted": "Posted (yes/no)", "platforms": "Platforms (comma-separated)", "place": "Place", "notes": "Notes", "caption_ig": "Instagram caption", "caption_li": "LinkedIn caption", "caption_tw": "X caption"}
                if field not in labels:
                    raise TelegramError("Unknown Notion field.")
                prompt = self.send_message(chat_id, f"🆔 {batch['batch_id']} — reply with {labels[field]}.", message_thread_id=thread_id, reply_markup={"force_reply": True, "selective": True})
                self.store.save_batch_prompt(int(prompt["message_id"]), chat_id, thread_id, user_id, batch["batch_id"], field)
            elif action == "move":
                folders = self.pipeline.drive.list_root_folders()
                rows = [[{"text": folder.name, "callback_data": f"batch:move_year:{batch['batch_id']}:{folder.id}"}] for folder in folders]
                rows.append([{"text": "❌ Cancel", "callback_data": "batch:cancel"}])
                self.send_message(chat_id, f"🆔 {batch['batch_id']} — choose a destination year folder:", {"inline_keyboard": rows}, message_thread_id=thread_id)
            elif action == "move_year":
                year_id = parts[3]
                self.store.set_batch_action_state(batch["batch_id"], user_id, "move", {"year_id": year_id})
                folders = self.pipeline.drive.list_event_folders(year_id)
                rows = [[{"text": folder.name, "callback_data": f"batch:move_event:{batch['batch_id']}:{folder.id}"}] for folder in folders]
                rows.append([{"text": "⬅️ Back", "callback_data": f"batch:move:{batch['batch_id']}"}, {"text": "❌ Cancel", "callback_data": "batch:cancel"}])
                self.send_message(chat_id, "Choose a destination event folder:", {"inline_keyboard": rows}, message_thread_id=thread_id)
            elif action == "move_event":
                state = self.store.get_batch_action_state(batch["batch_id"], user_id, "move") or {}
                year_id, event_id = state.get("year_id"), parts[3]
                if not year_id:
                    raise TelegramError("Choose the destination year again.")
                event = next((folder for folder in self.pipeline.drive.list_event_folders(year_id) if folder.id == event_id), None)
                year = next((folder for folder in self.pipeline.drive.list_root_folders() if folder.id == year_id), None)
                if not event or not year:
                    raise TelegramError("That Drive folder is no longer available.")
                self.store.set_batch_action_state(batch["batch_id"], user_id, "move", {"year_id": year_id, "event_id": event_id})
                buttons = [[{"text": "📥 Raw", "callback_data": f"batch:move_bucket:{batch['batch_id']}:raw"}], [{"text": "✨ Edited", "callback_data": f"batch:move_bucket:{batch['batch_id']}:edited"}]]
                self.send_message(chat_id, f"Move {batch['batch_id']} files into {event.name}:", {"inline_keyboard": buttons}, message_thread_id=thread_id)
            elif action == "move_bucket":
                state = self.store.get_batch_action_state(batch["batch_id"], user_id, "move") or {}
                year_id, event_id, bucket_name = state.get("year_id"), state.get("event_id"), parts[3]
                if not year_id or not event_id:
                    raise TelegramError("Choose the destination folder again.")
                bucket = self.pipeline.drive.ensure_bucket_folder(event_id, bucket_name)
                year = next((folder for folder in self.pipeline.drive.list_root_folders() if folder.id == year_id), None)
                event = next((folder for folder in self.pipeline.drive.list_event_folders(year_id) if folder.id == event_id), None)
                all_ids = list(dict.fromkeys(batch["raw_drive_file_ids"] + batch["edited_drive_file_ids"]))
                links = [self.pipeline.drive.move_file(file_id, bucket.id) for file_id in all_ids]
                moved_field = "raw" if bucket_name == "raw" else "edited"
                self.store.update_batch(
                    batch["batch_id"], year_folder=year.name if year else "", event_folder=event.name if event else "",
                    raw_drive_file_ids=all_ids if moved_field == "raw" else [], raw_drive_links=links if moved_field == "raw" else [],
                    edited_drive_file_ids=all_ids if moved_field == "edited" else [], edited_drive_links=links if moved_field == "edited" else [],
                )
                self.store.clear_batch_action_state(batch["batch_id"], user_id, "move")
                if batch.get("notion_page_id"):
                    self.pipeline.notion.upsert_task(batch.get("task_name") or "Content batch", {"URL": links[0] if links else None}, page_id=batch["notion_page_id"])
                self.send_message(chat_id, f"✅ Moved {len(all_ids)} Drive file(s) for {batch['batch_id']}.", message_thread_id=thread_id)
                self._show_batch_id(batch["batch_id"], chat_id, thread_id, user_id)
            elif action == "delete":
                if user_id not in self.config.admin_user_ids:
                    raise TelegramError("Only configured admins can delete a batch.")
                rows = [
                    [{"text": "🗑️ Trash All Drive Files & Archive Notion Row", "callback_data": f"batch:trash_all:{batch['batch_id']}"}],
                    [{"text": "📁 Trash Drive Files Only (Keep Notion Row)", "callback_data": f"batch:trash_drive:{batch['batch_id']}"}],
                    [{"text": "❌ Cancel", "callback_data": "batch:cancel"}],
                ]
                self.send_message(chat_id, f"Confirm deletion for {batch['batch_id']}:", {"inline_keyboard": rows}, message_thread_id=thread_id)
            elif action in {"trash_all", "trash_drive"}:
                if user_id not in self.config.admin_user_ids:
                    raise TelegramError("Only configured admins can delete a batch.")
                file_ids = list(dict.fromkeys(batch["raw_drive_file_ids"] + batch["edited_drive_file_ids"]))
                for file_id in file_ids:
                    self.pipeline.drive.trash_file(file_id)
                self.store.update_batch(batch["batch_id"], raw_drive_file_ids=[], raw_drive_links=[], edited_drive_file_ids=[], edited_drive_links=[], status="drive_deleted")
                if action == "trash_all" and batch.get("notion_page_id"):
                    self.pipeline.notion.archive_task(batch["notion_page_id"])
                    self.store.update_batch(batch["batch_id"], status="deleted")
                self.send_message(chat_id, f"✅ Batch {batch['batch_id']} deletion action finished.", message_thread_id=thread_id)
            else:
                raise TelegramError("Unknown batch action.")
        except (DriveError, NotionError, TelegramError, ValueError, IndexError) as exc:
            self.send_message(chat_id, f"⚠️ {exc}", message_thread_id=thread_id)
        return True

    def handle_callback(self, callback: dict[str, Any]) -> None:
        callback_id = callback.get("id", "")
        data = callback.get("data", "")
        parts = data.split(":")
        user_id = int(callback.get("from", {}).get("id", 0))
        message = callback.get("message", {})
        chat_id = int(message.get("chat", {}).get("id", 0))
        thread_id = message.get("message_thread_id")
        if len(parts) >= 3 and parts[0] in {"wf", "nf", "nt", "nm", "qcv"}:
            session = self.store.get_workflow_session(parts[2])
            if session:
                stored_status = session.get("status")
                if stored_status not in {"active", "completed", "cancelled"}:
                    phase = session.get("phase")
                    stored_status = (
                        "cancelled" if phase == "cancelled"
                        else "completed" if phase in {"deleted", "rejected"} or (phase == "done" and not session.get("notion_warning"))
                        else "active"
                    )
                if stored_status != "active":
                    self.answer_callback(callback_id, "✅ This task is already finalized.")
                    return
                owner_id = int(session.get("owner_user_id", session.get("source", {}).get("user_id", 0)))
                is_qc_admin = (
                    parts[0] in {"qcv", "nm"}
                    and (parts[0] == "qcv" or bool(session.get("qc_message_id")))
                    and user_id in self.config.admin_user_ids
                    and chat_id == self.config.admin_chat_id
                    and self.config.admin_thread_id is not None
                    and thread_id == self.config.admin_thread_id
                )
                if user_id != owner_id and not is_qc_admin:
                    self.answer_callback(callback_id, "🔒 Locked: Only the person who started this upload can interact with it.")
                    return
        self.answer_callback(callback_id)
        self._submit(self._dispatch_callback, callback)

    def answer_callback(self, callback_id: str, text: str | None = None) -> None:
        payload: dict[str, Any] = {"callback_query_id": callback_id}
        if text:
            payload.update({"text": text, "show_alert": False})
        try:
            self.api.call("answerCallbackQuery", payload)
        except TelegramError as exc:
            detail = str(exc).casefold()
            if "400" in detail and ("query is too old" in detail or "query id is invalid" in detail):
                return
            raise

    def _dispatch_callback(self, callback: dict[str, Any]) -> None:
        if self.handle_batch_callback(callback):
            return
        if callback.get("data", "").startswith("nt:"):
            self.pipeline.handle_callback(callback)
            return
        if self.pipeline.handle_callback(callback):
            return
        user_id = int(callback.get("from", {}).get("id", 0))
        message = callback.get("message", {})
        chat_id = int(message.get("chat", {}).get("id", 0))
        try:
            if user_id not in self.config.admin_user_ids or chat_id != self.config.admin_chat_id:
                self.send_message(chat_id, "Not authorized.", message_thread_id=message.get("message_thread_id"))
                return
            parts = callback.get("data", "").split(":", 2)
            if len(parts) != 3:
                raise WorkflowError("invalid QC action")
            action, content_id, revision_text = parts
            revision = int(revision_text)
            if action == "approve":
                item = self.service.transition(
                    content_id, Status.APPROVED, f"telegram:{user_id}",
                    admin=True, expected_revision=revision,
                )
                self.send_message(chat_id, f"Approved {item.content_id} revision {revision}. Handoff is not connected yet.")
            elif action == "revise":
                item = self.service.get(content_id)
                if item.status != Status.QC_PENDING or item.draft_revision != revision:
                    raise WorkflowError("this QC card is stale; ask the organizer to send a fresh card")
                prompt = self.api.call("sendMessage", {
                    "chat_id": chat_id,
                    "text": f"Reply to this message with the requested changes for {content_id} (revision {revision}).",
                    "reply_markup": {"force_reply": True, "selective": True},
                    "reply_to_message_id": int(message["message_id"]),
                    **({"message_thread_id": self.config.admin_thread_id} if self.config.admin_thread_id is not None else {}),
                })
                self.store.save_pending_revision(
                    int(prompt["message_id"]), chat_id, user_id, content_id, revision,
                    self.config.admin_thread_id,
                )
            else:
                raise WorkflowError("unknown QC action")
        except (WorkflowError, ValueError, TelegramError) as exc:
            self.send_message(chat_id, f"⚠️ {str(exc)[:900]}", message_thread_id=message.get("message_thread_id"))

    def send_message(
        self,
        chat_id: int,
        text: str,
        reply_markup: dict[str, Any] | None = None,
        *,
        message_thread_id: int | None | object = _AUTO_THREAD,
        reply_to_message_id: int | None = None,
    ) -> Any:
        payload: dict[str, Any] = {"chat_id": chat_id, "text": text}
        if message_thread_id is _AUTO_THREAD:
            message_thread_id = self.config.admin_thread_id if chat_id == self.config.admin_chat_id else None
        if message_thread_id is not None:
            payload["message_thread_id"] = int(message_thread_id)
        if reply_to_message_id is not None:
            payload["reply_to_message_id"] = reply_to_message_id
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        return self.api.call("sendMessage", payload)

    def is_intake_location(self, chat_id: int, thread_id: int | None) -> bool:
        if chat_id not in self.config.intake_chat_ids:
            return False
        if (
            chat_id == self.config.admin_chat_id
            and self.config.admin_thread_id is not None
            and thread_id == self.config.admin_thread_id
        ):
            return False
        return not self.config.intake_thread_ids or thread_id in self.config.intake_thread_ids

    def is_review_location(self, chat_id: int, thread_id: int | None) -> bool:
        return (
            chat_id == self.config.admin_chat_id
            and self.config.admin_thread_id is not None
            and thread_id == self.config.admin_thread_id
        )

    def is_final_dispatch_location(self, chat_id: int, thread_id: int | None) -> bool:
        allowed_chats = self.config.intake_chat_ids | frozenset({self.config.admin_chat_id})
        return (
            chat_id in allowed_chats
            and self.config.final_dispatch_thread_id is not None
            and thread_id == self.config.final_dispatch_thread_id
        )


def run_from_environment(database_path: str | None = None) -> None:
    config = TelegramConfig.from_env(database_path)
    TelegramBot(config).run()
