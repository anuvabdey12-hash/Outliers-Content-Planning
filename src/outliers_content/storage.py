"""SQLite persistence and append-only event history."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from .models import ContentItem


class SQLiteStore:
    def __init__(self, path: str | Path = "data/outliers.db") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db, db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS content (
                content_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                content_id TEXT NOT NULL,
                actor TEXT NOT NULL,
                event_type TEXT NOT NULL,
                revision INTEGER NOT NULL,
                payload TEXT NOT NULL,
                created_at TEXT NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS bot_state (
                state_key TEXT PRIMARY KEY,
                state_value TEXT NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS pending_revisions (
                prompt_message_id INTEGER PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                admin_id INTEGER NOT NULL,
                thread_id INTEGER,
                content_id TEXT NOT NULL,
                revision INTEGER NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS idempotency_keys (
                idempotency_key TEXT PRIMARY KEY,
                content_id TEXT NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS qc_notifications (
                content_id TEXT NOT NULL,
                revision INTEGER NOT NULL,
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                PRIMARY KEY(content_id, revision)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS workflow_sessions (
                session_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS workflow_prompts (
                prompt_message_id INTEGER PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                thread_id INTEGER,
                user_id INTEGER NOT NULL,
                session_id TEXT NOT NULL,
                input_field TEXT NOT NULL
            )""")
            pending_columns = {row["name"] for row in db.execute("PRAGMA table_info(pending_revisions)")}
            if "thread_id" not in pending_columns:
                db.execute("ALTER TABLE pending_revisions ADD COLUMN thread_id INTEGER")
            prompt_columns = {row["name"] for row in db.execute("PRAGMA table_info(workflow_prompts)")}
            if "thread_id" not in prompt_columns:
                db.execute("ALTER TABLE workflow_prompts ADD COLUMN thread_id INTEGER")
            db.execute("""CREATE TABLE IF NOT EXISTS approval_votes (
                session_id TEXT NOT NULL,
                admin_id INTEGER NOT NULL,
                admin_label TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY(session_id, admin_id)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS recent_destinations (
                user_id INTEGER NOT NULL,
                position INTEGER NOT NULL,
                destination TEXT NOT NULL,
                selected_at TEXT NOT NULL,
                PRIMARY KEY(user_id, position)
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS batches (
                batch_id TEXT PRIMARY KEY,
                owner_user_id INTEGER NOT NULL,
                source_chat_id INTEGER NOT NULL,
                source_thread_id INTEGER,
                source_message_id INTEGER NOT NULL,
                year_folder TEXT NOT NULL DEFAULT '',
                event_folder TEXT NOT NULL DEFAULT '',
                raw_drive_file_ids TEXT NOT NULL DEFAULT '[]',
                raw_drive_links TEXT NOT NULL DEFAULT '[]',
                edited_drive_file_ids TEXT NOT NULL DEFAULT '[]',
                edited_drive_links TEXT NOT NULL DEFAULT '[]',
                notion_page_id TEXT NOT NULL DEFAULT '',
                notion_page_url TEXT NOT NULL DEFAULT '',
                content_id TEXT NOT NULL DEFAULT '',
                task_name TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL
            )""")
            db.execute("CREATE UNIQUE INDEX IF NOT EXISTS batches_source ON batches(source_chat_id, source_message_id)")
            db.execute("INSERT OR IGNORE INTO bot_state(state_key,state_value) VALUES('batch_sequence','1000')")
            db.execute("""CREATE TABLE IF NOT EXISTS batch_prompts (
                prompt_message_id INTEGER PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                thread_id INTEGER,
                user_id INTEGER NOT NULL,
                batch_id TEXT NOT NULL,
                input_field TEXT NOT NULL
            )""")
            db.execute("""CREATE TABLE IF NOT EXISTS batch_action_state (
                batch_id TEXT NOT NULL,
                user_id INTEGER NOT NULL,
                action TEXT NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY(batch_id,user_id,action)
            )""")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path)
        db.row_factory = sqlite3.Row
        return db

    def save(self, item: ContentItem, idempotency_key: str | None = None) -> None:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT INTO content(content_id, payload) VALUES (?, ?) "
                "ON CONFLICT(content_id) DO UPDATE SET payload = excluded.payload",
                (item.content_id, json.dumps(item.to_dict(), ensure_ascii=False)),
            )
            if idempotency_key:
                db.execute(
                    "INSERT INTO idempotency_keys(idempotency_key, content_id) VALUES (?, ?) "
                    "ON CONFLICT(idempotency_key) DO NOTHING",
                    (idempotency_key, item.content_id),
                )

    def content_for_idempotency_key(self, idempotency_key: str) -> ContentItem | None:
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT content.payload FROM idempotency_keys "
                "JOIN content ON content.content_id = idempotency_keys.content_id "
                "WHERE idempotency_keys.idempotency_key = ?", (idempotency_key,)
            ).fetchone()
        return ContentItem.from_dict(json.loads(row["payload"])) if row else None

    def get(self, content_id: str) -> ContentItem | None:
        with closing(self._connect()) as db, db:
            row = db.execute("SELECT payload FROM content WHERE content_id = ?", (content_id,)).fetchone()
        return ContentItem.from_dict(json.loads(row["payload"])) if row else None

    def list_items(self, status: str | None = None) -> list[ContentItem]:
        with closing(self._connect()) as db, db:
            rows = db.execute("SELECT payload FROM content ORDER BY rowid DESC").fetchall()
        items = [ContentItem.from_dict(json.loads(row["payload"])) for row in rows]
        return [item for item in items if status is None or item.status.value == status]

    def append_event(
        self,
        content_id: str,
        actor: str,
        event_type: str,
        revision: int,
        payload: dict[str, Any],
        created_at: str,
    ) -> None:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT INTO events(content_id, actor, event_type, revision, payload, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (content_id, actor, event_type, revision, json.dumps(payload, ensure_ascii=False), created_at),
            )

    def events(self, content_id: str) -> list[dict[str, Any]]:
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT actor, event_type, revision, payload, created_at FROM events "
                "WHERE content_id = ? ORDER BY event_id", (content_id,)
            ).fetchall()
        return [
            {"actor": row["actor"], "event_type": row["event_type"], "revision": row["revision"],
             "payload": json.loads(row["payload"]), "created_at": row["created_at"]}
            for row in rows
        ]

    def get_state(self, key: str, default: str = "") -> str:
        with closing(self._connect()) as db:
            row = db.execute("SELECT state_value FROM bot_state WHERE state_key = ?", (key,)).fetchone()
        return row["state_value"] if row else default

    def set_state(self, key: str, value: str) -> None:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT INTO bot_state(state_key, state_value) VALUES (?, ?) "
                "ON CONFLICT(state_key) DO UPDATE SET state_value = excluded.state_value",
                (key, value),
            )

    def save_pending_revision(
        self, prompt_message_id: int, chat_id: int, admin_id: int, content_id: str,
        revision: int, thread_id: int | None = None,
    ) -> None:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT OR REPLACE INTO pending_revisions(prompt_message_id, chat_id, admin_id, thread_id, content_id, revision) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (prompt_message_id, chat_id, admin_id, thread_id, content_id, revision),
            )

    def find_pending_revision(
        self, chat_id: int, admin_id: int, thread_id: int | None,
        reply_to_message_id: int | None = None,
    ) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = None
            if reply_to_message_id:
                row = db.execute(
                    "SELECT * FROM pending_revisions WHERE prompt_message_id=? AND chat_id=? AND admin_id=?",
                    (reply_to_message_id, chat_id, admin_id),
                ).fetchone()
            if row is None:
                row = db.execute(
                    "SELECT * FROM pending_revisions WHERE chat_id=? AND admin_id=? AND thread_id IS ? "
                    "ORDER BY rowid DESC LIMIT 1",
                    (chat_id, admin_id, thread_id),
                ).fetchone()
        return dict(row) if row else None

    def delete_pending_revision(self, prompt_message_id: int) -> None:
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM pending_revisions WHERE prompt_message_id=?", (prompt_message_id,))

    def take_pending_revision(self, prompt_message_id: int, chat_id: int, admin_id: int) -> dict[str, Any] | None:
        with closing(self._connect()) as db, db:
            row = db.execute(
                "SELECT * FROM pending_revisions WHERE prompt_message_id = ? AND chat_id = ? AND admin_id = ?",
                (prompt_message_id, chat_id, admin_id),
            ).fetchone()
            if row is None:
                return None
            db.execute("DELETE FROM pending_revisions WHERE prompt_message_id = ?", (prompt_message_id,))
        return {"content_id": row["content_id"], "revision": row["revision"]}

    def qc_notification_sent(self, content_id: str, revision: int) -> bool:
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT 1 FROM qc_notifications WHERE content_id = ? AND revision = ?",
                (content_id, revision),
            ).fetchone()
        return row is not None

    def mark_qc_notification_sent(self, content_id: str, revision: int, chat_id: int, message_id: int) -> None:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT OR IGNORE INTO qc_notifications(content_id, revision, chat_id, message_id) "
                "VALUES (?, ?, ?, ?)",
                (content_id, revision, chat_id, message_id),
            )

    def save_workflow_session(self, session_id: str, payload: dict[str, Any], updated_at: str) -> None:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT INTO workflow_sessions(session_id,payload,updated_at) VALUES(?,?,?) "
                "ON CONFLICT(session_id) DO UPDATE SET payload=excluded.payload,updated_at=excluded.updated_at",
                (session_id, json.dumps(payload, ensure_ascii=False), updated_at),
            )

    def get_workflow_session(self, session_id: str) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = db.execute("SELECT payload FROM workflow_sessions WHERE session_id=?", (session_id,)).fetchone()
        return json.loads(row["payload"]) if row else None

    def list_workflow_sessions(self, phase: str | None = None) -> list[tuple[str, dict[str, Any]]]:
        with closing(self._connect()) as db:
            rows = db.execute("SELECT session_id,payload FROM workflow_sessions").fetchall()
        result = [(row["session_id"], json.loads(row["payload"])) for row in rows]
        return [(key, value) for key, value in result if phase is None or value.get("phase") == phase]

    def delete_workflow_session(self, session_id: str) -> None:
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM workflow_sessions WHERE session_id=?", (session_id,))
            db.execute("DELETE FROM workflow_prompts WHERE session_id=?", (session_id,))
            db.execute("DELETE FROM approval_votes WHERE session_id=?", (session_id,))

    def save_workflow_prompt(
        self, prompt_message_id: int, chat_id: int, user_id: int, session_id: str,
        input_field: str, thread_id: int | None = None,
    ) -> None:
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM workflow_prompts WHERE session_id=?", (session_id,))
            db.execute(
                "INSERT OR REPLACE INTO workflow_prompts(prompt_message_id,chat_id,thread_id,user_id,session_id,input_field) "
                "VALUES(?,?,?,?,?,?)",
                (prompt_message_id, chat_id, thread_id, user_id, session_id, input_field),
            )

    def find_workflow_prompt(
        self, chat_id: int, user_id: int, thread_id: int | None,
        reply_to_message_id: int | None = None,
    ) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = None
            if reply_to_message_id:
                row = db.execute(
                    "SELECT * FROM workflow_prompts WHERE prompt_message_id=? AND chat_id=? AND user_id=?",
                    (reply_to_message_id, chat_id, user_id),
                ).fetchone()
            if row is None:
                row = db.execute(
                    "SELECT * FROM workflow_prompts WHERE chat_id=? AND user_id=? AND thread_id IS ? "
                    "ORDER BY rowid DESC LIMIT 1",
                    (chat_id, user_id, thread_id),
                ).fetchone()
        return dict(row) if row else None

    def replace_workflow_prompt(
        self, session_id: str, prompt_message_id: int, chat_id: int, thread_id: int | None,
        user_id: int, input_field: str,
    ) -> None:
        self.save_workflow_prompt(prompt_message_id, chat_id, user_id, session_id, input_field, thread_id)

    def delete_workflow_prompts(self, session_id: str) -> None:
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM workflow_prompts WHERE session_id=?", (session_id,))

    def take_workflow_prompt(self, prompt_message_id: int, chat_id: int, user_id: int) -> dict[str, str] | None:
        with closing(self._connect()) as db, db:
            row = db.execute(
                "SELECT session_id,input_field FROM workflow_prompts "
                "WHERE prompt_message_id=? AND chat_id=? AND user_id=?",
                (prompt_message_id, chat_id, user_id),
            ).fetchone()
            if row is None:
                return None
            db.execute("DELETE FROM workflow_prompts WHERE prompt_message_id=?", (prompt_message_id,))
        return {"session_id": row["session_id"], "input_field": row["input_field"]}

    def add_approval_vote(self, session_id: str, admin_id: int, admin_label: str, created_at: str) -> bool:
        with closing(self._connect()) as db, db:
            cursor = db.execute(
                "INSERT OR IGNORE INTO approval_votes(session_id,admin_id,admin_label,created_at) VALUES(?,?,?,?)",
                (session_id, admin_id, admin_label, created_at),
            )
            return cursor.rowcount == 1

    def approval_votes(self, session_id: str) -> list[dict[str, Any]]:
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT admin_id,admin_label,created_at FROM approval_votes WHERE session_id=? ORDER BY created_at",
                (session_id,),
            ).fetchall()
        return [dict(row) for row in rows]

    def approval_vote_count(self, session_id: str) -> int:
        with closing(self._connect()) as db:
            row = db.execute("SELECT COUNT(*) AS count FROM approval_votes WHERE session_id=?", (session_id,)).fetchone()
        return int(row["count"])

    def add_recent_destination(self, user_id: int, destination: dict[str, Any], selected_at: str, limit: int = 3) -> None:
        encoded = json.dumps(destination, ensure_ascii=False, sort_keys=True)
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM recent_destinations WHERE user_id=? AND destination=?", (user_id, encoded))
            rows = db.execute(
                "SELECT destination,selected_at FROM recent_destinations WHERE user_id=? ORDER BY position",
                (user_id,),
            ).fetchall()
            refreshed = [(encoded, selected_at)] + [
                (row["destination"], row["selected_at"]) for row in rows if row["destination"] != encoded
            ]
            db.execute("DELETE FROM recent_destinations WHERE user_id=?", (user_id,))
            db.executemany(
                "INSERT INTO recent_destinations(user_id,position,destination,selected_at) VALUES(?,?,?,?)",
                [(user_id, index, value, timestamp) for index, (value, timestamp) in enumerate(refreshed[:limit])],
            )

    def recent_destinations(self, user_id: int, limit: int = 3) -> list[dict[str, Any]]:
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT destination FROM recent_destinations WHERE user_id=? ORDER BY position LIMIT ?",
                (user_id, limit),
            ).fetchall()
        return [json.loads(row["destination"]) for row in rows]

    @staticmethod
    def _batch_dict(row: sqlite3.Row) -> dict[str, Any]:
        result = dict(row)
        for key in ("raw_drive_file_ids", "raw_drive_links", "edited_drive_file_ids", "edited_drive_links"):
            result[key] = json.loads(result.get(key) or "[]")
        return result

    def create_batch(
        self, owner_user_id: int, source_chat_id: int, source_thread_id: int | None,
        source_message_id: int, created_at: str,
    ) -> dict[str, Any]:
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                "SELECT * FROM batches WHERE source_chat_id=? AND source_message_id=?",
                (source_chat_id, source_message_id),
            ).fetchone()
            if existing:
                return self._batch_dict(existing)
            row = db.execute("SELECT state_value FROM bot_state WHERE state_key='batch_sequence'").fetchone()
            number = max(1000, int(row["state_value"]) if row else 1000) + 1
            batch_id = f"OUT-{number:04d}"
            db.execute(
                "INSERT INTO bot_state(state_key,state_value) VALUES('batch_sequence',?) "
                "ON CONFLICT(state_key) DO UPDATE SET state_value=excluded.state_value", (str(number),),
            )
            db.execute(
                "INSERT INTO batches(batch_id,owner_user_id,source_chat_id,source_thread_id,source_message_id,created_at) "
                "VALUES(?,?,?,?,?,?)",
                (batch_id, owner_user_id, source_chat_id, source_thread_id, source_message_id, created_at),
            )
            created = db.execute("SELECT * FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
        return self._batch_dict(created)

    def update_batch(self, batch_id: str, **values: Any) -> None:
        allowed = {
            "year_folder", "event_folder", "raw_drive_file_ids", "raw_drive_links",
            "edited_drive_file_ids", "edited_drive_links", "notion_page_id", "notion_page_url",
            "content_id", "task_name", "status",
        }
        updates = {key: value for key, value in values.items() if key in allowed}
        if not updates:
            return
        encoded = {
            key: json.dumps(value, ensure_ascii=False) if key.endswith(("_ids", "_links")) else value
            for key, value in updates.items()
        }
        assignments = ",".join(f"{key}=?" for key in encoded)
        with closing(self._connect()) as db, db:
            db.execute(f"UPDATE batches SET {assignments} WHERE batch_id=?", (*encoded.values(), batch_id.upper()))

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = db.execute("SELECT * FROM batches WHERE batch_id=?", (batch_id.upper(),)).fetchone()
        return self._batch_dict(row) if row else None

    def get_batch_for_content(self, content_id: str) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = db.execute("SELECT * FROM batches WHERE content_id=? ORDER BY created_at DESC LIMIT 1", (content_id,)).fetchone()
        return self._batch_dict(row) if row else None

    def get_batch_for_notion_page(self, page_id: str) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT * FROM batches WHERE notion_page_id=? ORDER BY created_at DESC LIMIT 1", (page_id,),
            ).fetchone()
        return self._batch_dict(row) if row else None

    def list_batches(self, limit: int = 10, offset: int = 0) -> list[dict[str, Any]]:
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT * FROM batches ORDER BY created_at DESC,batch_id DESC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
        return [self._batch_dict(row) for row in rows]

    def save_batch_prompt(self, prompt_id: int, chat_id: int, thread_id: int | None,
                          user_id: int, batch_id: str, input_field: str) -> None:
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM batch_prompts WHERE chat_id=? AND thread_id IS ? AND user_id=?", (chat_id, thread_id, user_id))
            db.execute(
                "INSERT OR REPLACE INTO batch_prompts(prompt_message_id,chat_id,thread_id,user_id,batch_id,input_field) VALUES(?,?,?,?,?,?)",
                (prompt_id, chat_id, thread_id, user_id, batch_id.upper(), input_field),
            )

    def find_batch_prompt(self, chat_id: int, thread_id: int | None, user_id: int,
                          reply_to_message_id: int | None = None) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = None
            if reply_to_message_id:
                row = db.execute(
                    "SELECT * FROM batch_prompts WHERE prompt_message_id=? AND chat_id=? AND user_id=?",
                    (reply_to_message_id, chat_id, user_id),
                ).fetchone()
            if row is None:
                row = db.execute(
                    "SELECT * FROM batch_prompts WHERE chat_id=? AND thread_id IS ? AND user_id=? ORDER BY rowid DESC LIMIT 1",
                    (chat_id, thread_id, user_id),
                ).fetchone()
        return dict(row) if row else None

    def delete_batch_prompt(self, prompt_id: int) -> None:
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM batch_prompts WHERE prompt_message_id=?", (prompt_id,))

    def set_batch_action_state(self, batch_id: str, user_id: int, action: str, payload: dict[str, Any]) -> None:
        with closing(self._connect()) as db, db:
            db.execute(
                "INSERT INTO batch_action_state(batch_id,user_id,action,payload) VALUES(?,?,?,?) "
                "ON CONFLICT(batch_id,user_id,action) DO UPDATE SET payload=excluded.payload",
                (batch_id.upper(), user_id, action, json.dumps(payload, ensure_ascii=False)),
            )

    def get_batch_action_state(self, batch_id: str, user_id: int, action: str) -> dict[str, Any] | None:
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT payload FROM batch_action_state WHERE batch_id=? AND user_id=? AND action=?",
                (batch_id.upper(), user_id, action),
            ).fetchone()
        return json.loads(row["payload"]) if row else None

    def clear_batch_action_state(self, batch_id: str, user_id: int, action: str) -> None:
        with closing(self._connect()) as db, db:
            db.execute("DELETE FROM batch_action_state WHERE batch_id=? AND user_id=? AND action=?", (batch_id.upper(), user_id, action))
