"""Application-level workflow rules."""

from __future__ import annotations

import re
import secrets
from typing import Any

from .models import TRANSITIONS, ContentItem, Status, utc_now
from .storage import SQLiteStore


class WorkflowError(ValueError):
    """Raised when a requested workflow operation is invalid."""


class ContentService:
    def __init__(self, store: SQLiteStore) -> None:
        self.store = store

    def create(
        self, title: str, source_type: str, actor: str,
        *, idempotency_key: str | None = None, **fields: Any
    ) -> ContentItem:
        if not title.strip() or not source_type.strip() or not actor.strip():
            raise WorkflowError("title, source_type, and actor are required")
        if idempotency_key:
            existing = self.store.content_for_idempotency_key(idempotency_key)
            if existing:
                return existing
        now = utc_now()
        slug = re.sub(r"[^a-z0-9]+", "-", title.lower()).strip("-")[:24] or "content"
        item = ContentItem(
            content_id=f"CNT-{slug}-{secrets.token_hex(3)}",
            title=title.strip(), source_type=source_type.strip(),
            created_at=now, updated_at=now, **fields,
        )
        self.store.save(item, idempotency_key=idempotency_key)
        self._event(item, actor, "created", {"source_type": source_type})
        return item

    def get(self, content_id: str) -> ContentItem:
        item = self.store.get(content_id)
        if item is None:
            raise WorkflowError(f"content item not found: {content_id}")
        return item

    def transition(
        self,
        content_id: str,
        target: Status,
        actor: str,
        *,
        note: str | None = None,
        admin: bool = False,
        expected_revision: int | None = None,
    ) -> ContentItem:
        item = self.get(content_id)
        previous_status = item.status
        if expected_revision is not None and expected_revision != item.draft_revision:
            raise WorkflowError("stale decision: the draft revision has changed")
        if target not in TRANSITIONS[item.status]:
            raise WorkflowError(f"transition not allowed: {item.status.value} -> {target.value}")
        if target in {Status.APPROVED, Status.REVISION_REQUESTED} and not admin:
            raise WorkflowError("only an authorized admin can decide a QC item")
        if target == Status.REVISION_REQUESTED and not (note and note.strip()):
            raise WorkflowError("a revision request needs actionable feedback")
        if target == Status.APPROVED:
            item.approver = actor
            item.approved_at = utc_now()
            item.revision_request = None
            item.next_reminder_at = None
        elif target == Status.REVISION_REQUESTED:
            item.revision_request = note.strip() if note else None
            item.revision_count += 1
            item.next_reminder_at = None
        elif target == Status.DRAFTING and item.status == Status.REVISION_REQUESTED:
            item.draft_revision += 1
            item.next_reminder_at = None
        item.status = target
        item.updated_at = utc_now()
        self.store.save(item)
        self._event(item, actor, "status_changed", {"from": previous_status.value, "to": target.value, "note": note})
        return item

    def update_draft(self, content_id: str, draft_copy: str, actor: str) -> ContentItem:
        item = self.get(content_id)
        if item.status not in {Status.DRAFTING, Status.REVISION_REQUESTED}:
            raise WorkflowError("draft can only be edited while drafting or revising")
        if not draft_copy.strip():
            raise WorkflowError("draft_copy cannot be empty")
        item.draft_copy = draft_copy.strip()
        item.draft_revision += 1
        item.updated_at = utc_now()
        if item.status == Status.REVISION_REQUESTED:
            item.status = Status.DRAFTING
            item.revision_request = None
            item.next_reminder_at = None
        self.store.save(item)
        self._event(item, actor, "draft_updated", {"draft_revision": item.draft_revision})
        return item

    def set_reminder(self, content_id: str, next_reminder_at: str | None, actor: str = "scheduler") -> ContentItem:
        item = self.get(content_id)
        if item.status != Status.REVISION_REQUESTED and next_reminder_at is not None:
            raise WorkflowError("reminders are only valid while revision is outstanding")
        item.next_reminder_at = next_reminder_at
        item.updated_at = utc_now()
        self.store.save(item)
        self._event(item, actor, "reminder_updated", {"next_reminder_at": next_reminder_at})
        return item

    def _event(self, item: ContentItem, actor: str, event_type: str, payload: dict[str, Any]) -> None:
        self.store.append_event(item.content_id, actor, event_type, item.draft_revision, payload, utc_now())

