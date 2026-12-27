"""Typed workflow models and status transition rules."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from enum import StrEnum
from typing import Any


class Status(StrEnum):
    INBOX = "INBOX"
    PLANNING = "PLANNING"
    IDEATION = "IDEATION"
    DRAFTING = "DRAFTING"
    ORGANIZING = "ORGANIZING"
    QC_PENDING = "QC_PENDING"
    REVISION_REQUESTED = "REVISION_REQUESTED"
    APPROVED = "APPROVED"
    HANDOFF_PENDING = "HANDOFF_PENDING"
    SCHEDULED = "SCHEDULED"
    PUBLISHED = "PUBLISHED"
    FEEDBACK_PENDING = "FEEDBACK_PENDING"
    COMPLETE = "COMPLETE"
    BLOCKED = "BLOCKED"
    CANCELLED = "CANCELLED"


TRANSITIONS: dict[Status, set[Status]] = {
    Status.INBOX: {Status.PLANNING, Status.BLOCKED, Status.CANCELLED},
    Status.PLANNING: {Status.IDEATION, Status.BLOCKED, Status.CANCELLED},
    Status.IDEATION: {Status.DRAFTING, Status.BLOCKED, Status.CANCELLED},
    Status.DRAFTING: {Status.ORGANIZING, Status.BLOCKED, Status.CANCELLED},
    Status.ORGANIZING: {Status.QC_PENDING, Status.BLOCKED, Status.CANCELLED},
    Status.QC_PENDING: {Status.REVISION_REQUESTED, Status.APPROVED, Status.BLOCKED, Status.CANCELLED},
    Status.REVISION_REQUESTED: {Status.DRAFTING, Status.BLOCKED, Status.CANCELLED},
    Status.APPROVED: {Status.HANDOFF_PENDING, Status.CANCELLED},
    Status.HANDOFF_PENDING: {Status.SCHEDULED, Status.PUBLISHED, Status.BLOCKED, Status.CANCELLED},
    Status.SCHEDULED: {Status.PUBLISHED, Status.BLOCKED, Status.CANCELLED},
    Status.PUBLISHED: {Status.FEEDBACK_PENDING, Status.COMPLETE},
    Status.FEEDBACK_PENDING: {Status.COMPLETE},
    Status.BLOCKED: {Status.INBOX, Status.PLANNING, Status.IDEATION, Status.DRAFTING, Status.ORGANIZING, Status.QC_PENDING, Status.HANDOFF_PENDING},
    Status.COMPLETE: set(),
    Status.CANCELLED: set(),
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass(slots=True)
class ContentItem:
    content_id: str
    title: str
    source_type: str
    source_url: str | None = None
    source_metadata: dict[str, Any] | None = None
    owner: str | None = None
    target_audience: str | None = None
    goal: str | None = None
    channels: list[str] | None = None
    brief: str | None = None
    selected_angle: str | None = None
    draft_copy: str | None = None
    asset_links: list[str] | None = None
    status: Status = Status.INBOX
    revision_request: str | None = None
    revision_count: int = 0
    draft_revision: int = 1
    approver: str | None = None
    approved_at: str | None = None
    next_reminder_at: str | None = None
    muse_job_id: str | None = None
    published_urls: list[str] | None = None
    feedback: str | None = None
    created_at: str = ""
    updated_at: str = ""

    def to_dict(self) -> dict[str, Any]:
        result = asdict(self)
        result["status"] = self.status.value
        return result

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ContentItem":
        values = dict(data)
        values["status"] = Status(values["status"])
        return cls(**values)
