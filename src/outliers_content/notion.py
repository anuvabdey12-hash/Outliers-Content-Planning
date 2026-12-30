"""Schema-aware Notion data-source client using the public REST API."""

from __future__ import annotations

import os
import re
from urllib.parse import urlencode
from datetime import datetime
from typing import Any

import httpx

from .http_client import API_TIMEOUT, request_with_retry

NOTION_VERSION = "2026-12-01"


class NotionError(RuntimeError):
    """Notion authentication, schema, or API failure."""


def rich_text(value: str | None) -> list[dict[str, Any]]:
    return [] if not value else [{"type": "text", "text": {"content": value[:2000]}}]


class NotionClient:
    def __init__(self, token: str | None = None, database_id: str | None = None) -> None:
        self.token = (token if token is not None else os.getenv("NOTION_TOKEN", "")).strip()
        self.database_id = (database_id if database_id is not None else os.getenv("NOTION_DATABASE_ID", "")).strip()
        if not self.token or not self.database_id:
            raise NotionError("NOTION_TOKEN and NOTION_DATABASE_ID must be set")
        self._data_source_id: str | None = None
        self._schema: dict[str, Any] | None = None

    def request(self, method: str, path: str, body: dict[str, Any] | None = None) -> dict[str, Any]:
        try:
            response = request_with_retry(
                method, "https://api.notion.com/v1/" + path.lstrip("/"),
                json=body, timeout=API_TIMEOUT,
                headers={
                    "Authorization": f"Bearer {self.token}", "Notion-Version": NOTION_VERSION,
                    "Content-Type": "application/json", "Accept": "application/json",
                },
            )
        except httpx.HTTPError as exc:
            raise NotionError(f"Notion request failed for {path}: {exc}") from exc
        try:
            payload = response.json()
        except ValueError as exc:
            raise NotionError(f"Notion returned invalid JSON for {path}") from exc
        if response.status_code >= 400:
            detail = payload.get("message", payload) if isinstance(payload, dict) else payload
            raise NotionError(f"Notion {method} {path} failed ({response.status_code}): {detail}")
        return payload

    @property
    def data_source_id(self) -> str:
        if self._data_source_id:
            return self._data_source_id
        try:
            database = self.request("GET", f"databases/{self.database_id}")
        except NotionError as original_error:
            child_id = self._first_child_database_id()
            if not child_id:
                raise NotionError(
                    f"Could not read database '{self.database_id}' and found no child database on that page: {original_error}"
                ) from original_error
            self.database_id = child_id
            database = self.request("GET", f"databases/{self.database_id}")
        sources = database.get("data_sources", [])
        if not sources:
            child_id = self._first_child_database_id()
            if child_id and child_id != self.database_id:
                self.database_id = child_id
                database = self.request("GET", f"databases/{self.database_id}")
                sources = database.get("data_sources", [])
        if len(sources) != 1:
            raise NotionError(f"Database must expose exactly one data source; found {len(sources)}")
        self._data_source_id = sources[0]["id"]
        return self._data_source_id

    def _first_child_database_id(self) -> str | None:
        cursor: str | None = None
        while True:
            query = {"page_size": 100}
            if cursor:
                query["start_cursor"] = cursor
            path = f"blocks/{self.database_id}/children?{urlencode(query)}"
            response = self.request("GET", path)
            for block in response.get("results", []):
                if block.get("type") == "child_database":
                    return block.get("id") or block.get("child_database", {}).get("id")
            if not response.get("has_more"):
                return None
            cursor = response.get("next_cursor")

    @property
    def schema(self) -> dict[str, Any]:
        if self._schema is None:
            source = self.request("GET", f"data_sources/{self.data_source_id}")
            self._schema = source.get("properties", {})
        return self._schema

    def get_page(self, page_id: str) -> dict[str, Any]:
        return self.request("GET", f"pages/{page_id}")

    @staticmethod
    def normalize_date(value: str) -> str:
        raw = str(value).strip()
        formats = (
            "%Y-%m-%d", "%Y/%m/%d", "%d-%m-%Y", "%d/%m/%Y",
            "%b %d %Y", "%B %d %Y", "%b %d, %Y", "%B %d, %Y",
        )
        for date_format in formats:
            try:
                return datetime.strptime(raw, date_format).date().isoformat()
            except ValueError:
                continue
        raise NotionError("Use a date like YYYY-MM-DD, DD/MM/YYYY, or Jan 07 2026.")

    @property
    def database_url(self) -> str:
        try:
            _ = self.data_source_id
            database = self.request("GET", f"databases/{self.database_id}")
            if database.get("url"):
                return database["url"]
        except NotionError:
            pass
        return f"https://www.notion.so/{self.database_id.replace('-', '')}"

    @staticmethod
    def property_is_empty(definition: dict[str, Any] | None) -> bool:
        if not definition:
            return True
        kind = definition.get("type")
        value = definition.get(kind)
        if kind in {"title", "rich_text", "people", "relation", "files", "multi_select"}:
            return not value
        if kind in {"select", "status", "date", "url", "number", "email", "phone_number"}:
            return value is None or value == ""
        if kind == "checkbox":
            return value is None
        if kind == "formula":
            return NotionClient.property_is_empty(value)
        return value is None or value == "" or value == []

    def missing_properties(self, page_id: str, property_names: list[str]) -> tuple[dict[str, Any], list[str]]:
        page = self.get_page(page_id)
        properties = page.get("properties", {})
        missing = [
            name for name in property_names
            if name in self.schema and self.property_is_empty(properties.get(name))
        ]
        return page, missing

    def validate_property(self, name: str, expected_type: str, option: str | None = None) -> None:
        definition = self.schema.get(name)
        if definition is None:
            raise NotionError(f"Notion database is missing required property '{name}'")
        actual = definition.get("type")
        if actual != expected_type:
            raise NotionError(f"Notion property '{name}' must be {expected_type}; it is {actual}")
        if option is not None:
            options = definition.get(expected_type, {}).get("options", [])
            if option not in {item.get("name") for item in options}:
                raise NotionError(f"Notion property '{name}' is missing the '{option}' option")

    def resolve_status_option(self, intent: str) -> str | None:
        """Map an internal status intent to an option present in the database."""
        definition = self.schema.get("Status")
        if not definition:
            return None
        kind = definition.get("type")
        if kind not in {"status", "select"}:
            return None
        options = definition.get(kind, {}).get("options", [])
        names = [option.get("name", "") for option in options if option.get("name")]
        if not names:
            return None
        normalized_intent = str(intent).strip().casefold().replace("-", " ").replace("_", " ")
        if normalized_intent in {"in progress", "inprogress", "doing", "ongoing", "working", "not started", "to do"}:
            aliases = ("in progress", "doing", "ongoing", "working", "not started", "to do")
        elif normalized_intent in {"done", "completed", "complete", "approved", "ready"}:
            aliases = ("done", "completed", "complete", "approved", "ready")
        else:
            aliases = (normalized_intent,)
        normalized_names = [(name, name.casefold().replace("-", " ").replace("_", " ")) for name in names]
        for alias in aliases:
            for original, normalized in normalized_names:
                if normalized == alias:
                    return original
        for alias in aliases:
            for original, normalized in normalized_names:
                if alias in normalized or normalized in alias:
                    return original
        return None

    def resolve_select_option(self, property_name: str, value: str) -> str | None:
        definition = self.schema.get(property_name, {})
        kind = definition.get("type")
        if kind not in {"select", "status"}:
            return None
        options = definition.get(kind, {}).get("options", [])
        target = str(value).strip().casefold()
        for option in options:
            name = option.get("name", "")
            if name.casefold() == target:
                return name
        return None

    def build_properties(self, values: dict[str, Any]) -> dict[str, Any]:
        types = {
            "Task": "title", "Initiative": "rich_text", "Overseen By": "rich_text", "Notes": "rich_text",
            "Owner": "rich_text", "Priority": "select", "Raw data received": "checkbox",
            "URL": "url", "Content Type": "select", "Platforms": "multi_select", "Post Date": "date", "Posted": "checkbox",
            "Place": "rich_text", "Caption_IG": "rich_text", "Caption_LI": "rich_text", "Caption_TW": "rich_text",
        }
        result: dict[str, Any] = {}
        for name, value in values.items():
            if value is None:
                continue
            definition = self.schema.get(name)
            expected = types.get(name) or (definition.get("type") if definition else None)
            if definition is None:
                if name == "Task":
                    raise NotionError("Notion database is missing required property 'Task'")
                continue
            if name == "Status":
                expected = definition.get("type") if definition else None
                resolved = self.resolve_status_option(str(value))
                if expected not in {"status", "select"} or resolved is None:
                    continue
                value = resolved
            flexible_types = {
                "Owner": {"rich_text", "select"},
                "Content Type": {"select", "rich_text"},
                "Place": {"rich_text", "select", "status"},
            }
            if name in flexible_types and definition and definition.get("type") in flexible_types[name]:
                expected = definition["type"]
            if not expected:
                raise NotionError(f"Notion database is missing property '{name}'")
            if expected in {"select", "status"}:
                resolved = (
                    self.resolve_status_option(str(value)) if name == "Status"
                    else self.resolve_select_option(name, str(value))
                )
                if resolved is None:
                    continue
                value = resolved
            option = value if expected in {"select", "status"} else None
            self.validate_property(name, expected, option)
            if expected == "title":
                formatted = {"title": rich_text(str(value))}
            elif expected == "rich_text":
                formatted = {"rich_text": rich_text(str(value))}
            elif expected in {"select", "status"}:
                formatted = {expected: {"name": value}}
            elif expected == "multi_select":
                options = {item.get("name") for item in self.schema[name][expected].get("options", [])}
                missing = set(value) - options
                if missing:
                    raise NotionError(f"Notion property '{name}' is missing options: {', '.join(sorted(missing))}")
                formatted = {expected: [{"name": entry} for entry in value]}
            elif expected == "checkbox":
                formatted = {expected: bool(value)}
            elif expected == "url":
                formatted = {expected: value}
            elif expected == "date":
                try:
                    normalized_date = self.normalize_date(value)
                except NotionError as exc:
                    raise NotionError(f"Notion property '{name}': {exc}") from exc
                formatted = {expected: {"start": normalized_date}}
            else:
                raise NotionError(f"Unsupported Notion property type: {expected}")
            result[name] = formatted
        return result

    def find_task(self, task_name: str) -> dict[str, Any] | None:
        cursor: str | None = None
        while True:
            body: dict[str, Any] = {"filter": {"property": "Task", "title": {"equals": task_name}}, "page_size": 100}
            if cursor:
                body["start_cursor"] = cursor
            response = self.request("POST", f"data_sources/{self.data_source_id}/query", body)
            for page in response.get("results", []):
                title = page.get("properties", {}).get("Task", {}).get("title", [])
                if "".join(part.get("plain_text", "") for part in title) == task_name:
                    return page
            if not response.get("has_more"):
                return None
            cursor = response.get("next_cursor")

    @staticmethod
    def page_text(page: dict[str, Any], name: str) -> str:
        prop = page.get("properties", {}).get(name, {})
        kind = prop.get("type")
        value = prop.get(kind, []) if kind else []
        if kind in {"title", "rich_text"}:
            return "".join(part.get("plain_text", part.get("text", {}).get("content", "")) for part in value)
        if kind in {"select", "status"}:
            return (value or {}).get("name", "")
        if kind == "date":
            return (value or {}).get("start", "")
        if kind == "checkbox":
            return "true" if value else "false"
        if kind == "multi_select":
            return ", ".join(item.get("name", "") for item in value)
        return str(value or "")

    def _query_pages(self, filter_body: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        pages: list[dict[str, Any]] = []
        cursor: str | None = None
        while True:
            body: dict[str, Any] = {"page_size": 100}
            if filter_body:
                body["filter"] = filter_body
            if cursor:
                body["start_cursor"] = cursor
            response = self.request("POST", f"data_sources/{self.data_source_id}/query", body)
            pages.extend(response.get("results", []))
            if not response.get("has_more"):
                return pages
            cursor = response.get("next_cursor")

    def get_task(self, batch_id: str) -> dict[str, Any] | None:
        return self.get_task_by_marker(batch_id)

    def get_task_by_marker(self, identifier: str) -> dict[str, Any] | None:
        marker = f"[{identifier.upper()}]"
        if "Notes" in self.schema and self.schema["Notes"].get("type") == "rich_text":
            pages = self._query_pages({"property": "Notes", "rich_text": {"contains": marker}})
            for page in pages:
                if marker.casefold() in self.page_text(page, "Notes").casefold():
                    return page
        for page in self._query_pages():
            values = page.get("properties", {})
            task = self.page_text(page, "Task")
            notes = self.page_text(page, "Notes")
            if marker.casefold() in f"{task} {notes}".casefold():
                return page
        return None

    def search_matching_tasks(
        self, event_name: str, query_text: str | None = None, limit: int = 10,
    ) -> list[dict[str, Any]]:
        """Return non-trashed matching tasks plus recent open tracker tasks."""
        event_terms = {word.casefold() for word in re.findall(r"[\w-]{3,}", event_name)}
        query_terms = {word.casefold() for word in re.findall(r"[\w-]{3,}", query_text or "")}
        scored: list[tuple[int, str, dict[str, Any]]] = []
        for page in self._query_pages():
            if page.get("in_trash") or page.get("archived"):
                continue
            task = self.page_text(page, "Task")
            searchable = " ".join(
                self.page_text(page, name) for name in
                ("Task", "Initiative", "Notes", "Place", "Content Type")
            ).casefold()
            event_hits = sum(1 for term in event_terms if term in searchable)
            query_hits = sum(1 for term in query_terms if term in searchable)
            status = self.page_text(page, "Status").casefold()
            open_task = status not in {"done", "completed", "complete", "approved", "rejected", "cancelled", "canceled", "archived"}
            if not event_hits and not query_hits and not open_task:
                continue
            score = event_hits * 5 + query_hits * 2 + (1 if open_task else 0)
            scored.append((score, page.get("last_edited_time", ""), page))
        scored.sort(key=lambda entry: (entry[0], entry[1]), reverse=True)
        return [page for _, _, page in scored[:max(1, limit)]]

    def update_task(self, page_id: str, values: dict[str, Any]) -> dict[str, Any]:
        properties = self.build_properties(values)
        if not properties:
            return self.get_page(page_id)
        return self.request("PATCH", f"pages/{page_id}", {"properties": properties})

    def link_upload_to_task(
        self, page_id: str, batch_id: str | None, drive_url: str,
        status_intent: str = "in_progress", raw_received: bool = True,
        content_id: str | None = None,
    ) -> dict[str, Any]:
        page = self.get_page(page_id)
        values: dict[str, Any] = {"URL": drive_url, "Raw data received": raw_received, "Status": status_intent}
        marker_value = batch_id or content_id
        marker = f"[{marker_value.upper()}]" if marker_value else ""
        if marker and self.schema.get("Notes", {}).get("type") == "rich_text":
            notes = self.page_text(page, "Notes").strip()
            if marker.casefold() not in notes.casefold():
                notes = f"{notes}\n{marker}".strip()
            values["Notes"] = notes
        return self.update_task(page_id, values)

    def list_unposted_tasks(self) -> list[dict[str, Any]]:
        definition = self.schema.get("Posted", {})
        if definition.get("type") != "checkbox":
            raise NotionError("Notion database is missing the Posted checkbox property")
        pages = self._query_pages({"property": "Posted", "checkbox": {"equals": False}})
        return [page for page in pages if not bool(page.get("properties", {}).get("Posted", {}).get("checkbox", False))]

    def archive_task(self, page_id: str) -> dict[str, Any]:
        """Move a Notion task to trash, with compatibility for older API versions."""
        try:
            return self.request("PATCH", f"pages/{page_id}", {"in_trash": True})
        except NotionError as exc:
            detail = str(exc).casefold()
            if "(400)" not in detail or "in_trash" not in detail or "validation" not in detail:
                raise
            return self.request("PATCH", f"pages/{page_id}", {"archived": True})

    def archive_page(self, page_id: str) -> dict[str, Any]:
        """Backward-compatible alias for callers using the older helper name."""
        return self.archive_task(page_id)

    def upsert_task(self, task_name: str, values: dict[str, Any], page_id: str | None = None) -> dict[str, Any]:
        properties = self.build_properties({"Task": task_name, **values})
        existing = self.request("GET", f"pages/{page_id}") if page_id else self.find_task(task_name)
        if existing:
            return self.request("PATCH", f"pages/{existing['id']}", {"properties": properties})
        return self.request("POST", "pages", {
            "parent": {"data_source_id": self.data_source_id}, "properties": properties,
        })
