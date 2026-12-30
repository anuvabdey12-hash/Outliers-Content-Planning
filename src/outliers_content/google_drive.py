"""Google Drive v3 OAuth, folder, and media operations."""

from __future__ import annotations

import mimetypes
import os
import re
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import httpx
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.http import MediaFileUpload

from .http_client import API_TIMEOUT, FILE_TIMEOUT, HTTP_CLIENT, request_with_retry

DRIVE_SCOPE = "https://www.googleapis.com/auth/drive"
FOLDER_MIME = "application/vnd.google-apps.folder"


class DriveError(RuntimeError):
    """Google Drive authentication or API failure."""


@dataclass(frozen=True, slots=True)
class DriveFolder:
    id: str
    name: str
    web_view_link: str


@dataclass(frozen=True, slots=True)
class DriveUpload:
    id: str
    name: str
    web_view_link: str
    mime_type: str


def oauth_paths() -> tuple[Path, Path]:
    credentials_path, token_path = (
        Path(os.getenv("GOOGLE_OAUTH_CREDENTIALS_PATH", "data/credentials.json")).expanduser(),
        Path(os.getenv("GOOGLE_OAUTH_TOKEN_PATH", "data/token.json")).expanduser(),
    )
    for path, env_name in (
        (credentials_path, "GOOGLE_OAUTH_CREDENTIALS_JSON"),
        (token_path, "GOOGLE_OAUTH_TOKEN_JSON"),
    ):
        json_text = os.getenv(env_name)
        if json_text and not path.exists():
            try:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json_text, encoding="utf-8")
                try:
                    path.chmod(0o600)
                except OSError:
                    pass
            except OSError as exc:
                raise DriveError(f"Could not write Google OAuth data from {env_name} to {path}: {exc}") from exc
    return credentials_path, token_path


def save_credentials(credentials: Credentials, token_path: Path) -> None:
    token_path.parent.mkdir(parents=True, exist_ok=True)
    token_path.write_text(credentials.to_json(), encoding="utf-8")
    try:
        token_path.chmod(0o600)
    except OSError:
        pass


def authorize_drive(open_browser: bool = True) -> Credentials:
    credentials_path, token_path = oauth_paths()
    if not credentials_path.is_file():
        raise DriveError(f"Google OAuth client file not found: {credentials_path}")
    credentials: Credentials | None = None
    if token_path.is_file():
        try:
            credentials = Credentials.from_authorized_user_file(str(token_path), [DRIVE_SCOPE])
        except (ValueError, OSError):
            credentials = None
    if credentials and credentials.valid and credentials.has_scopes([DRIVE_SCOPE]):
        return credentials
    if credentials and credentials.expired and credentials.refresh_token and credentials.has_scopes([DRIVE_SCOPE]):
        try:
            credentials.refresh(Request())
            save_credentials(credentials, token_path)
            return credentials
        except Exception:
            credentials = None
    if not open_browser:
        raise DriveError("Google authorization is missing or expired. Run: python3 -m outliers_content drive-auth")
    try:
        flow = InstalledAppFlow.from_client_secrets_file(str(credentials_path), [DRIVE_SCOPE])
        credentials = flow.run_local_server(port=0, open_browser=open_browser)
    except Exception as exc:
        raise DriveError(f"Google Drive OAuth failed: {exc}") from exc
    save_credentials(credentials, token_path)
    return credentials


def drive_auth() -> None:
    credentials = authorize_drive(open_browser=True)
    if not credentials.valid:
        raise DriveError("Google authorization did not return a valid token")
    print(f"Google Drive authorization saved to {oauth_paths()[1]}")


class GoogleDriveManager:
    def __init__(self, root_folder_id: str | None = None, service: Any | None = None) -> None:
        self.root_folder_id = root_folder_id or os.getenv("GOOGLE_DRIVE_ROOT_FOLDER_ID", "root")
        self._service = service
        self._folder_cache: dict[str, tuple[float, list[DriveFolder]]] = {}
        self.folder_cache_ttl = 60.0
        self._api_lock = threading.RLock()

    @property
    def service(self) -> Any:
        with self._api_lock:
            if self._service is None:
                token_path = oauth_paths()[1]
                if not token_path.is_file():
                    raise DriveError("Google Drive is not authorized. Run: python3 -m outliers_content drive-auth")
                try:
                    credentials = authorize_drive(open_browser=False)
                    self._service = build("drive", "v3", credentials=credentials, cache_discovery=False)
                except Exception as exc:
                    if isinstance(exc, DriveError):
                        raise
                    raise DriveError(f"Could not initialize Google Drive: {exc}") from exc
        return self._service

    @staticmethod
    def _link(file_id: str, item: dict[str, Any]) -> str:
        if item.get("webViewLink"):
            return item["webViewLink"]
        if item.get("mimeType") == FOLDER_MIME:
            return f"https://drive.google.com/drive/folders/{file_id}"
        return f"https://drive.google.com/file/d/{file_id}/view"

    def list_child_folders(self, parent_id: str) -> list[DriveFolder]:
        cached = self._folder_cache.get(parent_id)
        if cached and cached[0] > time.monotonic():
            return list(cached[1])
        query = f"'{parent_id}' in parents and mimeType = '{FOLDER_MIME}' and trashed = false"
        result: list[DriveFolder] = []
        page_token: str | None = None
        try:
            while True:
                with self._api_lock:
                    response = self.service.files().list(
                        q=query, pageSize=1000, pageToken=page_token, orderBy="name",
                        fields="nextPageToken,files(id,name,webViewLink)",
                        supportsAllDrives=True, includeItemsFromAllDrives=True,
                    ).execute()
                for item in response.get("files", []):
                    result.append(DriveFolder(item["id"], item["name"], self._link(item["id"], item)))
                page_token = response.get("nextPageToken")
                if not page_token:
                    self._folder_cache[parent_id] = (time.monotonic() + self.folder_cache_ttl, list(result))
                    return result
        except Exception as exc:
            if isinstance(exc, DriveError):
                raise
            raise DriveError(f"Could not list folders in Google Drive: {exc}") from exc

    def list_year_folders(self) -> list[DriveFolder]:
        years = [f for f in self.list_child_folders(self.root_folder_id) if f.name.startswith("Mu Sig ")]
        return sorted(years, key=lambda folder: folder.name.casefold(), reverse=True)

    def list_root_folders(self) -> list[DriveFolder]:
        """Return only direct folders beneath the configured Drive root."""
        return self.list_child_folders(self.root_folder_id)

    def ensure_folder(self, name: str, parent_id: str) -> DriveFolder:
        clean_name = name.strip()
        if not clean_name:
            raise DriveError("Folder name cannot be empty")
        with self._api_lock:
            for folder in self.list_child_folders(parent_id):
                if folder.name.casefold() == clean_name.casefold():
                    return folder
            return self.create_folder(clean_name, parent_id)

    def ensure_year_folder(self, year_or_name: str) -> DriveFolder:
        value = year_or_name.strip()
        name = value if value.startswith("Mu Sig ") else f"Mu Sig {value}"
        if not re.fullmatch(r"Mu Sig \d{4}", name):
            raise DriveError("Year folder must be named 'Mu Sig YYYY'")
        for folder in self.list_year_folders():
            if folder.name == name:
                return folder
        return self.create_folder(name, self.root_folder_id)

    def list_event_folders(self, year_folder_id: str) -> list[DriveFolder]:
        bucket_names = {"raw", "raw content", "edited"}
        return [f for f in self.list_child_folders(year_folder_id) if f.name.strip().casefold() not in bucket_names]

    def ensure_event_folder(self, year_folder_id: str, event_name: str) -> DriveFolder:
        name = event_name.strip()
        if not name or name in {"Raw Content", "Edited"}:
            raise DriveError("Enter a valid event folder name")
        for folder in self.list_child_folders(year_folder_id):
            if folder.name == name:
                return folder
        return self.create_folder(name, year_folder_id)

    def ensure_event_subfolders(self, event_folder_id: str) -> dict[str, DriveFolder]:
        """List existing bucket folders without creating either bucket."""
        children = self.list_child_folders(event_folder_id)
        result: dict[str, DriveFolder] = {}
        for folder in children:
            normalized = folder.name.strip().casefold()
            if normalized in {"raw", "raw content"}:
                result.setdefault("Raw Content", folder)
            elif normalized == "edited":
                result.setdefault("Edited", folder)
        return result

    def ensure_bucket_folder(self, event_folder_id: str, bucket: str) -> DriveFolder:
        normalized = bucket.strip().casefold()
        if normalized in {"raw", "raw content"}:
            canonical_name = "Raw"
            aliases = {"raw", "raw content"}
        elif normalized == "edited":
            canonical_name = "Edited"
            aliases = {"edited"}
        else:
            raise DriveError("Bucket must be Raw or Edited")
        with self._api_lock:
            for folder in self.list_child_folders(event_folder_id):
                if folder.name.strip().casefold() in aliases:
                    return folder
            return self.create_folder(canonical_name, event_folder_id)

    def create_folder(self, name: str, parent_id: str) -> DriveFolder:
        try:
            with self._api_lock:
                result = self.service.files().create(
                    body={"name": name, "mimeType": FOLDER_MIME, "parents": [parent_id]},
                    fields="id,name,webViewLink", supportsAllDrives=True,
                ).execute()
        except Exception as exc:
            raise DriveError(f"Could not create Drive folder '{name}': {exc}") from exc
        self._folder_cache.clear()
        return DriveFolder(result["id"], result["name"], self._link(result["id"], result))

    def move_file(self, file_id: str, new_parent_folder_id: str) -> str:
        try:
            with self._api_lock:
                current = self.service.files().get(
                    fileId=file_id, fields="id,parents,webViewLink,mimeType", supportsAllDrives=True,
                ).execute()
                parents = current.get("parents", [])
                if new_parent_folder_id in parents:
                    return self._link(file_id, current)
                kwargs: dict[str, Any] = {
                    "fileId": file_id, "addParents": new_parent_folder_id,
                    "fields": "id,webViewLink", "supportsAllDrives": True,
                }
                old_parents = [parent for parent in parents if parent != new_parent_folder_id]
                if old_parents:
                    kwargs["removeParents"] = ",".join(old_parents)
                result = self.service.files().update(**kwargs).execute()
            return self._link(file_id, result)
        except Exception as exc:
            raise DriveError(f"Could not move Drive file {file_id}: {exc}") from exc

    def trash_file(self, file_id: str) -> None:
        try:
            with self._api_lock:
                self.service.files().update(
                    fileId=file_id, body={"trashed": True}, fields="id,trashed", supportsAllDrives=True,
                ).execute()
        except Exception as exc:
            raise DriveError(f"Could not move Drive file {file_id} to trash: {exc}") from exc

    def find_upload(self, idempotency_key: str) -> DriveUpload | None:
        safe_key = idempotency_key.replace("'", "\\'")
        query = f"appProperties has {{ key='outliersKey' and value='{safe_key}' }} and trashed = false"
        try:
            with self._api_lock:
                response = self.service.files().list(
                    q=query, pageSize=1, fields="files(id,name,mimeType,webViewLink)",
                    supportsAllDrives=True, includeItemsFromAllDrives=True,
                ).execute()
        except Exception as exc:
            raise DriveError(f"Could not check for an existing Drive upload: {exc}") from exc
        files = response.get("files", [])
        if not files:
            return None
        item = files[0]
        return DriveUpload(item["id"], item["name"], self._link(item["id"], item), item.get("mimeType", "application/octet-stream"))

    def upload_file(
        self, file_path: str | Path, parent_id: str, file_name: str | None = None,
        mime_type: str | None = None, idempotency_key: str | None = None,
        batch_id: str | None = None, content_id: str | None = None,
    ) -> DriveUpload:
        path = Path(file_path)
        if not path.is_file():
            raise DriveError(f"Upload file does not exist: {path}")
        if idempotency_key:
            existing = self.find_upload(idempotency_key)
            if existing:
                return existing
        name = file_name or path.name
        content_type = mime_type or mimetypes.guess_type(name)[0] or "application/octet-stream"
        metadata: dict[str, Any] = {"name": name, "parents": [parent_id]}
        if idempotency_key:
            metadata["appProperties"] = {"outliersKey": idempotency_key}
        if batch_id:
            metadata.setdefault("appProperties", {})["batchId"] = batch_id
        if content_id:
            metadata.setdefault("appProperties", {})["contentId"] = content_id
        try:
            with self._api_lock:
                result = self.service.files().create(
                    body=metadata,
                    media_body=MediaFileUpload(str(path), mimetype=content_type, resumable=True),
                    fields="id,name,mimeType,webViewLink", supportsAllDrives=True,
                ).execute()
        except Exception as exc:
            raise DriveError(f"Google Drive upload failed: {exc}") from exc
        return DriveUpload(result["id"], result["name"], self._link(result["id"], result), result.get("mimeType", content_type))


def download_telegram_file(bot_token: str, file_id: str) -> tuple[Path, str]:
    """Download a Telegram file to a temporary path without logging the tokenized URL."""
    base = f"https://api.telegram.org/bot{bot_token}/"
    try:
        response = request_with_retry(
            "POST", base + "getFile", json={"file_id": file_id}, timeout=API_TIMEOUT,
            headers={"Content-Type": "application/json"},
        )
        metadata = response.json()
        if not metadata.get("ok") or not metadata.get("result", {}).get("file_path"):
            raise DriveError("Telegram did not return a downloadable file path")
        file_path = metadata["result"]["file_path"]
        download_url = f"https://api.telegram.org/file/bot{bot_token}/{file_path}"
        delay = 0.5
        for attempt in range(5):
            handle = tempfile.NamedTemporaryFile(prefix="outliers-telegram-", suffix=Path(file_path).suffix, delete=False)
            temp_path = Path(handle.name)
            try:
                with HTTP_CLIENT.stream("GET", download_url, timeout=FILE_TIMEOUT) as download:
                    download.raise_for_status()
                    for chunk in download.iter_bytes(1024 * 1024):
                        handle.write(chunk)
                return temp_path, Path(file_path).name
            except httpx.HTTPStatusError as exc:
                temp_path.unlink(missing_ok=True)
                if exc.response.status_code < 500 and exc.response.status_code != 429:
                    raise
                if attempt == 4:
                    raise
            except httpx.TransportError:
                temp_path.unlink(missing_ok=True)
                if attempt == 4:
                    raise
            finally:
                handle.close()
            time.sleep(min(delay, 5.0))
            delay = min(delay * 2, 5.0)
        raise DriveError("Could not download Telegram media after retries")
    except (httpx.HTTPError, ValueError) as exc:
        raise DriveError(f"Could not download Telegram media: {exc}") from exc
