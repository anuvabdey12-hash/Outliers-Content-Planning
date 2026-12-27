"""Local command line for inspecting and moving content through the workflow."""

from __future__ import annotations

import argparse
import json
import os
import sys

from .models import Status
from .service import ContentService, WorkflowError
from .storage import SQLiteStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="outliers-content")
    parser.add_argument("--db", default=os.getenv("OUTLIERS_DB_PATH", "data/outliers.db"))
    commands = parser.add_subparsers(dest="command", required=True)

    create = commands.add_parser("new", help="create a content item")
    create.add_argument("--title", required=True)
    create.add_argument("--source-type", default="manual")
    create.add_argument("--source-url")
    create.add_argument("--actor", default="local-user")

    listing = commands.add_parser("list", help="list content items")
    listing.add_argument("--status", choices=[status.value for status in Status])

    show = commands.add_parser("show", help="show a content item and event history")
    show.add_argument("content_id")

    move = commands.add_parser("transition", help="move a content item to a valid next status")
    move.add_argument("content_id")
    move.add_argument("status", choices=[status.value for status in Status])
    move.add_argument("--actor", default="local-user")
    move.add_argument("--note")
    move.add_argument("--admin", action="store_true", help="mark this local action as an admin decision")
    move.add_argument("--revision", type=int, help="reject stale decisions if the draft revision changed")

    commands.add_parser("telegram", help="run Telegram intake and QC polling")
    commands.add_parser("drive-auth", help="authorize Google Drive with desktop OAuth")
    return parser


def main() -> int:
    try:
        from dotenv import load_dotenv

        load_dotenv(override=False)
    except ImportError:
        pass
    args = build_parser().parse_args()
    service = ContentService(SQLiteStore(args.db))
    try:
        if args.command == "new":
            item = service.create(args.title, args.source_type, args.actor, source_url=args.source_url)
            result = item.to_dict()
        elif args.command == "list":
            result = [item.to_dict() for item in service.store.list_items(args.status)]
        elif args.command == "show":
            result = {"item": service.get(args.content_id).to_dict(), "events": service.store.events(args.content_id)}
        elif args.command == "transition":
            item = service.transition(
                args.content_id,
                Status(args.status),
                args.actor,
                note=args.note,
                admin=args.admin,
                expected_revision=args.revision,
            )
            result = item.to_dict()
        elif args.command == "telegram":
            from .notion import NotionError
            from .telegram_bot import TelegramError, run_from_environment

            try:
                run_from_environment(args.db)
            except (TelegramError, NotionError) as exc:
                print(f"telegram error: {exc}", file=sys.stderr)
                return 2
            return 0
        else:
            from .google_drive import DriveError, drive_auth

            try:
                drive_auth()
            except DriveError as exc:
                print(f"drive auth error: {exc}", file=sys.stderr)
                return 2
            return 0
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    except WorkflowError as exc:
        print(f"workflow error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
