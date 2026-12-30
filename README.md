# Outliers Content Planning

A human-approved content workflow for turning ideas and media into organized, publish-ready social content.

## Goal

Capture ideas from Telegram and new media from Google Drive, develop them through a small set of focused agents, keep Notion and Drive organized, and send approved content to Meta Muse for publishing or scheduling when an authorized integration is available.

## Workflow at a glance

1. **Intake** — A Telegram message or a new Drive asset becomes a content item with a stable ID.
2. **Plan** — The Planner clarifies the audience, goal, channel, timing, and required deliverables.
3. **Brainstorm** — The Brainstormer proposes angles. For new photos and videos, it describes what is usable and suggests audience-relevant concepts.
4. **Create** — The Creator drafts channel-specific copy and any production notes or asset selections.
5. **Organize** — The Organizer writes the canonical record to Notion and stores linked assets and exports in the agreed Drive structure.
6. **QC** — The QC Agent checks completeness, brand constraints, links, and channel requirements, then sends an approval card to the Telegram admin group.
7. **Approve and hand off** — Admin approval is recorded. Approved items are handed to Muse for publishing or scheduling when the required supported access exists.
8. **Revise** — Admin feedback returns the item to the Creator. Telegram reminders are sent twice daily while revision is outstanding, and stop when the creator submits an update or an admin resolves the request.
9. **Learn** — After publication, ask the team for feedback and attach the response to the content record.

## Repository guide

- [Workflow and state model](docs/workflow.md)
- [Agent responsibilities](docs/agents.md)
- [Integrations and setup checklist](docs/integrations.md)
- [Drive and Notion organization](docs/organization.md)

## Local workflow core

The workflow core persists records and events in SQLite. External Drive/OAuth adapters use the dependencies listed in `pyproject.toml`. From the repository root:

```sh
PYTHONPATH=src python3 -m outliers_content new --title "Example campaign idea" --source-type telegram_idea
PYTHONPATH=src python3 -m outliers_content list
# Copy a content_id printed by `new` or `list`, then run:
PYTHONPATH=src python3 -m outliers_content show CNT-your-copied-id
```

The database defaults to `data/outliers.db`; set `OUTLIERS_DB_PATH` or pass `--db` before the command to choose another location. The CLI is for local workflow development. The `--admin` flag is not an authentication system and must not be exposed as a remote approval endpoint.

### Connect Drive, Notion, and Telegram

1. Install the project with `python3 -m pip install -e .`.
2. Put your Google OAuth Desktop client file at the path in `.env` (default `data/credentials.json`), then run `python3 -m outliers_content drive-auth`. This opens Google's consent page when authorization is needed and stores the refreshable token at `GOOGLE_OAUTH_TOKEN_PATH`.
3. Add the Notion integration to the target database and set `NOTION_TOKEN` plus `NOTION_DATABASE_ID` in `.env`.
4. Create a Telegram bot with BotFather and add it to the relevant supergroup. Set the IDs in `.env`. `/id` reports `chat_id`, `message_thread_id`, and user ID. RAW DUMP is restricted to `TELEGRAM_INTAKE_THREAD_IDS`; configure `TELEGRAM_FINAL_DISPATCH_THREAD_ID` for the final media topic. `TELEGRAM_ADMIN_THREAD_ID` remains the topic for existing outbound RAW DUMP QC cards. QC requires `min(2, configured admins)` distinct approvals by default; set `TELEGRAM_REQUIRED_APPROVALS` to choose another threshold from 1 through the number of configured admins.
5. Set optional `CONTENT_OWNER_OPTIONS` to comma-separated owner names for quick buttons and `CONTENT_TIMEZONE` for Today/Tomorrow date choices. Then run `python3 -m outliers_content telegram`.

RAW DUMP remains unchanged: its existing message/media filing, Raw Content upload, and edited-content QC flow continue to work as before. Review Collaterals is manual-only for incoming messages and media; the bot ignores them. Existing RAW DUMP QC cards can still be sent there for admin decisions. In Final Dispatch, dropping final/edited media opens the guided destination/year/event picker, uploads the files into that event's `Edited` folder, and creates or updates a Notion row. Include the existing `CNT-...` content ID in the caption or reply to link the upload to that content item; when omitted, the bot creates a new content ID. The ID is shown on the filing card and stored in Drive and Notion.

For plain group messages and media, disable the bot's group privacy mode in BotFather. If group privacy stays enabled, send `/idea` commands with the content instead. Approvals are restricted to configured admin user IDs in the configured admin chat. Google Drive links honor existing Drive permissions; the integration does not make files public.

## Delivery approach

Start with a reliable approval workflow and a single content type. Add automation in this order:

1. Define content fields, statuses, ownership, and admin decisions.
2. Connect Telegram intake and approval callbacks.
3. Create and update Notion records and Drive folders idempotently.
4. Add the agent steps and QC checks.
5. Add scheduled revision reminders and post-publication feedback.
6. Add Drive-folder media detection and recommendations.
7. Connect Muse publishing only after its supported interface and account permissions are verified.

Every external write should be traceable to a content ID, safe to retry, and visible in the content record. Publishing remains behind an explicit admin approval.

## Current status

The repository contains the workflow blueprint, persistent Telegram filing/QC sessions, Google Drive OAuth and folder/upload operations, and a schema-aware Notion data-source client. External service behavior still needs a live account walkthrough after local `.env` and OAuth setup. Language-model agent orchestration, revision reminder scheduling, and Muse handoff remain separate stages.
