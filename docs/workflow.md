# Workflow and state model

## Content record

Each idea or media-led recommendation gets one stable `content_id` and one canonical Notion record. Suggested fields:

- `content_id`, `title`, `source_type` (`telegram_idea`, `drive_media`, `manual`), `source_url`
- `owner`, `target_audience`, `goal`, `channels`, `campaign`, `due_at`
- `selected_angle`, `draft_copy`, `asset_links`, `production_notes`
- `status`, `revision_request`, `revision_count`, `approver`, `approved_at`
- `muse_job_id`, `published_urls`, `feedback`, `created_at`, `updated_at`

Store credentials outside Notion and Drive. Store links and IDs, not duplicate secrets.

## Statuses and transitions

```text
INBOX -> PLANNING -> IDEATION -> DRAFTING -> ORGANIZING -> QC_PENDING
QC_PENDING -> REVISION_REQUESTED -> DRAFTING
QC_PENDING -> APPROVED -> HANDOFF_PENDING -> SCHEDULED or PUBLISHED
Any active state -> BLOCKED (integration or missing-input issue)
Any nonterminal state -> CANCELLED (authorized human decision)
SCHEDULED or PUBLISHED -> FEEDBACK_PENDING -> COMPLETE
```

An agent may advance an item only when its required inputs and outputs are present. Only an authorized admin can move `QC_PENDING` to `APPROVED` or `REVISION_REQUESTED`. An approval must refer to the exact draft revision shown in Telegram; if the content changes afterward, approval is invalidated and QC runs again.

## Telegram decisions

### Forum topic routing

- **RAW DUMP** keeps its existing intake and QC behavior unchanged.
- **Review Collaterals** is manual-only for incoming messages and media. The bot drops inbound updates from this topic without starting a filing or text-input flow. Existing QC cards sent there from the RAW DUMP workflow continue to work.
- **Final Dispatch** uses `TELEGRAM_FINAL_DISPATCH_THREAD_ID`. A final/edited media drop opens the Drive destination, year, and event picker, then files the assets under that event's `Edited` folder and creates or updates the linked Notion task. Include the existing `CNT-...` content ID in the caption or replied-to message to attach it to an existing content item; otherwise the bot generates a new ID.

Send an approval card containing the content ID, channels, preview, asset links, and buttons for **Approve**, **Request changes**, and **Hold**. Bind every callback to the content ID and draft revision. Record who acted and when. Reject stale callbacks and show the current status instead.

For a change request, collect a clear note, assign the creator, and set `revision_due_at`. Send reminders twice daily in the configured team timezone (default proposal: Asia/Kolkata), during team-defined morning and evening windows. Do not send reminders for approved, cancelled, blocked, or already-updated revisions. Persist the last reminder time to prevent duplicate messages after restarts.

## Reliability rules

- Use idempotency keys for Telegram intake, Notion writes, Drive folder creation, and Muse handoff.
- Treat Notion as the content metadata source of truth and Drive as the asset/export store.
- Keep an event log with actor, event, content ID, revision, timestamp, and external response IDs.
- Retry transient failures with backoff; route permanent failures to `BLOCKED` and notify an operator.
- Do not silently claim a Muse handoff succeeded. Save its returned job or post ID and verify the resulting state where possible.
- Keep a human approval gate immediately before external publishing or scheduling.
