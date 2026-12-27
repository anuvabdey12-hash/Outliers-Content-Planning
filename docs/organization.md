# Notion and Google Drive organization

## Notion

Use one content database as the canonical queue. Each item should include the stable content ID, status, owner, channel, target date, brief, selected angle, current draft, QC decision, revision notes, asset folder link, Muse handoff status, and feedback. Keep a lightweight event/history section so the team can understand how a draft changed.

Recommended views:

- Inbox and missing information
- This week by channel
- Waiting for creator revision
- Waiting for admin QC
- Approved and awaiting handoff
- Scheduled or published
- Feedback due

## Google Drive

Proposed structure:

```text
Outliers Content/
  00_Inbox/
  01_Content/
    YYYY/
      YYYY-MM_Campaign-or-Topic/
        CNT-<content_id>_Short-title/
          00_brief/
          01_source-assets/
          02_working-files/
          03_approved-exports/
          04_publish-proof/
  90_Archive/
```

Keep original media unchanged in `01_source-assets`. Store generated or edited files separately. The Notion record should link to the content folder and the specific selected assets. Folder creation must be idempotent by content ID.

## New media intake

Watch only an explicitly configured Drive folder. For each new file, record file ID, name, MIME type, owner, created time, parent folder, and a link. Ignore temporary or unsupported files and avoid reprocessing the same file ID. Create a recommendation containing observed media description, possible audience value, suggested formats, and candidate content ideas. Post the recommendation to the configured Telegram group for a human to select or dismiss it; do not automatically publish from a media upload.
