# Integration map and setup checklist

## Integration boundaries

| Service | Role | Needed capability | Current status |
| --- | --- | --- | --- |
| Telegram | RAW DUMP intake, manual Review Collaterals decisions, Final Dispatch Drive/Notion filing | Bot in the supergroup; intake, admin and Final Dispatch topic IDs; configured admin IDs | Adapter implemented; live connection not verified |
| Notion | Canonical content queue and history | Read/write access to selected database/data source and expected property schema | Adapter implemented; live schema/write not verified |
| Google Drive | Event folders, Raw Content/Edited folders, Telegram media uploads | Desktop OAuth and access to configured root folder | Adapter implemented; OAuth/account access not verified |
| Meta Muse | Use approved content and publish/schedule where supported | Confirmed account connectors and a tested, repeatable handoff | Needs account-level verification |

Meta describes Muse connectors for Notion and Instagram/Facebook business accounts, but the public material reviewed does not establish a general-purpose API for another agent to submit approved drafts or schedule posts. Treat Muse as a possible connected-app workflow until its account-specific handoff is tested. See [Meta's Muse for Small Business announcement](https://about.fb.com/news/2026/09/introducing-muse-small-business/) and [Meta's setup guide](https://eventsmanager.facebook.com/business/learn/lessons/muse-business-setup).

## Configuration to decide

- Telegram intake chat, admin chat, authorized admin IDs, creator IDs, and bot privacy mode.
- Notion workspace/database and the final property names.
- Drive root folder, event naming rules, accepted media types, and retention policy. Drive folder watching is still a separate stage.
- Brand guide, supported channels, QC checklist, and definition of morning/evening reminder windows.
- Runtime/hosting location, durable job scheduler, secret storage, and operational alert destination.
- Muse account availability, connected Notion/Instagram features, supported handoff method, media constraints, scheduling capabilities, and confirmation mechanism.

## Secret handling

Use environment variables or a managed secret store for bot tokens and service credentials. Commit only an `.env.example` with variable names and non-secret placeholders. Do not put tokens in prompts, Notion pages, logs, screenshots, or Git history. Use least-privilege service accounts and rotate any secret that is accidentally exposed.

## Telegram adapter behavior

- Long polling stores its update offset in SQLite and uses message-level idempotency keys for intake.
- RAW DUMP routing and filing remain unchanged. Intake messages/media are limited to configured forum topics; the flow defaults to Raw Content and the newest `Mu Sig *` year, then shows live event choices, year/bucket switches, new-event entry, and up to three user-selected recent destinations. Folder listings use a 60-second in-memory cache.
- Review Collaterals is manual-only for inbound content: the bot ignores messages and media posted there. Existing RAW DUMP QC cards may still be delivered to the configured admin topic and handled by configured admins.
- Final Dispatch is enabled with `TELEGRAM_FINAL_DISPATCH_THREAD_ID`. Media drops open the guided root/year/event picker, upload into the event's `Edited` folder, and create or update the Notion task. Include the associated `CNT-...` ID in the caption or a reply to link existing content; otherwise a new content item ID is generated. Album media is filed together.
- Inline taps are acknowledged before processing; folder, upload, and Notion work replaces the active card with a progress state. Album messages are debounced for about 1.5 seconds and filed together.
- Filing cards retain Back/Cancel history. Completed uploads can be moved between event folders without re-uploading or sent to Drive trash; moves update the linked Notion URL (or Notes when no URL property exists).
- Raw Content uploads the media, upserts the Notion task, and posts format suggestions in General. RAW DUMP's edited-content form and outbound QC handoff remain as-is. Final Dispatch independently files already-reviewed final media into the selected event's `Edited` folder and links it with a `CNT-...` marker in Notion.
- Edited QC callbacks store distinct admin votes in SQLite. The required count defaults to `min(2, len(TELEGRAM_ADMIN_IDS))` and can be set with `TELEGRAM_REQUIRED_APPROVALS`; once reached, the media is uploaded to the event's Edited folder and the Notion row is upserted after checking its schema.
- If `NOTION_DATABASE_ID` points at a page containing an inline child database, the Notion adapter discovers the first child database automatically.
- Drive folder watching, creator reminders, language-model agents, and Muse handoff are not implemented yet.

## Implementation gates

1. Verify each service's current supported API and permissions before coding against it.
2. Test reads and writes in a sandbox workspace/folder/chat where available.
3. Confirm Telegram approval callbacks map to an exact content revision.
4. Confirm Drive watch events can be recovered after downtime without duplicates.
5. In the user's Muse account, verify whether an approved draft can be handed off, whether scheduling is supported for the target channels, and what confirmation/status can be recorded. If there is no supported handoff, retain a human transfer step rather than automating browser actions.
6. Run an end-to-end dry run that stops before publishing, then a human-approved test publication.
