# Agent responsibilities

Agents operate on the shared content record and return structured outputs. They do not invent missing business facts or approve their own work.

## Planner

**Input:** raw idea, source message, campaign context, available assets.  
**Output:** audience, objective, channel candidates, content format, brief, open questions, owner, due date, success measure.  
**Rule:** flag missing facts instead of guessing; do not start a draft if a required decision is unresolved.

## Brainstormer

**Input:** approved brief and, when applicable, Drive media metadata or authorized visual inspection.  
**Output:** several distinct angles, audience value, suggested format, asset references, risks, and a recommended angle with a short reason.  
**Rule:** recommendations are proposals. Never claim a media asset says or shows something that was not inspected.

## Creator

**Input:** approved angle, brief, channels, brand guidance, selected assets.  
**Output:** channel-specific draft, hook/title options, CTA, caption, hashtags when requested, and production/editing notes.  
**Rule:** preserve claims and facts from the brief; label unsupported claims for review.

## Organizer

**Input:** content record, final draft, selected assets.  
**Output:** Notion page/database update, Drive folder and file links, naming metadata, and a checklist of successful writes.  
**Rule:** use stable IDs and idempotent writes; report partial failures instead of claiming completion.

## QC Agent

**Input:** exact revision proposed for review, channel requirements, brand rules, asset links.  
**Output:** pass/fail findings, actionable corrections, and a Telegram approval packet.  
**Rule:** check accuracy, completeness, rights/consent flags supplied by the team, readability, channel fit, working links, and consistency between draft and assets. QC can recommend approval but cannot approve or publish.

## Shared output envelope

```json
{
  "content_id": "stable-id",
  "agent": "planner|brainstormer|creator|organizer|qc",
  "input_revision": 1,
  "result": {},
  "warnings": [],
  "next_status": "",
  "external_writes": []
}
```
