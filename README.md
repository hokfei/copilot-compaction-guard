# compaction-guard

Automatic fallback when conversation compaction fails on an OpenCode Go model.

## The problem

Sessions on `muse-spark-1.3-contributor` (via the custom `opencode` provider,
`https://opencode.ai/inference/go/openai/v1`) fail automatic compaction: the
OpenCode inference gateway (Zen layer — see the `x-zen-model` response header)
rejects the summary call with `400 ... only auto is supported for
tool_choice`. The session then needs a manual model switch for every compaction.

## What this does

- Watches `session.compaction_start` / `session.compaction_complete` events.
- When a compaction **fails** on one of our OpenCode Go models, switches the session to
  `deepseek-v4.1-flash` (same provider) so the automatic retry
  succeeds.
- When a compaction **succeeds** while the swap is active, restores the
  original model (and reasoning effort).
- If the host **defers** that switch (turn active or another model change
  already queued), the queued switch is adopted as the swap when it drains,
  so restore still applies; repeated failures while it is queued and still
  on the origin model do not re-notify or stack another switch. If the
  queued switch is superseded (model changed elsewhere) it is dropped at
  once; if it never drains it expires and the next failure retries the
  switch. A queued switch cancelled by the host is not detected — retry
  stays suppressed until expiry. If another model change was already queued
  ahead of the guard's switch, it drains first; the guard keeps its queued
  switch and adopts its own later drain (attributed via the intervening
  model), so restore still applies — to that intervening model when the
  drain is attributed via it, rather than the pre-failure origin. A switch the host accepts but whose
  verification read still shows the origin is recorded as
  queued-unverified: adopted if it applies, retried on the next failure if
  still on the origin. Adoption by live-model check (when no
  `model_change` was observed) applies while the queued switch is fresh,
  and at expiry when the live model is on our fallback; event-driven
  adoption is not bound by the pending TTL — a drain arriving after the
  record expired is still adopted via an orphan record kept for a further
  window.
- Only ever manages models on this machine's custom provider id; built-in
  GitHub models are left alone. Never stacks swaps, never loops.
- Legacy bare short-name selections (no provider attribution) are resolved
  via the sessions database row; a bare name with no matching row stays
  unmanaged, and an unreadable database reports a distinct `db-error`
  instead of a misleading no-match. The live RPC snapshot stays the
  primary model source — the database is only an attribution fallback.
- `onErrorOccurred` (model-call errors mentioning compaction) is a backup
  trigger in case a failure ever arrives without a completion event.

## Tool

- `compaction_guard_status` — reports armed/swapped state plus the last
  failure and the last decision with its reason. Useful to verify the
  extension loaded in a session and to see why it did or did not swap.

## Config

| Variable | Default | Meaning |
|---|---|---|
| `COMPACTION_GUARD_PROVIDER_ID` | `c54b9653-0828-4c58-9a6f-bc67320cfea8` | Custom provider whose models the guard manages |
| `COMPACTION_GUARD_FALLBACK_MODEL` | `deepseek-v4.1-flash` | Short model name to swap to on compaction failure, or a full `provider/model` id (used as-is) |
| `COMPACTION_GUARD_SESSIONS_DB` | `~/.copilot/data.db` | Sessions database path used only to attribute legacy bare short-name selections; override for tests or portable installs |

If the custom provider is ever recreated (new id), set
`COMPACTION_GUARD_PROVIDER_ID` instead of editing code.

Requires Node `>=22.13.0` (first version with unflagged `node:sqlite`,
used for the sessions-DB attribution fallback).

## Test

- `npm test` runs the self-contained mocked suite: swap-on-failure,
  no-double-switch, restore-on-success, ignore-foreign-model,
  stand-down paths, short-form fallback, error-hook switch/ignore,
  sessions-DB attribution stories, and last-failure/last-decision
  status assertions.
- Live-verified in throwaway chats: the extension loads (via
  `compaction_guard_status`). The swap/restore paths are covered by the
  mocked suite (verified `switchTo` outcomes, deferred/confirmation
  handling, restore with captured provider and effort).
- A swap can need confirmation (model-switch preflight) when the context no
  longer fits the fallback: the guard logs the outcome and retries on the
  next failure instead of claiming a swap. A swap is deferred when a turn is
  active or another model change is already queued: it is recorded as
  queued, adopted when it drains, and retried on a later failure if it
  expires or is superseded first.
