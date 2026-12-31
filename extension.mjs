import { existsSync } from "node:fs";
import { homedir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { joinSession } from "@github/copilot-sdk/extension";

// ---- config: OpenCode Go custom provider + DeepSeek fallback ----
// Env-overridable so the published extension works beyond one machine.
// If the custom provider is ever recreated (new id), set COMPACTION_GUARD_PROVIDER_ID.
const PROVIDER_ID = (process.env.COMPACTION_GUARD_PROVIDER_ID || "").trim() || "c54b9653-0828-4c58-9a6f-bc67320cfea8";
const FALLBACK_ENV = (process.env.COMPACTION_GUARD_FALLBACK_MODEL || "").trim() || "deepseek-v4.1-flash";
// Accept a full "provider/model" value (use as-is) or a short name (qualify it).
const FALLBACK_MODEL = FALLBACK_ENV.includes("/") ? FALLBACK_ENV : `${PROVIDER_ID}/${FALLBACK_ENV}`;
const FALLBACK_SHORT = FALLBACK_MODEL.split("/").pop();

const short = (m) => (typeof m === "string" && m.includes("/") ? m.split("/").pop() : m);
const MAX_STATUS_TEXT = 200; // single-line cap for failure/decision text in status

// Collapse to one line: failure/decision text comes from host-controlled
// error strings, and status lines must never forge state lines or inject
// prompt content into the model reading them. Control and bidi-format
// characters are stripped too: ESC/C1 sequences can overwrite terminal
// display lines, and bidi overrides can visually spoof displayed ids.
const oneLine = (text) =>
  String(text ?? "")
    .replace(/[\u0000-\u001f\u007f-\u009f\u00ad\u034f\u061c\u115f\u180e\u200b-\u200f\u202a-\u202e\u2060-\u206f\u3164\uffa0\ufff9-\ufffb\ufeff]|[\uDB40\uDC00-\uDC7F]/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, MAX_STATUS_TEXT);

// ---- state (per session: the host forks one process per session) ----
let swap = null; // { from, fromProvider, effort } once verified; null = no active swap
let pendingSwap = null; // { from, fromProvider, effort, at } — fallback switch deferred by host, awaiting drain
let orphanSwap = null; // { from, fromProvider, effort, afterSuccess, at } — expired pending dropped at TTL; the host's queued switch may still drain later, and that drain must still be adoptable instead of stranding the session on the fallback
let pendingAfterSuccess = false; // a compaction already succeeded while pendingSwap was kept (live still origin)
let episodeGeneration = 0; // bumped at every failure/success handling; enqueued restores must match the generation they captured
let lastRestoreError = null; // cleared on success; reported by status until then
let lastCompactionModel = null;
let lastFailure = null; // { at, error } — most recent compaction failure seen
let lastDecision = null; // { at, decision, reason } — most recent guard decision

function noteFailure(error) {
  lastFailure = { at: new Date().toISOString(), error: oneLine(error ?? "compaction failed") };
}

function noteDecision(decision, reason) {
  lastDecision = { at: new Date().toISOString(), decision, reason: oneLine(reason) };
}
const startModels = new Map(); // compactionAttemptId -> { model, at }
const STALE_ATTEMPT_MS = 15 * 60 * 1000; // an attempt older than this never completes

// Drop attempts that will never complete (missing completion event), so the
// error-hook gate can't stay armed forever on a stale entry. `now` is a
// parameter for tests; callers use the default.
export function pruneStartModels(now = Date.now()) {
  for (const [id, entry] of startModels) {
    if (now - entry.at >= STALE_ATTEMPT_MS) startModels.delete(id);
  }
  return startModels.size;
}
const PENDING_SWAP_TTL_MS = 15 * 60 * 1000; // a queued switch older than this is treated as dropped
const ORPHAN_SWAP_TTL_MS = 15 * 60 * 1000; // how long a dropped-at-expiry queue may still drain and be adopted

// Expiry does not cancel the switch the host still holds: stash the dropped
// pending as an orphan so its later drain can still be adopted (the
// model_change handler checks it). `afterSuccess` marks episodes that
// already succeeded, so an orphan adoption restores immediately.
function stashOrphanSwap(afterSuccess, now) {
  if (!pendingSwap) return;
  orphanSwap = {
    from: pendingSwap.from,
    fromProvider: pendingSwap.fromProvider,
    effort: pendingSwap.effort,
    interveningModel: pendingSwap.interveningModel ?? null,
    interveningProvider: pendingSwap.interveningProvider ?? null,
    afterSuccess,
    at: now,
  };
}

// Drop a queued fallback switch the host never drained (cancelled/superseded),
// so dedupe cannot wedge the guard: the next failure retries the switch.
// Returns 1 while a pending swap remains, 0 otherwise. `now` is a test seam.
export function prunePendingSwap(now = Date.now()) {
  if (pendingSwap && now - pendingSwap.at >= PENDING_SWAP_TTL_MS) {
    stashOrphanSwap(pendingAfterSuccess, now);
    pendingSwap = null;
    pendingAfterSuccess = false;
  }
  return pendingSwap ? 1 : 0;
}
let chain = Promise.resolve(); // serializes event/hook work; never rejects

function enqueue(fn) {
  // Construction-safe: the trailing catch keeps the chain resolved even if
  // a future caller throws, so one bad handler can't disable the guard.
  chain = chain.then(fn).catch(() => {});
  return chain;
}

async function safeLog(message, options) {
  try {
    await session.log(message, options);
  } catch {
    // Logging must never break the guard (e.g. host disconnect mid-handler).
  }
}

function statusText() {
  // Every interpolation below is host- or env-controlled (model ids, error
  // text, fallback config), so all of it renders through oneLine(): a raw
  // newline here would forge state lines and inject prompt content into the
  // model reading this status. Stored values stay exact (swap.from is the
  // restore target); only the display is collapsed.
  // NOTE: no prunePendingSwap() here — status reads run outside the serialized
  // event chain, and pruning on read could expire a pending swap before its
  // drain event is processed. A stale queued line is display-only.
  const lines = [
    "compaction-guard:",
    `- fallback model: ${oneLine(FALLBACK_MODEL)}`,
    swap
      ? `- SWAPPED: session moved from ${oneLine(swap.from)} to ${oneLine(FALLBACK_SHORT)}; restore on next successful compaction`
      : "- armed: no active swap",
  ];
  if (pendingSwap) {
    lines.push(
      pendingSwap.unverified
        ? `- swap queued: ${oneLine(FALLBACK_SHORT)} switch unverified; adopts if it applies (from ${oneLine(pendingSwap.from)})`
        : `- swap queued: ${oneLine(FALLBACK_SHORT)} switch deferred; adopts when it drains (from ${oneLine(pendingSwap.from)})`
    );
  }
  if (orphanSwap) {
    lines.push(`- expired queued switch: ${oneLine(FALLBACK_SHORT)} switch expired but may still drain and adopt (from ${oneLine(orphanSwap.from)})`);
  }
  if (lastRestoreError) {
    lines.push(`- last restore failed: ${oneLine(lastRestoreError)} (will retry on next successful compaction)`);
  }
  if (lastFailure) {
    lines.push(`- last failure: ${lastFailure.at} ${lastFailure.error}`);
  }
  if (lastDecision) {
    lines.push(`- last decision: ${lastDecision.at} ${lastDecision.decision} (${lastDecision.reason})`);
  }
  lines.push(
    lastCompactionModel ? `- last compaction model seen: ${oneLine(lastCompactionModel)}` : "- no compaction observed yet"
  );
  return lines.join("\n");
}

// Live model via the supported RPC (modelId, providerId, reasoningEffort).
// Null when unreadable — callers fall back to the last compaction signal.
async function getLiveModel() {
  try {
    return await session.rpc.model.getCurrent();
  } catch {
    return null;
  }
}

// Sessions DB read, restored from the original design: the live RPC snapshot
// omits providerId for unattributed legacy (bare short-name) selections,
// while the sessions row still carries the resolved provider. Read-only,
// fail-safe: any problem returns null and the caller stays unmanaged.
// This deliberately reintroduces the data.db read that d039b59 removed —
// but only as an attribution fallback for bare names, never as the primary
// model source (the RPC snapshot stays authoritative). A schema/path change
// surfaces as a distinct db-error, not a silent no-match: the SELECT throws
// on a missing table or column and lands in the catch below.
const SESSIONS_DB_TIMEOUT_MS = 2000; // WAL write contention must not silently drop attribution
let lastDbReadError = null; // set by defaultDbRowReader on failure; consumed by resolveManaged

function defaultDbRowReader(sessionId) {
  lastDbReadError = null;
  try {
    const dbPath =
      (process.env.COMPACTION_GUARD_SESSIONS_DB || "").trim() || join(homedir(), ".copilot", "data.db");
    if (!existsSync(dbPath)) {
      // Kind only, never the path: this detail reaches model-readable
      // status/log text, and the local homedir path is not guard state.
      lastDbReadError = "not found";
      return null;
    }
    const db = new DatabaseSync(dbPath, { readOnly: true, timeout: SESSIONS_DB_TIMEOUT_MS });
    try {
      // Belt and suspenders: unknown constructor options are silently ignored,
      // and `timeout` support on the engines floor is unverified — the PRAGMA
      // works on every version (busy_timeout is allowed on read-only handles).
      // Inside the try so a PRAGMA failure still closes the handle.
      db.exec(`PRAGMA busy_timeout = ${SESSIONS_DB_TIMEOUT_MS}`);
      return db.prepare("SELECT model, provider_id, reasoning_effort FROM sessions WHERE id = ?").get(sessionId) ?? null;
    } finally {
      db.close();
    }
  } catch {
    // Kind only: raw SQLite messages can carry paths/schema detail into
    // model-readable output. The db-error verdict stays distinguishable.
    lastDbReadError = "unreadable";
    return null;
  }
}

let dbRowReader = defaultDbRowReader;
// Seam for tests; callers use the default. Mirrors the pruneStartModels export.
export function setDbRowReader(fn) {
  dbRowReader = typeof fn === "function" ? fn : defaultDbRowReader;
}

function resolveManaged(live, modelId) {
  if (live?.providerId) {
    const managed = live.providerId === PROVIDER_ID;
    return { managed, via: "rpc-attributed", row: null, reason: managed ? "live provider matches" : `live provider is ${live.providerId}` };
  }
  // Unattributed legacy selections omit providerId: match the qualified form.
  if (typeof modelId === "string" && modelId.startsWith(`${PROVIDER_ID}/`)) {
    return { managed: true, via: "qualified-id", row: null, reason: "qualified id matches provider prefix" };
  }
  // Bare short name with no provider anywhere: resolve via the sessions row,
  // which still records the provider for legacy selections. The short name
  // must agree, so a stale row for another model can't authorize a swap.
  // A read failure is distinct from "no row": conflating them would
  // misdiagnose why the guard stood down. dbError carries the detail for
  // the caller to log; the reason stays a stable pinnable prefix.
  if (typeof modelId === "string" && !modelId.includes("/")) {
    lastDbReadError = null; // only this call's failure counts, never a stale one
    let row = null;
    try {
      row = dbRowReader(session.sessionId);
    } catch {
      // Kind only: a stub/host reader error message is untrusted text and
      // must not flow verbatim into the status decision line.
      const dbError = "unreadable";
      return { managed: false, via: "db-error", row: null, dbError, reason: `sessions DB unreadable: ${dbError}` };
    }
    if (lastDbReadError) {
      const dbError = lastDbReadError;
      lastDbReadError = null;
      return { managed: false, via: "db-error", row: null, dbError, reason: `sessions DB unreadable: ${dbError}` };
    }
    if (row?.provider_id === PROVIDER_ID && short(row.model) === short(modelId)) {
      return { managed: true, via: "sessions-db", row, reason: "sessions row attributes bare selection to this provider" };
    }
    return { managed: false, via: "unattributed", row: null, reason: "bare selection with no matching sessions row" };
  }
  return { managed: false, via: "unattributed", row: null, reason: "no provider attribution" };
}

function targetProvider(target) {
  return target.includes("/") ? target.split("/")[0] : PROVIDER_ID;
}

function liveMatchesTarget(live, target) {
  if (!live?.modelId || short(live.modelId) !== short(target)) return false;
  if (live.providerId) return live.providerId === targetProvider(target);
  // Unattributed but qualified: the provider prefix still identifies it.
  if (live.modelId.includes("/")) return live.modelId.split("/")[0] === targetProvider(target);
  // Bare short name with no provider anywhere: the short match is all we have.
  return true;
}

// A bare short live model with no providerId anywhere: liveMatchesTarget
// accepts it on short-name match alone, which also accepts a same-short
// model the user picked from another provider. The sessions row is the
// only attribution source for that shape, so adoption/restore verdicts
// consult it: "ours" | "foreign" | "unknown" (no row / DB unreadable).
// Fail-safe split: adoption requires positive "ours"; restore overriding
// the user's selection requires positive "foreign" to stand down, so a
// DB outage alone never strands a swapped session.
function isBareLive(live) {
  return Boolean(live?.modelId) && !live.providerId && !live.modelId.includes("/");
}

function bareAttribution(live) {
  lastDbReadError = null;
  let row = null;
  try {
    row = dbRowReader(session.sessionId);
  } catch {
    lastDbReadError = null;
    return "unknown";
  }
  if (lastDbReadError) {
    lastDbReadError = null;
    return "unknown";
  }
  if (row?.provider_id === PROVIDER_ID && short(row.model) === short(live.modelId)) return "ours";
  if (row?.provider_id && row.provider_id !== PROVIDER_ID && short(row.model) === short(live.modelId)) return "foreign";
  return "unknown";
}

// Restore/swap-active verdict: like liveMatchesTarget, except a bare live
// model the sessions row positively attributes to another provider is NOT
// our fallback (never override that manual selection with a restore).
function liveIsOurFallback(live) {
  if (!liveMatchesTarget(live, FALLBACK_MODEL)) return false;
  if (!isBareLive(live)) return true;
  return bareAttribution(live) !== "foreign";
}

function providerOf(modelId, providerId) {
  if (providerId) return providerId;
  return typeof modelId === "string" && modelId.includes("/") ? modelId.split("/")[0] : null;
}

// Provider-aware model identity: shorts must match, and providers must not
// conflict when both sides attribute one. A same-short model from another
// provider is a different model and must never dedupe/adopt against ours.
function sameModelIdentity(aId, aProvider, bId, bProvider) {
  if (!aId || !bId || short(aId) !== short(bId)) return false;
  const pa = providerOf(aId, aProvider);
  const pb = providerOf(bId, bProvider);
  return pa === null || pb === null || pa === pb;
}

function isFallbackModel(modelId) {
  // Exact forms only: a qualified same-short name from another provider is
  // not our fallback. A bare short name carries no provider, so it is
  // ambiguous and accepted by necessity.
  return modelId === FALLBACK_MODEL || modelId === FALLBACK_SHORT;
}

// Every SDK ModelChangeSource except "sdk": a change with one of these was
// selected by the user/org/runtime, never by our queued RPC switch draining
// (transport SDK calls always record source "sdk"). Unknown future sources
// are deliberately absent from both sets: they keep the pending switch.
const NON_DRAIN_MODEL_CHANGE_SOURCES = new Set([
  "model_command",
  "settings_command",
  "config_command",
  "model_picker",
  "managed_settings",
  "repo_settings",
  "startup",
  "agent",
  "plan_mode",
  "automatic",
  "changeboarding_shortcut",
  "auto_tier_recommendation",
]);

// Switch via RPC and verify it actually applied: session.setModel returns
// void and silently discards deferred / confirmation_required outcomes, so a
// bare call cannot tell "switched" from "queued" from "needs confirmation".
// Never throws for switch problems — returns { applied, reason } instead.
// No bare-short retry: registry-qualified ids target BYOK models directly
// (ModelSwitchToRequest docs), so a qualified rejection is terminal rather
// than a naming problem. Revisit only if a host is observed rejecting it.
async function switchToVerified(target, effort, providerId = null) {
  let res;
  try {
    res = await session.rpc.model.switchTo({
      modelId: target,
      ...(providerId ? { providerId } : {}),
      ...(effort ? { reasoningEffort: effort } : {}),
    });
  } catch (err) {
    return { applied: false, reason: `switch rejected: ${oneLine(err?.message ?? String(err))}` };
  }
  if (res?.deferred === true) {
    return { applied: false, deferred: true, reason: "switch deferred (turn active or change queued); live model unchanged" };
  }
  if (res?.status === "confirmation_required") {
    return { applied: false, reason: "switch needs confirmation (model-switch compaction preflight)" };
  }
  // Prefer the authoritative post-switch state; fall back to a fresh read
  // when the response omits it. Either way a mismatch fails loudly.
  const live = res?.modelState ?? (await getLiveModel());
  if (!live?.modelId) {
    // The switch call succeeded but verification could not confirm: it may
    // still apply asynchronously. Callers record an unverified candidate so
    // a late apply is adopted/restored instead of stranding the session.
    return { applied: false, unverified: true, reason: "switch sent but live model unreadable; not recording a swap" };
  }
  if (!liveMatchesTarget(live, target)) {
    const who = live.providerId ? `${live.modelId} (${live.providerId})` : `${live.modelId} (unattributed)`;
    return { applied: false, unverified: true, reason: `live model is ${who}, not ${target}` };
  }
  return { applied: true, reason: "" };
}

// Promote a queued fallback switch to the active swap once it has drained,
// so restore-on-success fires exactly as if the switch had applied at once.
// Restore-to-intervening override for live-check adoptions: when a FIFO
// intervening model was recorded, it is the user's later selection, so
// restore returns there instead of the pre-failure origin (decision iii).
// The event-driven path passes its override only when previousModel proves
// attribution via the intervening model; live checks have no previousModel,
// so a recorded intervening model is the best available restore target.
function interveningRestoreOverride(rec) {
  return rec?.interveningModel ? { from: rec.interveningModel, fromProvider: rec.interveningProvider ?? null } : null;
}

// Adopt an expired orphan into the active swap. Mirrors adoptPendingSwap;
// suppressImmediateRestore is for failure-path adoption (the current
// failure's retry needs the fallback, so afterSuccess must not fire).
async function adoptOrphanSwap(via, inRestore = false, restoreOverride = null, suppressImmediateRestore = false) {
  if (!orphanSwap) return false;
  const adopted = orphanSwap;
  orphanSwap = null;
  const restoreNow = !inRestore && !suppressImmediateRestore && adopted.afterSuccess;
  const restoreFrom = restoreOverride?.from ?? adopted.from;
  const restoreFromProvider = restoreOverride?.fromProvider ?? adopted.fromProvider;
  swap = { from: restoreFrom, fromProvider: restoreFromProvider, effort: adopted.effort };
  noteDecision("swapped", `adopted expired queued fallback switch via ${via}`);
  await safeLog(
    `compaction-guard: deferred switch applied — session is on ${oneLine(FALLBACK_SHORT)} for compaction; ` +
      (restoreNow
        ? `restoring ${oneLine(short(restoreFrom))} immediately.`
        : `restores ${oneLine(short(restoreFrom))} after compaction succeeds.`)
  );
  if (restoreNow) {
    const gen = episodeGeneration;
    void enqueue(async () => {
      if (gen !== episodeGeneration) return;
      await maybeRestore();
    });
  }
  return true;
}

async function adoptPendingSwap(via, inRestore = false, restoreOverride = null) {
  if (!pendingSwap) return false;
  const adopted = pendingSwap;
  pendingSwap = null;
  orphanSwap = null; // a live pending supersedes any expired orphan
  const restoreNow = pendingAfterSuccess;
  pendingAfterSuccess = false;
  // Restore effort is the origin's effort captured at failure time — the same
  // contract as the applied-switch path. The fallback snapshot's effort is
  // never used: it may be clamped per-model and would silently downgrade
  // the origin model on restore. When adoption is attributed via the FIFO
  // intervening model, the restore target is that intervening model (the
  // user's later selection) instead of the pre-failure origin.
  const restoreFrom = restoreOverride?.from ?? adopted.from;
  const restoreFromProvider = restoreOverride?.fromProvider ?? adopted.fromProvider;
  swap = { from: restoreFrom, fromProvider: restoreFromProvider, effort: adopted.effort };
  noteDecision("swapped", `adopted deferred fallback switch via ${via}`);
  await safeLog(
    `compaction-guard: deferred switch applied — session is on ${oneLine(FALLBACK_SHORT)} for compaction; ` +
      (restoreNow
        ? `restoring ${oneLine(short(restoreFrom))} immediately.`
        : `restores ${oneLine(short(restoreFrom))} after compaction succeeds.`)
  );
  if (restoreNow && !inRestore) {
    // This episode's compaction already succeeded before the drain: restore
    // now instead of stranding the session on the fallback until some future
    // success. Enqueued, not called inline. Skipped when adoption already
    // runs inside maybeRestore — the outer restore follows immediately, and
    // an enqueued second attempt would duplicate the switch/log. The
    // generation check drops the task if a newer failure/success handling
    // superseded this episode while it sat in the queue.
    const gen = episodeGeneration;
    void enqueue(async () => {
      if (gen !== episodeGeneration) return;
      await maybeRestore();
    });
  }
  return true;
}

async function maybeSwitchToFallback(reason) {
  const startedAt = Date.now(); // freshness judged at event time, not after the live RPC
  // A new failure invalidates any earlier success: a later drain must stay on
  // the fallback for this failure's retry, not restore immediately.
  pendingAfterSuccess = false;
  episodeGeneration++;
  const live = await getLiveModel();
  if (!live?.modelId) {
    // Never switch blind: a switch that applies but fails verification would
    // leave the model changed with no swap recorded, so nothing restores it.
    noteDecision("stand-down", "live model unreadable");
    await safeLog("compaction-guard: compaction failed but the live model is unreadable; not switching blind. Will retry on the next failure.");
    return;
  }
  if (swap) {
    if (!liveIsOurFallback(live)) {
      // The session left the fallback without us (manual change, or a
      // deferred restore draining late): the swap no longer describes it.
      // Retire it, then fall through and serve THIS failure on the live
      // model — the failure happened on whatever is selected now, so
      // abandoning it would leave its retry unsaved until a later failure.
      noteDecision("stand-down", `swap retired, live model is ${live.modelId}`);
      await safeLog(`compaction-guard: swap no longer applies (live model is ${oneLine(live.modelId)}); standing down.`);
      swap = null;
      lastRestoreError = null;
    } else {
      noteDecision("no-op", "swap already active");
      return; // a swap is active; never stack or loop
    }
  }
  const current = live.modelId;
  if (isFallbackModel(current)) {
    // Live-check adoption (no model_change observed) is attribution-bound:
    // a fresh queue adopts on attributed/DB-verified live evidence (bare
    // unknown keeps), and an expired queue adopts only when the live model
    // is positively ours (liveIsOurFallback) — a switch that drained
    // unobserved must not be abandoned on the fallback at TTL. Event-driven
    // adoption in handleEventInner keeps its late-drain exception.
    const hadPendingSwap = Boolean(pendingSwap);
    // Peek expiry without mutating: an expired-but-applied switch must be
    // adoptable below, which prunePendingSwap's drop would destroy.
    const pendingExpired = hadPendingSwap && startedAt - pendingSwap.at >= PENDING_SWAP_TTL_MS;
    if (hadPendingSwap && liveMatchesTarget(live, FALLBACK_MODEL) && !pendingExpired) {
      // Live-check adoption: attributed/qualified live models verify on
      // their provider; a bare live short name needs the sessions row to
      // positively attribute it to our fallback (a manual same-short pick
      // from another provider must not be adopted as our drained switch).
      if (!isBareLive(live)) {
        await adoptPendingSwap("live model check", false, interveningRestoreOverride(pendingSwap));
      } else {
        const gate = bareAttribution(live);
        if (gate === "ours") {
          await adoptPendingSwap("live model check", false, interveningRestoreOverride(pendingSwap));
        } else if (gate === "foreign") {
          pendingSwap = null;
          noteDecision("stand-down", "live fallback model not attributable to pending swap; pending dropped");
        } else {
          noteDecision("stand-down", "bare fallback unattributable; pending kept");
        }
      }
    } else if (hadPendingSwap && liveMatchesTarget(live, FALLBACK_MODEL)) {
      // Expired queue, but the live model is on our fallback: the switch
      // drained unobserved during the TTL window. Adopt the expired pending
      // (from/fromProvider/effort already captured) so restore still fires,
      // instead of abandoning the session on the fallback unmanaged. Only a
      // positively foreign live model drops it as expired.
      if (liveIsOurFallback(live)) {
        await adoptPendingSwap("live model check", false, interveningRestoreOverride(pendingSwap));
      } else {
        stashOrphanSwap(false, startedAt);
        pendingSwap = null;
        pendingAfterSuccess = false;
        noteDecision("stand-down", "pending fallback switch expired; pending dropped");
        await safeLog(`compaction-guard: queued fallback switch expired; session stays on ${oneLine(FALLBACK_SHORT)} without a managed swap.`);
      }
    } else if (!hadPendingSwap && orphanSwap && liveMatchesTarget(live, FALLBACK_MODEL)) {
      // Orphan live-check backup (mirror of the pending gates above): the
      // expired queue's switch drained unobserved; adopt it on attributable
      // live evidence instead of stranding the session on the fallback.
      if (startedAt - orphanSwap.at >= ORPHAN_SWAP_TTL_MS) {
        orphanSwap = null;
        noteDecision("stand-down", "expired queued switch dropped; orphan dropped");
      } else if (!isBareLive(live)) {
        await adoptOrphanSwap("live model check", false, interveningRestoreOverride(orphanSwap), true);
      } else {
        const gate = bareAttribution(live);
        if (gate === "ours") {
          await adoptOrphanSwap("live model check", false, interveningRestoreOverride(orphanSwap), true);
        } else if (gate === "foreign") {
          orphanSwap = null;
          noteDecision("stand-down", "live fallback model not attributable to expired queued swap; orphan dropped");
        } else {
          noteDecision("stand-down", "bare fallback unattributable; orphan kept");
        }
      }
    } else if (pendingSwap) {
      // Same short name from a foreign provider is not our drained switch.
      if (pendingExpired) stashOrphanSwap(false, startedAt);
      pendingSwap = null;
      noteDecision("stand-down", "live fallback model not attributable to pending swap; pending dropped");
    } else if (
      live.providerId &&
      live.providerId !== PROVIDER_ID &&
      !sameModelIdentity(live.modelId, live.providerId, FALLBACK_MODEL, targetProvider(FALLBACK_MODEL))
    ) {
      noteDecision("stand-down", "fallback-short model belongs to another provider");
    } else {
      noteDecision("no-op", "already on the fallback");
    }
    return; // already on the fallback; no attribution needed, no DB consult
  }
  if (pendingSwap && startedAt - pendingSwap.at >= PENDING_SWAP_TTL_MS && short(current) === FALLBACK_SHORT && !liveIsOurFallback(live)) {
    // Expired queue with live on a foreign same-short fallback (qualified
    // form — the bare form is handled in the branch above): terminal drop
    // with the expired decision, instead of a silent prune that would be
    // overwritten by the generic foreign-provider stand-down below.
    stashOrphanSwap(false, startedAt);
    pendingSwap = null;
    pendingAfterSuccess = false;
    noteDecision("stand-down", "pending fallback switch expired; pending dropped");
    await safeLog(`compaction-guard: queued fallback switch expired; session stays on ${oneLine(FALLBACK_SHORT)} without a managed swap.`);
    return;
  }
  prunePendingSwap(startedAt);
  if (pendingSwap) {
    if (sameModelIdentity(current, live.providerId, pendingSwap.from, pendingSwap.fromProvider)) {
      if (!pendingSwap.unverified) {
        // Dedupe: the fallback switch is already queued — no second switch, no
        // repeat notification on every subsequent failure in this episode.
        noteDecision("stand-down", "fallback switch already queued");
        return;
      }
      // Unverified candidate: still on the origin, so the earlier switch
      // evidently did not apply — retry it below instead of deduping.
      pendingSwap = null;
    } else {
      pendingSwap = null; // stale: session moved elsewhere without draining; fall through
    }
  }
  const managed = resolveManaged(live, current);
  if (!managed.managed) {
    if (managed.via === "db-error") {
      await safeLog(`compaction-guard: sessions DB read failed (${oneLine(managed.dbError)}); leaving the model alone.`);
    }
    noteDecision("stand-down", managed.reason);
    return; // only manage our OpenCode Go models
  }
  // Capture the way back BEFORE switching: after the swap the live model,
  // provider, and effort describe the fallback, not the original setup.
  // For unattributed selections the sessions row supplies the provider pin
  // so the restore targets the exact catalog entry.
  const from = current;
  const fromProvider = live.providerId ?? managed.row?.provider_id ?? null;
  // Legacy unattributed selections may omit effort in the live snapshot too;
  // the sessions row still carries it, and restoring at the fallback's
  // clamped effort would silently downgrade the origin model.
  const effort = live?.reasoningEffort || managed.row?.reasoning_effort || null;
  const res = await switchToVerified(FALLBACK_MODEL, null); // keep current effort on the fallback
  if (!res.applied) {
    if (res.deferred || res.unverified) {
      // Host queued the switch (turn active), or accepted it without a
      // confirmable post-switch state: record intent so a drain can be
      // adopted and later failures dedupe (deferred) or retry (unverified,
      // while still on the origin) instead of re-notifying.
      pendingSwap = { from, fromProvider, effort, at: Date.now(), unverified: Boolean(res.unverified) };
      orphanSwap = null; // a fresh pending supersedes any expired orphan
      pendingAfterSuccess = false;
    }
    // No active swap recorded, so the next failure retries instead of locking out.
    noteDecision("stand-down", `swap did not apply: ${res.reason}`);
    await safeLog(
      `compaction-guard: compaction failed on ${oneLine(short(current))} (${oneLine(reason)}) but the DeepSeek swap did not apply: ${oneLine(res.reason)}` +
        (res.deferred
          ? " Queued — will adopt when it drains."
          : res.unverified
            ? " Verification unconfirmed — recorded as queued; adopts if the switch applies, retries on the next failure if still on the origin."
            : "")
    );
    return;
  }
  swap = { from, fromProvider, effort };
  orphanSwap = null; // a verified swap supersedes any expired orphan
  noteDecision("swapped", `via ${managed.via}; ${reason}`);
  await safeLog(
    `compaction-guard: compaction failed on ${oneLine(short(current))} (${oneLine(reason)}); ` +
      `switched to ${oneLine(FALLBACK_SHORT)} for the retry. Your model is restored automatically after compaction succeeds.`
  );
}

async function maybeRestore() {
  const startedAt = Date.now(); // freshness judged at event time, not after the live RPC
  episodeGeneration++;
  if (!swap && pendingSwap) {
    // Success-path adoption backup (mirrors the failure path): the queued
    // switch may have drained without an observed model_change. Fresh queues
    // adopt on attributed/DB-verified live evidence; expired queues adopt
    // only when the live model is positively ours (see below).
    const pendingLive = await getLiveModel();
    if (pendingSwap && startedAt - pendingSwap.at >= PENDING_SWAP_TTL_MS) {
      // Expired queue (peeked, not pruned, so the captured restore state is
      // still available): if the switch drained unobserved and the live
      // model is on our fallback, adopt it so the restore below fires in
      // this same event; otherwise record the drop instead of going silent.
      if (pendingLive?.modelId && liveIsOurFallback(pendingLive)) {
        await adoptPendingSwap("live model check on success", true, interveningRestoreOverride(pendingSwap));
      } else {
        // This episode already succeeded, so a later orphan drain adopts
        // with afterSuccess=true and restores immediately.
        stashOrphanSwap(true, startedAt);
        pendingSwap = null;
        pendingAfterSuccess = false;
        noteDecision("stand-down", "pending fallback switch expired; pending dropped");
        if (pendingLive?.modelId && liveMatchesTarget(pendingLive, FALLBACK_MODEL)) {
          await safeLog(`compaction-guard: queued fallback switch expired; session stays on ${oneLine(FALLBACK_SHORT)} without a managed swap.`);
        } else if (!pendingLive?.modelId) {
          await safeLog(`compaction-guard: queued fallback switch expired (live model unreadable); a late drain may still arrive and be adopted.`);
        }
        return;
      }
    }
    if (!swap) {
      // One attribution read for this pending verdict, branched on below:
      // re-reading could return a different verdict than the adoption branch
      // used. (The restore fall-through after adoption re-verifies against a
      // fresh snapshot by design.) Attributed/qualified live models need no
      // DB read; bare fallback live models are gated like the failure path.
      let fallbackGate = null;
      if (pendingLive?.modelId && liveMatchesTarget(pendingLive, FALLBACK_MODEL)) {
        fallbackGate = isBareLive(pendingLive) ? bareAttribution(pendingLive) : "attributed";
      }
      if (fallbackGate === "attributed" || fallbackGate === "ours") {
        await adoptPendingSwap("live model check on success", true, interveningRestoreOverride(pendingSwap));
      } else if (fallbackGate === "unknown") {
        // Bare fallback we cannot attribute (DB unreadable / no row): mirror
        // the failure path — keep pending instead of treating it as moved
        // elsewhere, and remember this episode succeeded so a later adoption
        // restores immediately instead of stranding the fallback.
        if (pendingSwap) pendingAfterSuccess = true;
        noteDecision("stand-down", "bare fallback unattributable; pending kept");
      } else if (
        pendingLive?.modelId &&
        !sameModelIdentity(pendingLive.modelId, pendingLive.providerId, pendingSwap.from, pendingSwap.fromProvider) &&
        !(pendingSwap.interveningModel &&
          sameModelIdentity(pendingLive.modelId, pendingLive.providerId, pendingSwap.interveningModel, pendingSwap.interveningProvider))
      ) {
        pendingSwap = null; // superseded elsewhere while queued
        pendingAfterSuccess = false;
        noteDecision("stand-down", "session moved off pending model; pending dropped");
        await safeLog(`compaction-guard: session moved to ${oneLine(short(pendingLive.modelId))} while a fallback switch was queued; dropped queued swap.`);
      } else if (pendingLive?.modelId) {
        // Still on the origin, or on the FIFO intervening model (the queued
        // change ahead of ours drained first — our switch may still be behind
        // it): this episode already succeeded, so a later drain must restore
        // immediately (see adoptPendingSwap) instead of stranding the session
        // on the fallback until some future success.
        if (pendingSwap) pendingAfterSuccess = true;
      } else {
        // Live unreadable: keep pending, and remember the episode succeeded so
        // a later drain restores immediately instead of stranding the fallback.
        if (pendingSwap) pendingAfterSuccess = true;
      }
    }
  }
  if (!swap && !pendingSwap && orphanSwap) {
    // Orphan live-check backup (mirror of the pending gates): the expired
    // queue's switch may have drained unobserved after the drop. Adopt on
    // attributable live evidence and let the restore below fire; bare
    // unknown keeps the orphan (marked afterSuccess — this episode
    // succeeded) for a later drain or live check.
    if (startedAt - orphanSwap.at >= ORPHAN_SWAP_TTL_MS) {
      orphanSwap = null;
      noteDecision("stand-down", "expired queued switch dropped; orphan dropped");
    } else {
      const orphanLive = await getLiveModel();
      if (orphanLive?.modelId && liveMatchesTarget(orphanLive, FALLBACK_MODEL)) {
        const gate = isBareLive(orphanLive) ? bareAttribution(orphanLive) : "attributed";
        if (gate === "attributed" || gate === "ours") {
          await adoptOrphanSwap("live model check on success", true, interveningRestoreOverride(orphanSwap));
        } else if (gate === "unknown") {
          orphanSwap.afterSuccess = true;
          noteDecision("stand-down", "bare fallback unattributable; orphan kept");
        } else {
          orphanSwap = null;
          noteDecision("stand-down", "live fallback model not attributable to expired queued swap; orphan dropped");
        }
      } else {
        orphanSwap.afterSuccess = true;
      }
    }
  }
  if (!swap) return;
  // The live selection decides, not the event string: a success event can
  // name a switch-target model while the session is still on the fallback.
  const live = await getLiveModel();
  if (!live?.modelId) {
    noteDecision("restore-deferred", "live model unreadable, keeping the swap");
    await safeLog("compaction-guard: compaction succeeded but the live model is unreadable; keeping the swap until a success with a readable model.");
    return;
  }
  if (!liveIsOurFallback(live)) {
    noteDecision("stand-down", `expected fallback but live model is ${live.modelId}`);
    await safeLog(`compaction-guard: expected to still be on ${oneLine(FALLBACK_SHORT)} but live model is ${oneLine(live.modelId)} (manual switch?) — standing down.`);
    swap = null;
    lastRestoreError = null;
    return;
  }
  // Omitting a null effort keeps the session's current effort — including a
  // change made while swapped. An explicit null would wipe an intervening
  // user choice, so omission is the least surprising restore.
  const res = await switchToVerified(swap.from, swap.effort, swap.fromProvider);
  if (!res.applied) {
    // Keep the swap: the next successful compaction retries the restore, and
    // status keeps reporting the active swap instead of a false "armed".
    lastRestoreError = res.reason;
    noteDecision("restore-deferred", `restore did not apply: ${res.reason}`);
    await safeLog(
      `compaction-guard: compaction succeeded but restoring ${oneLine(short(swap.from))} did not apply: ${oneLine(res.reason)}. ` +
        `Session is still on ${oneLine(FALLBACK_SHORT)} — restore will retry on the next successful compaction.`
    );
    return;
  }
  const back = swap.from;
  swap = null;
  lastRestoreError = null;
  noteDecision("restored", short(back));
  await safeLog(`compaction-guard: compaction succeeded — restored ${oneLine(short(back))}.`);
}

async function handleEventInner(event) {
  pruneStartModels();
  // NOTE: no prunePendingSwap() here — expiry must never run before drain
  // evidence (model_change / live-check adoption) has had its chance.
  if (event?.agentId) {
    // Subagent compaction: never swap the session for it. Recorded so the
    // skip is observable (and test-gatable) instead of silent; non-compaction
    // subagent events stay unrecorded to avoid decision noise.
    if (event?.type === "session.compaction_start" || event?.type === "session.compaction_complete") {
      noteDecision("ignored", "subagent compaction");
    }
    return;
  }
  if (event?.type === "session.model_change") {
    const d = event.data ?? {};
    const newModel = d.newModel;
    if (!newModel) return;
    if (pendingSwap) {
      if (short(newModel) === FALLBACK_SHORT) {
        // Candidate drain: adopt only when attributable to our queued switch —
        // live model verifies as our fallback, the change is not user-sourced,
        // and previousModel is the model we queued from. Drop the pending
        // switch only on positively attributed mismatch (foreign live/candidate
        // provider, known non-drain source, attributed previous-model mismatch); unreadable
        // live, a stale origin snapshot, or an unknown source keeps it queued
        // for the live-check adoption backups.
        const live = await getLiveModel();
        const sourceOk = !d.source || d.source === "sdk";
        const prevFromOk =
          !d.previousModel ||
          sameModelIdentity(d.previousModel, d.previousProviderId ?? null, pendingSwap.from, pendingSwap.fromProvider);
        // FIFO queue: another queued change drained first, so our drain's
        // previousModel is that intervening model, not the queued-from.
        const prevInterveningOk =
          Boolean(d.previousModel) &&
          Boolean(pendingSwap.interveningModel) &&
          sameModelIdentity(d.previousModel, d.previousProviderId ?? null, pendingSwap.interveningModel, pendingSwap.interveningProvider);
        const prevOk = prevFromOk || prevInterveningOk;
        const candidateProvider = providerOf(newModel, d.providerId ?? null);
        const candidateOk = sameModelIdentity(newModel, d.providerId ?? null, FALLBACK_MODEL, targetProvider(FALLBACK_MODEL));
        // Bare live + absent source: short-match alone would adopt a manual
        // same-short pick from another provider as our drain. Require the
        // same positive DB attribution as the live-check paths (sdk-sourced
        // drains keep transport evidence; unknown keeps the queue). One read.
        const bareGate = !d.source && isBareLive(live) ? bareAttribution(live) : null;
        const bareGateOk = d.source === "sdk" || !isBareLive(live) || bareGate === "ours";
        if (sourceOk && prevOk && candidateOk && live && liveMatchesTarget(live, FALLBACK_MODEL) && bareGateOk) {
          // Attributed via the intervening model only: restore to it, not
          // the pre-failure origin — it is the user's later selection
          // (queued ahead or picked after our switch queued; either way it
          // is where the drain left the session before our switch landed).
          await adoptPendingSwap(
            "model_change",
            false,
            prevInterveningOk && !prevFromOk
              ? { from: pendingSwap.interveningModel, fromProvider: pendingSwap.interveningProvider }
              : null
          );
        } else {
          const foreignLive =
            live?.modelId && short(live.modelId) === FALLBACK_SHORT && !liveMatchesTarget(live, FALLBACK_MODEL);
          const foreignCandidate = candidateProvider !== null && candidateProvider !== targetProvider(FALLBACK_MODEL);
          const nonDrainSourced = NON_DRAIN_MODEL_CHANGE_SOURCES.has(d.source);
          const prevMismatch = Boolean(d.previousModel) && !prevOk;
          if (foreignLive || foreignCandidate || nonDrainSourced || prevMismatch || bareGate === "foreign") {
            pendingSwap = null;
            pendingAfterSuccess = false;
            noteDecision("stand-down", "model change not attributable to pending swap; pending dropped");
            await safeLog(`compaction-guard: model changed to ${oneLine(short(newModel))} without attributable pending swap; dropped queued swap.`);
          }
        }
      } else {
        // Not a drain candidate: expire a never-drained queue first (adoption
        // evidence above always wins over expiry), then decide keep vs drop.
        prunePendingSwap();
        if (pendingSwap && !sameModelIdentity(newModel, d.providerId ?? null, pendingSwap.from, pendingSwap.fromProvider)) {
          // Another queued change may have drained ahead of ours (FIFO):
          // keep the pending switch and remember the intervening model so
          // our own later drain can still be adopted. If the session was
          // actually moved elsewhere for good, the next failure/success
          // live-check drops the stale pending (live != queued-from) and
          // the TTL bounds the rest.
          pendingSwap = { ...pendingSwap, interveningModel: newModel, interveningProvider: providerOf(newModel, d.providerId ?? null) };
        }
        // Still on the origin model (effort-only/resume artifact): queue may yet drain.
      }
      if (pendingSwap) return;
      // Pending just dropped/expired/adopted: fall through to the swap check.
    }
    if (!swap && !pendingSwap && orphanSwap && short(newModel) === FALLBACK_SHORT) {
      if (Date.now() - orphanSwap.at >= ORPHAN_SWAP_TTL_MS) {
        orphanSwap = null; // too late to attribute a drain to the dropped queue
      } else {
        // Late drain of a switch whose pending record already expired:
        // expiry did not cancel the host's queued switch, so mirror the
        // candidate-drain attribution above against the orphan record
        // (including intervening-prev parity and restore-to-intervening).
        const live = await getLiveModel();
        const sourceOk = !d.source || d.source === "sdk";
        const prevFromOk =
          !d.previousModel ||
          sameModelIdentity(d.previousModel, d.previousProviderId ?? null, orphanSwap.from, orphanSwap.fromProvider);
        const prevInterveningOk =
          Boolean(d.previousModel) &&
          Boolean(orphanSwap.interveningModel) &&
          sameModelIdentity(d.previousModel, d.previousProviderId ?? null, orphanSwap.interveningModel, orphanSwap.interveningProvider);
        const prevOk = prevFromOk || prevInterveningOk;
        const candidateProvider = providerOf(newModel, d.providerId ?? null);
        const candidateOk = sameModelIdentity(newModel, d.providerId ?? null, FALLBACK_MODEL, targetProvider(FALLBACK_MODEL));
        const bareGate = !d.source && isBareLive(live) ? bareAttribution(live) : null;
        const bareGateOk = d.source === "sdk" || !isBareLive(live) || bareGate === "ours";
        if (sourceOk && prevOk && candidateOk && live && liveMatchesTarget(live, FALLBACK_MODEL) && bareGateOk) {
          await adoptOrphanSwap(
            "model_change",
            false,
            prevInterveningOk && !prevFromOk
              ? { from: orphanSwap.interveningModel, fromProvider: orphanSwap.interveningProvider }
              : null
          );
        } else {
          const foreignLive =
            live?.modelId && short(live.modelId) === FALLBACK_SHORT && !liveMatchesTarget(live, FALLBACK_MODEL);
          const foreignCandidate = candidateProvider !== null && candidateProvider !== targetProvider(FALLBACK_MODEL);
          const nonDrainSourced = NON_DRAIN_MODEL_CHANGE_SOURCES.has(d.source);
          const prevMismatch = Boolean(d.previousModel) && !prevOk;
          if (foreignLive || foreignCandidate || nonDrainSourced || prevMismatch || bareGate === "foreign") {
            orphanSwap = null;
            noteDecision("stand-down", "model change not attributable to expired queued swap; orphan dropped");
            await safeLog(`compaction-guard: model changed to ${oneLine(short(newModel))} without attributable expired queued swap; dropped queued swap.`);
          }
          // Otherwise kept (unreadable live / unknown source / bare unknown):
          // the orphan awaits later evidence or its own TTL.
        }
      }
    }
    if (swap && sameModelIdentity(newModel, d.providerId ?? null, swap.from, swap.fromProvider)) {
      // Deferred restore drained (or user manually returned): retire the swap
      // now instead of misreporting SWAPPED until the next compaction.
      const back = swap.from;
      swap = null;
      lastRestoreError = null;
      noteDecision("restored", `${short(back)} (model change)`);
      await safeLog(`compaction-guard: restored ${oneLine(short(back))} (model change applied).`);
    } else if (swap && !sameModelIdentity(newModel, d.providerId ?? null, FALLBACK_MODEL, targetProvider(FALLBACK_MODEL))) {
      // User picked a third model while swapped: the swap no longer
      // describes the session. Retire it now instead of misreporting
      // SWAPPED until the next compaction event.
      const from = swap.from;
      swap = null;
      lastRestoreError = null;
      noteDecision("stand-down", `swap retired, model changed to ${short(newModel)} while swapped`);
      await safeLog(`compaction-guard: model changed to ${oneLine(short(newModel))} while swapped from ${oneLine(short(from))}; swap retired.`);
    }
    return;
  }
  if (event?.type === "session.compaction_start") {
    const d = event.data ?? {};
    if (d.compactionAttemptId && d.model) startModels.set(d.compactionAttemptId, { model: d.model, at: Date.now() });
    if (d.model) lastCompactionModel = d.model;
  } else if (event?.type === "session.compaction_complete") {
    const d = event.data ?? {};
    const started = d.compactionAttemptId && startModels.get(d.compactionAttemptId);
    const attemptModel = started?.model || d.model || lastCompactionModel;
    if (d.compactionAttemptId) startModels.delete(d.compactionAttemptId);
    else startModels.clear(); // id-less completion still ends the attempt; don't leave the error-hook gate armed
    if (d.success === false) {
      lastCompactionModel = attemptModel;
      // outcomeReason by definition means an expected non-application
      // (cancellation, no applicable history): not a failure, no swap.
      // Bare `outcome` values are undocumented, so only the reason gates.
      if (d.outcomeReason) {
        noteDecision("ignored", d.outcomeReason);
        await safeLog(`compaction-guard: compaction did not apply (${oneLine(d.outcomeReason)}); leaving the model alone.`);
        return;
      }
      const failureReason = d.error ?? d.failureReason ?? "compaction failed";
      noteFailure(failureReason);
      await maybeSwitchToFallback(failureReason);
    } else if (d.success === true) {
      await maybeRestore();
    }
  }
}

const session = await joinSession({
  tools: [
    {
      name: "compaction_guard_status",
      description:
        "Show compaction-guard state: whether the DeepSeek fallback swap is armed or active.",
      parameters: { type: "object", properties: {} },
      handler: async () => statusText(),
    },
  ],
  hooks: {
    // Backup signal: if a compaction failure ever surfaces without a completion event.
    onErrorOccurred: async (input) => {
      await enqueue(async () => {
        try {
          if (input?.errorContext !== "model_call") return;
          if (!/compaction/i.test(input?.error ?? "")) return;
          // Only with a compaction attempt actually in flight: a bare "compact"
          // mention in an unrelated error must never downgrade the model.
          // Recorded so the skip is observable instead of silent.
          if (pruneStartModels() === 0) {
            noteDecision("ignored", "no compaction attempt in flight");
            return;
          }
          noteFailure(input?.error ?? "model-call error mentioning compaction");
          await maybeSwitchToFallback("model-call error mentioning compaction");
        } catch (err) {
          await safeLog(`compaction-guard: internal error: ${oneLine(err?.message ?? String(err))}`, { ephemeral: true });
        }
      });
    },
  },
});

session.on((event) => {
  void enqueue(async () => {
    try {
      await handleEventInner(event);
    } catch (err) {
      await safeLog(`compaction-guard: internal error: ${oneLine(err?.message ?? String(err))}`, { ephemeral: true });
    }
  });
});

await safeLog(`compaction-guard ready (${oneLine(FALLBACK_SHORT)} fallback armed)`, { ephemeral: true });
