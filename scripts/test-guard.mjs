// Self-contained unit test for the compaction-guard rewrite (verified swap).
// Builds hermetic sandboxes with a mocked @github/copilot-sdk, loads a copy
// of extension.mjs into each, and drives the compaction event flow.
//
// Run: npm test (or: node scripts/test-guard.mjs)
//
// Architecture (kept from prior suite): sandbox + mocked SDK + check() harness.
// Reworked: programmable rpc.model mock, poll-for-condition waits, fresh
// sandbox per story, pinned env per import, exitCode (no exit-in-try leak).
//
// CONSTRAINT: extension.mjs reads COMPACTION_GUARD_PROVIDER_ID and
// COMPACTION_GUARD_FALLBACK_MODEL at ESM top-level import time. Each
// createGuard() call pins process.env BEFORE importing the sandbox copy and
// restores it AFTER in a finally. Never set those after import and expect
// them to apply; never rely on ambient env (default cases clear both).
// COMPACTION_GUARD_SESSIONS_DB is call-time (read on each DB access), so
// createGuard PINS it to a nonexistent temp path by default and leaves it
// pinned after import (hermetic: never the real ~/.copilot/data.db). Stories
// needing a real DB override it explicitly via env:{COMPACTION_GUARD_SESSIONS_DB}
// (or by setting it after createGuard, still before any failure event).
import { mkdtempSync, mkdirSync, writeFileSync, copyFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { DatabaseSync } from "node:sqlite";

const here = dirname(fileURLToPath(import.meta.url));
const extRoot = join(here, "..");

// Hardcoded expecteds (never computed via prod functions).
const PID = "c54b9653-0828-4c58-9a6f-bc67320cfea8";
const SPARK = "c54b9653-0828-4c58-9a6f-bc67320cfea8/muse-spark-1.3-contributor";
const SPARK_SHORT = "muse-spark-1.3-contributor";
const FALLBACK_SHORT = "deepseek-v4.1-flash";
const DEEP = "c54b9653-0828-4c58-9a6f-bc67320cfea8/deepseek-v4.1-flash";
const MIMO = "c54b9653-0828-4c58-9a6f-bc67320cfea8/mimo-v2.6-pro";
const MIMO_SHORT = "mimo-v2.6-pro";
const FOREIGN = "openai/gpt-xyz";
const FOREIGN_FALLBACK = "other-pid/custom";
const EVIL_DEEP = "evil-pid/deepseek-v4.1-flash";

// Forgery-resistant state pins: failure/decision text is host-controlled and
// oneLine-collapsed, so generic substring checks would match forged inline
// text (e.g. "boom - SWAPPED: forged" inside the failure line). Anchor to
// line start so only real state lines match.
const SWAPPED_RE = /^- SWAPPED:/m;
const ARMED_RE = /^- armed:/m;
const isSwapped = (s) => SWAPPED_RE.test(s);
const isArmed = (s) => ARMED_RE.test(s);

// Hermetic mock: no fs, no homedir, no DB. Programmable switch outcomes,
// records calls, updates _live ONLY on applied. setModel throws (prod must
// never use it). log captures options.
const MOCK_SDK = `
export const captured = { config: null, session: null };
export async function joinSession(config) {
  const session = {
    sessionId: "test-session-id", // real SDK exposes session.sessionId matching the DB row id (verified: sessions(id, model, provider_id), row id = CLI session id)
    _eventHandler: null,
    _switches: [],
    _logs: [],
    _live: { modelId: "c54b9653-0828-4c58-9a6f-bc67320cfea8/muse-spark-1.3-contributor", providerId: "c54b9653-0828-4c58-9a6f-bc67320cfea8", reasoningEffort: "max" },
    _mode: "applied",
    _rejectMessage: "switch rejected by host",
    _getCurrentThrows: false,
    _providerOverride: null,
    on(handler) { session._eventHandler = handler; return function() {}; },
    rpc: {
      model: {
        async switchTo(args) {
          const modelId = args.modelId;
          const providerIdArg = args.providerId;
          const reasoningEffort = args.reasoningEffort;
          session._switches.push({ modelId: modelId, providerId: providerIdArg, reasoningEffort: reasoningEffort });
          let raw = session._mode;
          let mode = raw;
          if (Array.isArray(raw)) {
            mode = raw[session._switches.length - 1] || "applied";
          }
          if (typeof mode === "function") {
            mode = mode(session._switches.length, { modelId: modelId, reasoningEffort: reasoningEffort });
          }
          if (mode === "deferred") return { deferred: true };
          if (mode === "confirmation") return { status: "confirmation_required" };
          if (mode === "reject") throw new Error(session._rejectMessage);
          if (mode === "stale") return { modelId: modelId };
          if (mode === "evil-unattributed") {
            let euEff = reasoningEffort;
            if (euEff === undefined) { euEff = session._live ? session._live.reasoningEffort : null; }
            session._live = { modelId: "${EVIL_DEEP}", reasoningEffort: euEff };
            return { modelId: modelId };
          }
          if (mode === "matching-unattributed") {
            let muEff = reasoningEffort;
            if (muEff === undefined) { muEff = session._live ? session._live.reasoningEffort : null; }
            session._live = { modelId: modelId, reasoningEffort: muEff };
            return { modelId: modelId };
          }
          if (mode === "modelState-matching") {
            let msEff = reasoningEffort;
            if (msEff === undefined) { msEff = session._live ? session._live.reasoningEffort : null; }
            let msProv = null;
            if (session._providerOverride !== null && session._providerOverride !== undefined) {
              msProv = session._providerOverride;
            } else if (providerIdArg !== null && providerIdArg !== undefined) {
              msProv = providerIdArg;
            } else if (typeof modelId === "string" && modelId.indexOf("/") !== -1) {
              msProv = modelId.split("/")[0];
            } else if (session._live) {
              msProv = session._live.providerId;
            }
            return { modelId: modelId, modelState: { modelId: modelId, providerId: msProv, reasoningEffort: msEff } };
          }
          if (mode === "evil-provider") {
            let epEff = reasoningEffort;
            if (epEff === undefined) { epEff = session._live ? session._live.reasoningEffort : null; }
            session._live = { modelId: modelId, providerId: "evil-pid", reasoningEffort: epEff };
            return { modelId: modelId };
          }
          let providerId = null;
          if (session._providerOverride !== null && session._providerOverride !== undefined) {
            providerId = session._providerOverride;
          } else if (providerIdArg !== null && providerIdArg !== undefined) {
            providerId = providerIdArg;
          } else if (typeof modelId === "string" && modelId.indexOf("/") !== -1) {
            providerId = modelId.split("/")[0];
          } else if (session._live) {
            providerId = session._live.providerId;
          }
          let effort = reasoningEffort;
          if (effort === undefined) {
            effort = session._live ? session._live.reasoningEffort : null;
          }
          session._live = { modelId: modelId, providerId: providerId, reasoningEffort: effort };
          return { modelId: modelId };
        },
        async getCurrent() {
          if (session._getCurrentThrows) throw new Error("getCurrent failed");
          if (!session._live) return null;
          return { modelId: session._live.modelId, providerId: session._live.providerId, reasoningEffort: session._live.reasoningEffort };
        }
      }
    },
    async setModel() { throw new Error("compaction-guard must use rpc.model.switchTo, not setModel"); },
    async log(msg, options) { session._logs.push({ msg: msg, options: options }); },
    emit(event) { return session._eventHandler(event); }
  };
  captured.config = config;
  captured.session = session;
  return session;
}
`;

let pass = 0;
let total = 0;
function check(name, cond, extra = "") {
  total++;
  if (cond) {
    pass++;
    console.log(`PASS ${name}`);
  } else {
    console.log(`FAIL ${name} ${extra}`);
  }
}

// Poll-for-condition + timeout (replaces fixed 50ms tick). Returns true when
// cond() is truthy within timeout, false on timeout. Async cond supported.
async function waitFor(cond, { timeout = 2000, interval = 10 } = {}) {
  const deadline = Date.now() + timeout;
  for (;;) {
    let ok = false;
    try {
      ok = await cond();
    } catch {
      ok = false;
    }
    if (ok) return true;
    if (Date.now() >= deadline) return false;
    await new Promise((r) => setTimeout(r, interval));
  }
}

function hasLog(session, substr) {
  return session._logs.some((l) => typeof l.msg === "string" && l.msg.includes(substr));
}
function logsText(session) {
  return JSON.stringify(session._logs.map((l) => l.msg));
}

// Fresh sandbox per story (isolates lastCompactionModel/swap/startModels which
// persist in-process). Pins env before import, restores after. See CONSTRAINT.
const sandboxes = [];
async function createGuard({ env = {}, live = null, mode = "applied" } = {}) {
  const KEYS = ["COMPACTION_GUARD_PROVIDER_ID", "COMPACTION_GUARD_FALLBACK_MODEL"];
  const DB_KEY = "COMPACTION_GUARD_SESSIONS_DB";
  const saved = {};
  for (const k of KEYS) saved[k] = process.env[k];
  for (const k of KEYS) delete process.env[k];
  const dir = mkdtempSync(join(tmpdir(), "guard-test-"));
  sandboxes.push(dir);
  try {
    for (const [k, v] of Object.entries(env)) {
      if (k === DB_KEY) continue; // pinned below, never deleted to a homedir fallback
      if (v === null || v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
    // PIN the sessions DB for the whole story (call-time read): an explicit
    // non-empty env override wins (real-DB stories); otherwise a nonexistent
    // path inside this sandbox. Intentionally NOT restored in finally: the
    // next createGuard re-pins, and restoring ambient could re-expose the
    // developer's real ~/.copilot/data.db to a later bare-live story.
    const dbOverride = env[DB_KEY];
    process.env[DB_KEY] =
      typeof dbOverride === "string" && dbOverride.trim() !== "" ? dbOverride : join(dir, "no-such-sessions.db");
    mkdirSync(join(dir, "node_modules", "@github", "copilot-sdk"), { recursive: true });
    writeFileSync(
      join(dir, "node_modules", "@github", "copilot-sdk", "package.json"),
      JSON.stringify({ name: "mock-sdk", version: "0.0.0", type: "module", exports: { "./extension": "./extension.js" } })
    );
    writeFileSync(join(dir, "node_modules", "@github", "copilot-sdk", "extension.js"), MOCK_SDK);
    copyFileSync(join(extRoot, "extension.mjs"), join(dir, "extension.mjs"));
    const sdkUrl = pathToFileURL(join(dir, "node_modules", "@github", "copilot-sdk", "extension.js")).href;
    const extUrl = pathToFileURL(join(dir, "extension.mjs")).href;
    const { captured } = await import(sdkUrl);
    const extNs = await import(extUrl);
    const session = captured.session;
    const config = captured.config;
    if (live) session._live = { ...live };
    session._mode = mode;
    const status = () => config.tools[0].handler();
    const prune = extNs.pruneStartModels;
    return { dir, session, config, status, extNs, prune };
  } finally {
    for (const k of KEYS) {
      if (saved[k] === undefined) delete process.env[k];
      else process.env[k] = saved[k];
    }
  }
}

try {
  // Mock-contract pins: later tests rely on the mock throwing on setModel and
  // staying hermetic (no DB/homedir). If these fail, other failures are suspect.
  check(
    "mockContract-hermetic-no-db",
    !MOCK_SDK.includes("data.db") && !MOCK_SDK.toLowerCase().includes("homedir"),
    "mock must not touch homedir/DB"
  );

  // ---- 1. verified swap ----
  const g1 = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  const ready0 = g1.session._logs[0];
  check(
    "ready-log-ephemeral",
    !!ready0 && ready0.msg.includes("compaction-guard ready") && !!ready0.options && ready0.options.ephemeral === true,
    JSON.stringify(ready0)
  );
  let threw = false;
  try {
    await g1.session.setModel("x");
  } catch (e) {
    threw = /switchTo|setModel/.test(e.message);
  }
  check("mockContract-setModel-throws", threw === true, "mock setModel must throw");
  g1.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "v1", model: SPARK } });
  g1.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "v1", success: false, error: "boom" } });
  const g1swapped = await waitFor(async () => isSwapped(await g1.status()));
  check("verified-swap-status-swapped", g1swapped === true, await g1.status());
  check(
    "verified-swap-calls-fallback",
    g1.session._switches.length === 1 && g1.session._switches[0].modelId === DEEP,
    JSON.stringify(g1.session._switches)
  );
  check(
    "verified-swap-live-shows-fallback",
    !!g1.session._live && g1.session._live.modelId === DEEP,
    JSON.stringify(g1.session._live)
  );
  check(
    "verified-swap-log-claims-switch",
    hasLog(g1.session, "switched to") && hasLog(g1.session, FALLBACK_SHORT),
    logsText(g1.session)
  );

  // ---- 1b. stale live (switch sent but getCurrent still old) must not record ----
  const gStale = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "stale" });
  gStale.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "s1", model: SPARK } });
  gStale.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "s1", success: false, error: "boom" } });
  const staleLogged = await waitFor(() => hasLog(gStale.session, "did not apply"));
  const staleStatus = await gStale.status();
  check("stale-no-swap-armed", isArmed(staleStatus) && !isSwapped(staleStatus), staleStatus);
  check(
    "stale-honest-log-live-mismatch",
    staleLogged && hasLog(gStale.session, "live model is"),
    logsText(gStale.session)
  );
  check(
    "stale-decision-line",
    /^- last decision: \S+ stand-down \(swap did not apply: live model is c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor \(c54b9653-0828-4c58-9a6f-bc67320cfea8\), not c54b9653-0828-4c58-9a6f-bc67320cfea8\/deepseek-v4\.1-flash\)$/m.test(staleStatus),
    staleStatus
  );
  check(
    "stale-failure-line",
    /^- last failure: \S+ boom$/m.test(staleStatus),
    staleStatus
  );
  // L-01 Story B (never-applies retries): the switch call itself succeeded but
  // post-switch verification saw the origin, so an UNVERIFIED pending swap is
  // recorded (status shows it queued between failures) and the log carries the
  // unverified suffix. The retry below must therefore be a retry-after-
  // unverified-pending: live still origin on the next failure -> switch again.
  check(
    "stale-unverified-swap-queued-line",
    /^- swap queued: deepseek-v4\.1-flash/m.test(staleStatus),
    staleStatus
  );
  check(
    "stale-unverified-log-suffix",
    hasLog(
      gStale.session,
      " Verification unconfirmed — recorded as queued; adopts if the switch applies, retries on the next failure if still on the origin."
    ),
    logsText(gStale.session)
  );
  gStale.session._mode = "applied";
  gStale.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "s2", model: SPARK } });
  gStale.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "s2", success: false, error: "boom2" } });
  const staleRetry = await waitFor(async () => isSwapped(await gStale.status()));
  check(
    "stale-retry-swaps",
    staleRetry && gStale.session._switches.length === 2,
    `${JSON.stringify(gStale.session._switches)} ${await gStale.status()}`
  );

  // ---- 1c. L-01 Story A: unverified switch async-applies -> adopted on next failure ----
  // Switch call succeeds, verify-time live is still the origin (mode "stale"):
  // an unverified pending swap must be recorded. The switch then applies
  // async (live becomes the fallback before the NEXT failure, with no
  // model_change): that failure adopts the pending swap via the live model
  // check (no extra switchTo), and a following success restores the origin.
  const gUnvAdopt = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "stale" });
  gUnvAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "uva1", model: SPARK } });
  gUnvAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "uva1", success: false, error: "boom-unv1" } });
  const uvaDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(swap did not apply: live model is c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor \(c54b9653-0828-4c58-9a6f-bc67320cfea8\), not c54b9653-0828-4c58-9a6f-bc67320cfea8\/deepseek-v4\.1-flash\)$/m.test(await gUnvAdopt.status())
  );
  const uvaSetupStatus = await gUnvAdopt.status();
  check(
    "unverifiedAdopt-setup-decision-line",
    uvaDecided === true &&
      /^- last decision: \S+ stand-down \(swap did not apply: live model is c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor \(c54b9653-0828-4c58-9a6f-bc67320cfea8\), not c54b9653-0828-4c58-9a6f-bc67320cfea8\/deepseek-v4\.1-flash\)$/m.test(uvaSetupStatus),
    uvaSetupStatus
  );
  check(
    "unverifiedAdopt-setup-queued-not-swapped",
    isArmed(uvaSetupStatus) && !isSwapped(uvaSetupStatus) && /^- swap queued: deepseek-v4\.1-flash/m.test(uvaSetupStatus),
    uvaSetupStatus
  );
  check(
    "unverifiedAdopt-setup-log-suffix",
    hasLog(
      gUnvAdopt.session,
      " Verification unconfirmed — recorded as queued; adopts if the switch applies, retries on the next failure if still on the origin."
    ),
    logsText(gUnvAdopt.session)
  );
  check(
    "unverifiedAdopt-setup-one-switch",
    gUnvAdopt.session._switches.length === 1 && gUnvAdopt.session._switches[0].modelId === DEEP,
    JSON.stringify(gUnvAdopt.session._switches)
  );
  gUnvAdopt.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gUnvAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "uva2", model: DEEP } });
  gUnvAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "uva2", success: false, error: "boom-unv2" } });
  const uvaAdopted = await waitFor(async () =>
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(await gUnvAdopt.status())
  );
  const uvaAdoptStatus = await gUnvAdopt.status();
  check(
    "unverifiedAdopt-adopted-decision-line",
    uvaAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(uvaAdoptStatus),
    uvaAdoptStatus
  );
  check("unverifiedAdopt-adopted-swapped", uvaAdopted === true && isSwapped(uvaAdoptStatus), uvaAdoptStatus);
  check("unverifiedAdopt-adopted-no-queued-line", !/^- swap queued:/m.test(uvaAdoptStatus), uvaAdoptStatus);
  check(
    "unverifiedAdopt-no-extra-switch",
    gUnvAdopt.session._switches.length === 1,
    JSON.stringify(gUnvAdopt.session._switches)
  );
  gUnvAdopt.session._mode = "applied";
  gUnvAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "uva3", model: DEEP } });
  gUnvAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "uva3", success: true, model: DEEP } });
  const uvaRestored = await waitFor(async () => {
    const s = await gUnvAdopt.status();
    return isArmed(s) && !isSwapped(s);
  });
  const uvaRestoreStatus = await gUnvAdopt.status();
  check(
    "unverifiedAdopt-restored-armed",
    uvaRestored === true && isArmed(uvaRestoreStatus) && !isSwapped(uvaRestoreStatus),
    uvaRestoreStatus
  );
  check(
    "unverifiedAdopt-restore-second-switch-spark",
    gUnvAdopt.session._switches.length === 2 && gUnvAdopt.session._switches[1].modelId === SPARK,
    JSON.stringify(gUnvAdopt.session._switches)
  );
  check("unverifiedAdopt-restore-log-restored", hasLog(gUnvAdopt.session, "restored"), logsText(gUnvAdopt.session));

  // ---- 2. deferred switch ----
  const gDef = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gDef.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "d1", model: SPARK } });
  gDef.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "d1", success: false, error: "boom" } });
  const defLogged = await waitFor(() => hasLog(gDef.session, "did not apply"));
  const defStatus = await gDef.status();
  check("deferred-no-swap-armed", isArmed(defStatus) && !isSwapped(defStatus), defStatus);
  check(
    "deferred-honest-log",
    defLogged && hasLog(gDef.session, "deferred"),
    logsText(gDef.session)
  );
  check(
    "deferred-decision-line",
    /^- last decision: \S+ stand-down \(swap did not apply: switch deferred \(turn active or change queued\); live model unchanged\)$/m.test(defStatus),
    defStatus
  );
  check(
    "deferred-failure-line",
    /^- last failure: \S+ boom$/m.test(defStatus),
    defStatus
  );
  check(
    "deferred-swap-queued-line",
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(defStatus),
    defStatus
  );
  // Host drains the queued switch: live model becomes DEEP and model_change adopts it (no new switchTo).
  gDef.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gDef.session.emit({ type: "session.model_change", data: { newModel: DEEP, previousModel: SPARK } });
  const defAdopted = await waitFor(async () => isSwapped(await gDef.status()));
  const defAdoptStatus = await gDef.status();
  check("deferred-adopt-modelChange-swapped", defAdopted === true, defAdoptStatus);
  check("deferred-adopt-modelChange-no-queued-line", !/^- swap queued:/m.test(defAdoptStatus), defAdoptStatus);
  check(
    "deferred-adopt-modelChange-decision-line",
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(defAdoptStatus),
    defAdoptStatus
  );
  check(
    "deferred-adopt-modelChange-log",
    hasLog(gDef.session, "deferred switch applied"),
    logsText(gDef.session)
  );
  check(
    "deferred-adopt-modelChange-no-extra-switch",
    gDef.session._switches.length === 1,
    JSON.stringify(gDef.session._switches)
  );
  // Successful compaction on the adopted fallback restores the original model.
  gDef.session._mode = "applied";
  gDef.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "d2", model: DEEP } });
  gDef.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "d2", success: true, model: DEEP } });
  const defRestored = await waitFor(async () => {
    const s = await gDef.status();
    return isArmed(s) && !isSwapped(s);
  });
  const defRestoreStatus = await gDef.status();
  check("deferred-adopt-restored-armed", defRestored === true && isArmed(defRestoreStatus), defRestoreStatus);
  check("deferred-adopt-restored-not-swapped", !isSwapped(defRestoreStatus), defRestoreStatus);
  check(
    "deferred-adopt-restore-second-switch-spark",
    gDef.session._switches.length === 2 && gDef.session._switches[1].modelId === SPARK,
    JSON.stringify(gDef.session._switches)
  );
  check("deferred-adopt-restore-log-restored", hasLog(gDef.session, "restored"), logsText(gDef.session));
  check(
    "deferred-adopt-restore-second-switch-providerId",
    gDef.session._switches[1] && gDef.session._switches[1].providerId === PID,
    JSON.stringify(gDef.session._switches)
  );
  check(
    "deferred-adopt-restore-second-switch-reasoningEffort",
    gDef.session._switches[1] && gDef.session._switches[1].reasoningEffort === "max",
    JSON.stringify(gDef.session._switches)
  );

  // ---- 2a. deferred dedupe: failures while pending do not re-switch / re-log ----
  const gDedupe = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gDedupe.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "d1", model: SPARK } });
  gDedupe.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "d1", success: false, error: "boom" } });
  const dedupeFirstLogged = await waitFor(() => hasLog(gDedupe.session, "did not apply"));
  check("deferredDedupe-first-failure-logged", dedupeFirstLogged === true, logsText(gDedupe.session));
  gDedupe.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "d2", model: SPARK } });
  gDedupe.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "d2", success: false, error: "boom2" } });
  gDedupe.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "d3", model: SPARK } });
  gDedupe.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "d3", success: false, error: "boom3" } });
  const dedupeDecided = await waitFor(async () => {
    const s = await gDedupe.status();
    return (
      /^- last decision: \S+ stand-down \(fallback switch already queued\)$/m.test(s) &&
      /^- last failure: \S+ boom3$/m.test(s)
    );
  });
  const dedupeStatus = await gDedupe.status();
  check(
    "deferredDedupe-one-switch-call",
    gDedupe.session._switches.length === 1,
    JSON.stringify(gDedupe.session._switches)
  );
  check(
    "deferredDedupe-one-did-not-apply-log",
    gDedupe.session._logs.filter((l) => typeof l.msg === "string" && l.msg.includes("did not apply")).length === 1,
    logsText(gDedupe.session)
  );
  check(
    "deferredDedupe-decision-line",
    dedupeDecided === true && /^- last decision: \S+ stand-down \(fallback switch already queued\)$/m.test(dedupeStatus),
    dedupeStatus
  );
  check("deferredDedupe-armed", isArmed(dedupeStatus), dedupeStatus);
  check(
    "deferredDedupe-swap-queued-line",
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(dedupeStatus),
    dedupeStatus
  );
  check(
    "deferredDedupe-did-not-apply-log-count-1",
    gDedupe.session._logs.filter((l) => typeof l.msg === "string" && l.msg.includes("did not apply")).length === 1,
    logsText(gDedupe.session)
  );
  check(
    "deferredDedupe-fallback-switch-already-queued-log-count-0",
    gDedupe.session._logs.filter((l) => typeof l.msg === "string" && l.msg.includes("fallback switch already queued")).length === 0,
    logsText(gDedupe.session)
  );

  // ---- 2b. deferred adoption via live model check on next failure ----
  const gLiveAdopt = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gLiveAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "la1", model: SPARK } });
  gLiveAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "la1", success: false, error: "boom" } });
  const laPendingLogged = await waitFor(() => hasLog(gLiveAdopt.session, "did not apply"));
  check("deferredLiveAdopt-setup-pending-logged", laPendingLogged === true, logsText(gLiveAdopt.session));
  gLiveAdopt.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gLiveAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "la2", model: DEEP } });
  gLiveAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "la2", success: false, error: "boom2" } });
  const laAdopted = await waitFor(async () => isSwapped(await gLiveAdopt.status()));
  const laStatus = await gLiveAdopt.status();
  check("deferredLiveAdopt-swapped", laAdopted === true, laStatus);
  check(
    "deferredLiveAdopt-decision-line",
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(laStatus),
    laStatus
  );
  check(
    "deferredLiveAdopt-no-extra-switch",
    gLiveAdopt.session._switches.length === 1,
    JSON.stringify(gLiveAdopt.session._switches)
  );
  check(
    "deferredLiveAdopt-swapped-line-from-spark",
    /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash;/m.test(laStatus),
    laStatus
  );
  check(
    "deferredLiveAdopt-log",
    hasLog(gLiveAdopt.session, "deferred switch applied"),
    logsText(gLiveAdopt.session)
  );
  // Successful compaction after live adoption restores the original model.
  gLiveAdopt.session._mode = "applied";
  gLiveAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "la3", model: SPARK } });
  gLiveAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "la3", success: true, model: SPARK } });
  const laRestored = await waitFor(async () => {
    const s = await gLiveAdopt.status();
    return isArmed(s) && !isSwapped(s) && gLiveAdopt.session._switches.length === 2;
  });
  const laRestoreStatus = await gLiveAdopt.status();
  check("deferredLiveAdopt-restored-not-swapped", laRestored === true && !isSwapped(laRestoreStatus), laRestoreStatus);
  check(
    "deferredLiveAdopt-restore-second-switch-spark",
    gLiveAdopt.session._switches.length === 2 && gLiveAdopt.session._switches[1].modelId === SPARK,
    JSON.stringify(gLiveAdopt.session._switches)
  );
  check(
    "deferredLiveAdopt-restore-second-switch-providerId",
    gLiveAdopt.session._switches[1] && gLiveAdopt.session._switches[1].providerId === PID,
    JSON.stringify(gLiveAdopt.session._switches)
  );
  check(
    "deferredLiveAdopt-restore-second-switch-reasoningEffort",
    gLiveAdopt.session._switches[1] && gLiveAdopt.session._switches[1].reasoningEffort === "max",
    JSON.stringify(gLiveAdopt.session._switches)
  );

  // ---- 2c. stale pending kept at intervening model_change, then dropped at next failure live-check; normal switch for current model ----
  const gStalePending = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gStalePending.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sp1", model: SPARK } });
  gStalePending.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sp1", success: false, error: "boom" } });
  const spPendingLogged = await waitFor(() => hasLog(gStalePending.session, "did not apply"));
  check("deferredStalePending-setup-pending-logged", spPendingLogged === true, logsText(gStalePending.session));
  const spQueued = await waitFor(async () => /^- swap queued:/m.test(await gStalePending.status()));
  const spQueuedStatus = await gStalePending.status();
  check(
    "deferredStalePending-setup-swap-queued-line",
    spQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(spQueuedStatus),
    spQueuedStatus
  );
  gStalePending.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gStalePending.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  // Non-candidate model_change while pending records the intervening model
  // and KEEPS pendingSwap (no decision/log at this event); the stale pending
  // is dropped only at the next failure/success live-check or TTL (below).
  // Settle marker queued AFTER the intervening change in the same serialized
  // chain: once its decision shows, the intervening handler has run.
  gStalePending.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-sp-keep", success: false, outcomeReason: "settle-marker-sp-keep" },
  });
  const spKeptSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-sp-keep\)$/m.test(await gStalePending.status())
  );
  const spKeptStatus = await gStalePending.status();
  check(
    "deferredStalePending-kept-no-moved-off-decision",
    spKeptSettled === true &&
      /^- last decision: \S+ ignored \(settle-marker-sp-keep\)$/m.test(spKeptStatus) &&
      !/stand-down \(session moved off pending model; pending dropped\)/.test(spKeptStatus) &&
      !hasLog(gStalePending.session, "dropped queued swap"),
    `${spKeptStatus}\n${logsText(gStalePending.session)}`
  );
  check(
    "deferredStalePending-kept-swap-queued-line",
    spKeptSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(spKeptStatus),
    spKeptStatus
  );
  gStalePending.session._mode = "applied";
  gStalePending.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sp2", model: MIMO } });
  gStalePending.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sp2", success: false, error: "boom2" } });
  const spSwapped = await waitFor(async () => isSwapped(await gStalePending.status()));
  const spStatus = await gStalePending.status();
  check("deferredStalePending-swapped", spSwapped === true, spStatus);
  check(
    "deferredStalePending-swapped-line-mimo-from",
    /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/mimo-v2\.6-pro to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(spStatus),
    spStatus
  );
  check(
    "deferredStalePending-second-switch-deepseek",
    gStalePending.session._switches.length === 2 && gStalePending.session._switches[1].modelId === DEEP,
    JSON.stringify(gStalePending.session._switches)
  );
  check("deferredStalePending-no-queued-line", !/^- swap queued:/m.test(spStatus), spStatus);

  // ---- 2d. provider-blind dedupe: live provider changed, pending dropped, no dedupe ----
  const gProviderBlind = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gProviderBlind.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "pb1", model: SPARK } });
  gProviderBlind.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "pb1", success: false, error: "boom" } });
  const pbQueued = await waitFor(async () => /^- swap queued:/m.test(await gProviderBlind.status()));
  const pbSetupStatus = await gProviderBlind.status();
  check(
    "deferredProviderBlindDedupe-setup-swap-queued-line",
    pbQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(pbSetupStatus),
    pbSetupStatus
  );
  gProviderBlind.session._live = { modelId: "other-pid/muse-spark-1.3-contributor", providerId: "other-pid", reasoningEffort: "max" };
  gProviderBlind.session._mode = "applied";
  gProviderBlind.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "pb2", model: "other-pid/muse-spark-1.3-contributor" } });
  gProviderBlind.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "pb2", success: false, error: "boom2" } });
  const pbDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(live provider is other-pid\)$/m.test(await gProviderBlind.status()));
  const pbStatus = await gProviderBlind.status();
  check(
    "deferredProviderBlindDedupe-decision-line",
    pbDecided === true && /^- last decision: \S+ stand-down \(live provider is other-pid\)$/m.test(pbStatus),
    pbStatus
  );
  check(
    "deferredProviderBlindDedupe-one-switch-call",
    gProviderBlind.session._switches.length === 1,
    JSON.stringify(gProviderBlind.session._switches)
  );
  check("deferredProviderBlindDedupe-no-queued-line", !/^- swap queued:/m.test(pbStatus), pbStatus);
  check("deferredProviderBlindDedupe-not-swapped", !isSwapped(pbStatus), pbStatus);

  // ---- 2e. foreign fallback via model_change is not attributable: not adopted, pending dropped ----
  const gForeignAdopt = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gForeignAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nf1", model: SPARK } });
  gForeignAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nf1", success: false, error: "boom" } });
  const nfQueued = await waitFor(async () => /^- swap queued:/m.test(await gForeignAdopt.status()));
  const nfSetupStatus = await gForeignAdopt.status();
  check(
    "deferredForeignFallbackNotAdopted-setup-swap-queued-line",
    nfQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(nfSetupStatus),
    nfSetupStatus
  );
  gForeignAdopt.session._live = { modelId: "evil-pid/deepseek-v4.1-flash", providerId: "evil-pid", reasoningEffort: "max" };
  gForeignAdopt.session.emit({
    type: "session.model_change",
    data: { newModel: "evil-pid/deepseek-v4.1-flash", previousModel: SPARK, previousProviderId: PID, providerId: "evil-pid", source: "sdk" },
  });
  const nfDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(await gForeignAdopt.status()));
  const nfStatus = await gForeignAdopt.status();
  check("deferredForeignFallbackNotAdopted-not-swapped", !isSwapped(nfStatus), nfStatus);
  check("deferredForeignFallbackNotAdopted-no-queued-line", !/^- swap queued:/m.test(nfStatus), nfStatus);
  check(
    "deferredForeignFallbackNotAdopted-decision-line",
    nfDecided === true && /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(nfStatus),
    nfStatus
  );
  check(
    "deferredForeignFallbackNotAdopted-one-switch-call",
    gForeignAdopt.session._switches.length === 1,
    JSON.stringify(gForeignAdopt.session._switches)
  );

  // ---- 2f. user-sourced fallback via model_picker is not attributable: not adopted, pending dropped ----
  const gUserSourced = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gUserSourced.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "uf1", model: SPARK } });
  gUserSourced.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "uf1", success: false, error: "boom" } });
  const ufQueued = await waitFor(async () => /^- swap queued:/m.test(await gUserSourced.status()));
  const ufSetupStatus = await gUserSourced.status();
  check(
    "deferredUserSourcedFallbackNotAdopted-setup-swap-queued-line",
    ufQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ufSetupStatus),
    ufSetupStatus
  );
  gUserSourced.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gUserSourced.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "model_picker" },
  });
  const ufDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(await gUserSourced.status()));
  const ufStatus = await gUserSourced.status();
  check("deferredUserSourcedFallbackNotAdopted-not-swapped", !isSwapped(ufStatus), ufStatus);
  check("deferredUserSourcedFallbackNotAdopted-no-queued-line", !/^- swap queued:/m.test(ufStatus), ufStatus);
  check(
    "deferredUserSourcedFallbackNotAdopted-decision-line",
    ufDecided === true && /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(ufStatus),
    ufStatus
  );
  check(
    "deferredUserSourcedFallbackNotAdopted-one-switch-call",
    gUserSourced.session._switches.length === 1,
    JSON.stringify(gUserSourced.session._switches)
  );

  // ---- 2g. success adopts pending fallback via live check, then restores original ----
  const gSuccessAdopt = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gSuccessAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sa1", model: SPARK } });
  gSuccessAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sa1", success: false, error: "boom" } });
  const saQueued = await waitFor(async () => /^- swap queued:/m.test(await gSuccessAdopt.status()));
  const saSetupStatus = await gSuccessAdopt.status();
  check(
    "deferredSuccessAdoptsAndRestores-setup-swap-queued-line",
    saQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(saSetupStatus),
    saSetupStatus
  );
  gSuccessAdopt.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gSuccessAdopt.session._mode = "applied";
  gSuccessAdopt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sa2", model: DEEP } });
  gSuccessAdopt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sa2", success: true, model: DEEP } });
  const saRestored = await waitFor(async () => {
    const s = await gSuccessAdopt.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gSuccessAdopt.session._switches.length === 2;
  });
  const saStatus = await gSuccessAdopt.status();
  check(
    "deferredSuccessAdoptsAndRestores-two-switch-calls",
    gSuccessAdopt.session._switches.length === 2,
    JSON.stringify(gSuccessAdopt.session._switches)
  );
  check(
    "deferredSuccessAdoptsAndRestores-restore-second-switch-spark",
    gSuccessAdopt.session._switches[1] && gSuccessAdopt.session._switches[1].modelId === SPARK,
    JSON.stringify(gSuccessAdopt.session._switches)
  );
  check(
    "deferredSuccessAdoptsAndRestores-restore-second-switch-providerId",
    gSuccessAdopt.session._switches[1] && gSuccessAdopt.session._switches[1].providerId === PID,
    JSON.stringify(gSuccessAdopt.session._switches)
  );
  check(
    "deferredSuccessAdoptsAndRestores-restore-second-switch-reasoningEffort",
    gSuccessAdopt.session._switches[1] && gSuccessAdopt.session._switches[1].reasoningEffort === "max",
    JSON.stringify(gSuccessAdopt.session._switches)
  );
  check("deferredSuccessAdoptsAndRestores-armed", saRestored === true && isArmed(saStatus), saStatus);
  check("deferredSuccessAdoptsAndRestores-not-swapped", saRestored === true && !isSwapped(saStatus), saStatus);
  check("deferredSuccessAdoptsAndRestores-no-queued-line", !/^- swap queued:/m.test(saStatus), saStatus);
  check("deferredSuccessAdoptsAndRestores-log-restored", hasLog(gSuccessAdopt.session, "restored"), logsText(gSuccessAdopt.session));
  check(
    "deferredSuccessAdoptsAndRestores-decision-line",
    /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(saStatus),
    saStatus
  );

  // ---- 2h. restore drain via model_change clears the retained swap ----
  const gRestoreDrain = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "applied" });
  gRestoreDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rd1", model: SPARK } });
  gRestoreDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rd1", success: false, error: "boom" } });
  const rdSwapped = await waitFor(async () => isSwapped(await gRestoreDrain.status()));
  const rdSetupStatus = await gRestoreDrain.status();
  check("restoreDrainClearsSwap-setup-swapped", rdSwapped === true && isSwapped(rdSetupStatus), rdSetupStatus);
  gRestoreDrain.session._mode = "deferred";
  gRestoreDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rd2", model: DEEP } });
  gRestoreDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rd2", success: true, model: DEEP } });
  const rdRestoreDeferred = await waitFor(async () => {
    const s = await gRestoreDrain.status();
    return hasLog(gRestoreDrain.session, "restoring") && isSwapped(s) && s.includes("last restore failed");
  });
  const rdDeferredStatus = await gRestoreDrain.status();
  check(
    "restoreDrainClearsSwap-setup-restore-deferred-swapped",
    rdRestoreDeferred === true && isSwapped(rdDeferredStatus) && rdDeferredStatus.includes("last restore failed"),
    rdDeferredStatus
  );
  gRestoreDrain.session._live = { modelId: SPARK, providerId: PID, reasoningEffort: "max" };
  gRestoreDrain.session.emit({
    type: "session.model_change",
    data: { newModel: SPARK, previousModel: DEEP, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const rdDrained = await waitFor(async () => /^- last decision: \S+ restored \(muse-spark-1\.3-contributor \(model change\)\)$/m.test(await gRestoreDrain.status()));
  const rdStatus = await gRestoreDrain.status();
  check("restoreDrainClearsSwap-not-swapped", rdDrained === true && !isSwapped(rdStatus), rdStatus);
  check("restoreDrainClearsSwap-armed", rdDrained === true && isArmed(rdStatus), rdStatus);
  check("restoreDrainClearsSwap-no-restore-failed-line", !rdStatus.includes("last restore failed"), rdStatus);
  check(
    "restoreDrainClearsSwap-decision-line",
    rdDrained === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor \(model change\)\)$/m.test(rdStatus),
    rdStatus
  );
  check(
    "restoreDrainClearsSwap-log-restored-with-model-change-applied",
    gRestoreDrain.session._logs.some(
      (l) => typeof l.msg === "string" && l.msg.includes("restored") && l.msg.includes("(model change applied)")
    ),
    logsText(gRestoreDrain.session)
  );
  check("restoreDrainClearsSwap-log-model-change-applied", hasLog(gRestoreDrain.session, "(model change applied)"), logsText(gRestoreDrain.session));

  // ---- 2i. pending swap expiry via prunePendingSwap ----
  const gPendingExpiry = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gPendingExpiry.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "pe1", model: SPARK } });
  gPendingExpiry.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "pe1", success: false, error: "boom" } });
  const peQueued = await waitFor(async () => /^- swap queued:/m.test(await gPendingExpiry.status()));
  const peSetupStatus = await gPendingExpiry.status();
  check(
    "deferredPendingExpiry-setup-swap-queued-line",
    peQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(peSetupStatus),
    peSetupStatus
  );
  const hasPrunePendingSwap = typeof gPendingExpiry.extNs.prunePendingSwap === "function";
  check(
    "deferredPendingExpiry-prune-function-export",
    hasPrunePendingSwap === true,
    `typeof prunePendingSwap: ${typeof gPendingExpiry.extNs.prunePendingSwap}`
  );
  const pePruneNow = hasPrunePendingSwap ? gPendingExpiry.extNs.prunePendingSwap(Date.now()) : null;
  check("deferredPendingExpiry-prune-now-truthy", Boolean(pePruneNow) === true, `prunePendingSwap(now) returned ${pePruneNow}`);
  const peStatusNow = await gPendingExpiry.status();
  check("deferredPendingExpiry-prune-now-queued-still-present", Boolean(pePruneNow) === true && /^- swap queued:/m.test(peStatusNow), peStatusNow);
  const pePruneFuture = hasPrunePendingSwap ? gPendingExpiry.extNs.prunePendingSwap(Date.now() + 24 * 3600 * 1000) : null;
  check("deferredPendingExpiry-prune-future-falsy", Boolean(pePruneFuture) === false, `prunePendingSwap(now + 24h) returned ${pePruneFuture}`);
  const peQueuedGone = await waitFor(async () => !/^- swap queued:/m.test(await gPendingExpiry.status()));
  const peStatusFuture = await gPendingExpiry.status();
  check(
    "deferredPendingExpiry-prune-future-queued-gone",
    Boolean(pePruneFuture) === false && peQueuedGone === true && !/^- swap queued:/m.test(peStatusFuture),
    peStatusFuture
  );
  gPendingExpiry.session._mode = "applied";
  gPendingExpiry.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "pe2", model: SPARK } });
  gPendingExpiry.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "pe2", success: false, error: "boom2" } });
  const peSwapped = await waitFor(async () => isSwapped(await gPendingExpiry.status()));
  check("deferredPendingExpiry-after-expiry-swapped", peSwapped === true, await gPendingExpiry.status());
  check(
    "deferredPendingExpiry-after-expiry-two-switch-calls",
    gPendingExpiry.session._switches.length === 2,
    JSON.stringify(gPendingExpiry.session._switches)
  );

  // ---- 2j. dedupe-path expiry retry: aged pending pruned on dedupe decision, failure retries ----
  const gDedupeExpiry = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gDedupeExpiry.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "dj1", model: SPARK } });
  gDedupeExpiry.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "dj1", success: false, error: "boom" } });
  const djQueued = await waitFor(async () => /^- swap queued:/m.test(await gDedupeExpiry.status()));
  const djSetupStatus = await gDedupeExpiry.status();
  check(
    "deferredDedupePathExpiryRetry-setup-swap-queued-line",
    djQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(djSetupStatus),
    djSetupStatus
  );
  const realNowDj = Date.now;
  Date.now = () => realNowDj() + 16 * 60 * 1000;
  try {
    gDedupeExpiry.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "dj2", model: SPARK } });
    gDedupeExpiry.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "dj2", success: false, error: "boom2" } });
    const djRetried = await waitFor(async () => {
      const s = await gDedupeExpiry.status();
      return gDedupeExpiry.session._switches.length === 2 && /^- last decision: \S+ stand-down \(swap did not apply: switch deferred/m.test(s);
    });
    const djStatus = await gDedupeExpiry.status();
    check(
      "deferredDedupePathExpiryRetry-retry-after-expiry-two-switch-calls",
      djRetried === true && gDedupeExpiry.session._switches.length === 2,
      JSON.stringify(gDedupeExpiry.session._switches)
    );
    check(
      "deferredDedupePathExpiryRetry-decision-line",
      djRetried === true && /^- last decision: \S+ stand-down \(swap did not apply: switch deferred/m.test(djStatus),
      djStatus
    );
  } finally {
    Date.now = realNowDj;
  }

  // ---- 2k. late drain adoption after TTL: aged pending still adopts via model_change ----
  const gLateDrain = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gLateDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ld1", model: SPARK } });
  gLateDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ld1", success: false, error: "boom" } });
  const ldQueued = await waitFor(async () => /^- swap queued:/m.test(await gLateDrain.status()));
  const ldSetupStatus = await gLateDrain.status();
  check(
    "deferredLateDrainAdoptsAfterTtl-setup-swap-queued-line",
    ldQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ldSetupStatus),
    ldSetupStatus
  );
  gLateDrain.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  const realNowLd = Date.now;
  Date.now = () => realNowLd() + 16 * 60 * 1000;
  try {
    gLateDrain.session.emit({
      type: "session.model_change",
      data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
    });
    const ldSwapped = await waitFor(async () => isSwapped(await gLateDrain.status()));
    const ldStatus = await gLateDrain.status();
    check("deferredLateDrainAdoptsAfterTtl-swapped", ldSwapped === true, ldStatus);
    check(
      "deferredLateDrainAdoptsAfterTtl-decision-line",
      /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(ldStatus),
      ldStatus
    );
    check("deferredLateDrainAdoptsAfterTtl-no-queued-line", !/^- swap queued:/m.test(ldStatus), ldStatus);
  } finally {
    Date.now = realNowLd;
  }

  // ---- 2l. unreadable live on model_change candidate keeps pending (no drop) ----
  const gUnreadableLive = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gUnreadableLive.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ul1", model: SPARK } });
  gUnreadableLive.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ul1", success: false, error: "boom" } });
  const ulQueued = await waitFor(async () => /^- swap queued:/m.test(await gUnreadableLive.status()));
  const ulSetupDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(swap did not apply: switch deferred \(turn active or change queued\); live model unchanged\)$/m.test(await gUnreadableLive.status())
  );
  const ulSetupStatus = await gUnreadableLive.status();
  check(
    "deferredUnreadableLiveKeepsPending-setup-swap-queued-line",
    ulQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ulSetupStatus),
    ulSetupStatus
  );
  check(
    "deferredUnreadableLiveKeepsPending-setup-decision-line",
    ulSetupDecided === true &&
      /^- last decision: \S+ stand-down \(swap did not apply: switch deferred \(turn active or change queued\); live model unchanged\)$/m.test(ulSetupStatus),
    ulSetupStatus
  );
  gUnreadableLive.session._live = null;
  gUnreadableLive.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  // Marker settle: chain serialization guarantees the candidate handler ran
  // before this marker's ignored decision is recorded.
  gUnreadableLive.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-l1", success: false, outcomeReason: "settle-marker-l1" },
  });
  const ulMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-l1\)$/m.test(await gUnreadableLive.status())
  );
  const ulStatus = await gUnreadableLive.status();
  check(
    "deferredUnreadableLiveKeepsPending-marker-decision-line",
    ulMarkerSettled === true && /^- last decision: \S+ ignored \(settle-marker-l1\)$/m.test(ulStatus),
    ulStatus
  );
  check(
    "deferredUnreadableLiveKeepsPending-queued-line-still-present",
    ulMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ulStatus),
    ulStatus
  );
  check("deferredUnreadableLiveKeepsPending-not-swapped", !isSwapped(ulStatus), ulStatus);
  check(
    "deferredUnreadableLiveKeepsPending-one-switch-call",
    gUnreadableLive.session._switches.length === 1,
    JSON.stringify(gUnreadableLive.session._switches)
  );
  check(
    "deferredUnreadableLiveKeepsPending-no-without-attributable-log",
    !hasLog(gUnreadableLive.session, "without attributable"),
    logsText(gUnreadableLive.session)
  );
  gUnreadableLive.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gUnreadableLive.session._mode = "applied";
  gUnreadableLive.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ul2", model: DEEP } });
  gUnreadableLive.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ul2", success: true, model: DEEP } });
  const ulRestored = await waitFor(async () => {
    const s = await gUnreadableLive.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gUnreadableLive.session._switches.length === 2;
  });
  const ulRestoreStatus = await gUnreadableLive.status();
  check(
    "deferredUnreadableLiveKeepsPending-adopt-restore-two-switch-calls",
    ulRestored === true && gUnreadableLive.session._switches.length === 2,
    JSON.stringify(gUnreadableLive.session._switches)
  );
  check(
    "deferredUnreadableLiveKeepsPending-restore-second-switch-spark",
    gUnreadableLive.session._switches[1] && gUnreadableLive.session._switches[1].modelId === SPARK,
    JSON.stringify(gUnreadableLive.session._switches)
  );
  check("deferredUnreadableLiveKeepsPending-armed", ulRestored === true && isArmed(ulRestoreStatus), ulRestoreStatus);
  check("deferredUnreadableLiveKeepsPending-restore-no-queued-line", !/^- swap queued:/m.test(ulRestoreStatus), ulRestoreStatus);

  // ---- 2m. unknown future source on model_change candidate keeps pending (not user-sourced) ----
  const gUnknownSource = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gUnknownSource.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "us1", model: SPARK } });
  gUnknownSource.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "us1", success: false, error: "boom" } });
  const usQueued = await waitFor(async () => /^- swap queued:/m.test(await gUnknownSource.status()));
  const usSetupDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(swap did not apply: switch deferred \(turn active or change queued\); live model unchanged\)$/m.test(await gUnknownSource.status())
  );
  const usSetupStatus = await gUnknownSource.status();
  check(
    "deferredUnknownSourceKeepsPending-setup-swap-queued-line",
    usQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(usSetupStatus),
    usSetupStatus
  );
  check(
    "deferredUnknownSourceKeepsPending-setup-decision-line",
    usSetupDecided === true &&
      /^- last decision: \S+ stand-down \(swap did not apply: switch deferred \(turn active or change queued\); live model unchanged\)$/m.test(usSetupStatus),
    usSetupStatus
  );
  gUnknownSource.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gUnknownSource.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "some_future_source" },
  });
  // Marker settle: chain serialization guarantees the candidate handler ran
  // before this marker's ignored decision is recorded.
  gUnknownSource.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-m1", success: false, outcomeReason: "settle-marker-m1" },
  });
  const usMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-m1\)$/m.test(await gUnknownSource.status())
  );
  const usStatus = await gUnknownSource.status();
  check(
    "deferredUnknownSourceKeepsPending-marker-decision-line",
    usMarkerSettled === true && /^- last decision: \S+ ignored \(settle-marker-m1\)$/m.test(usStatus),
    usStatus
  );
  check("deferredUnknownSourceKeepsPending-not-swapped", !isSwapped(usStatus), usStatus);
  check(
    "deferredUnknownSourceKeepsPending-queued-line-still-present",
    usMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(usStatus),
    usStatus
  );
  check(
    "deferredUnknownSourceKeepsPending-one-switch-call",
    gUnknownSource.session._switches.length === 1,
    JSON.stringify(gUnknownSource.session._switches)
  );
  check(
    "deferredUnknownSourceKeepsPending-no-without-attributable-log",
    !hasLog(gUnknownSource.session, "without attributable"),
    logsText(gUnknownSource.session)
  );
  gUnknownSource.session._mode = "applied";
  gUnknownSource.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "us2", model: DEEP } });
  gUnknownSource.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "us2", success: true, model: DEEP } });
  const usRestored = await waitFor(async () => {
    const s = await gUnknownSource.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gUnknownSource.session._switches.length === 2;
  });
  const usRestoreStatus = await gUnknownSource.status();
  check(
    "deferredUnknownSourceKeepsPending-adopt-restore-two-switch-calls",
    usRestored === true && gUnknownSource.session._switches.length === 2,
    JSON.stringify(gUnknownSource.session._switches)
  );
  check(
    "deferredUnknownSourceKeepsPending-restore-second-switch-spark",
    gUnknownSource.session._switches[1] && gUnknownSource.session._switches[1].modelId === SPARK,
    JSON.stringify(gUnknownSource.session._switches)
  );
  check("deferredUnknownSourceKeepsPending-armed", usRestored === true && isArmed(usRestoreStatus), usRestoreStatus);

  // ---- 2n. adoption restores effort captured at failure time, not live fallback effort at adoption ----
  const gEffortCaptured = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gEffortCaptured.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ec1", model: SPARK } });
  gEffortCaptured.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ec1", success: false, error: "boom" } });
  const ecQueued = await waitFor(async () => /^- swap queued:/m.test(await gEffortCaptured.status()));
  const ecSetupStatus = await gEffortCaptured.status();
  check(
    "deferredEffortCapturedAtFailure-setup-swap-queued-line",
    ecQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ecSetupStatus),
    ecSetupStatus
  );
  gEffortCaptured.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "low" };
  gEffortCaptured.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const ecSwapped = await waitFor(async () => isSwapped(await gEffortCaptured.status()));
  check("deferredEffortCapturedAtFailure-swapped", ecSwapped === true, await gEffortCaptured.status());
  gEffortCaptured.session._mode = "applied";
  gEffortCaptured.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ec2", model: DEEP } });
  gEffortCaptured.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ec2", success: true, model: DEEP } });
  const ecRestored = await waitFor(async () => {
    const s = await gEffortCaptured.status();
    return isArmed(s) && !isSwapped(s) && gEffortCaptured.session._switches.length === 2;
  });
  const ecRestoreStatus = await gEffortCaptured.status();
  check(
    "deferredEffortCapturedAtFailure-restored",
    ecRestored === true && isArmed(ecRestoreStatus) && !isSwapped(ecRestoreStatus),
    ecRestoreStatus
  );
  check(
    "deferredEffortCapturedAtFailure-restore-second-switch-reasoningEffort-max",
    gEffortCaptured.session._switches[1] && gEffortCaptured.session._switches[1].reasoningEffort === "max",
    JSON.stringify(gEffortCaptured.session._switches)
  );
  check(
    "deferredEffortCapturedAtFailure-restore-second-switch-spark",
    gEffortCaptured.session._switches[1] && gEffortCaptured.session._switches[1].modelId === SPARK,
    JSON.stringify(gEffortCaptured.session._switches)
  );
  check(
    "deferredEffortCapturedAtFailure-restore-second-switch-providerId",
    gEffortCaptured.session._switches[1] && gEffortCaptured.session._switches[1].providerId === PID,
    JSON.stringify(gEffortCaptured.session._switches)
  );

  // ---- 2o. success-path clear on third model records moved-off stand-down decision ----
  const gSuccessThird = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gSuccessThird.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "st1", model: SPARK } });
  gSuccessThird.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "st1", success: false, error: "boom" } });
  const stQueued = await waitFor(async () => /^- swap queued:/m.test(await gSuccessThird.status()));
  const stSetupStatus = await gSuccessThird.status();
  check(
    "deferredSuccessThirdModelClearsPending-setup-swap-queued-line",
    stQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(stSetupStatus),
    stSetupStatus
  );
  gSuccessThird.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gSuccessThird.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "st2", model: MIMO } });
  gSuccessThird.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "st2", success: true, model: MIMO } });
  const stCleared = await waitFor(async () => {
    const s = await gSuccessThird.status();
    return !/^- swap queued:/m.test(s) && /^- last decision: \S+ stand-down \(session moved off pending model; pending dropped\)$/m.test(s);
  });
  const stStatus = await gSuccessThird.status();
  check("deferredSuccessThirdModelClearsPending-no-queued-line", !/^- swap queued:/m.test(stStatus), stStatus);
  check(
    "deferredSuccessThirdModelClearsPending-decision-line",
    stCleared === true && /^- last decision: \S+ stand-down \(session moved off pending model; pending dropped\)$/m.test(stStatus),
    stStatus
  );
  check(
    "deferredSuccessThirdModelClearsPending-one-switch-call",
    gSuccessThird.session._switches.length === 1,
    JSON.stringify(gSuccessThird.session._switches)
  );
  check("deferredSuccessThirdModelClearsPending-not-swapped", !isSwapped(stStatus), stStatus);

  // ---- 2p. startup-sourced model_change candidate drops pending (non-drain SDK source) ----
  const gStartupSource = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gStartupSource.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "startup1", model: SPARK } });
  gStartupSource.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "startup1", success: false, error: "boom" } });
  const ssQueued = await waitFor(async () => /^- swap queued:/m.test(await gStartupSource.status()));
  const ssSetupStatus = await gStartupSource.status();
  check(
    "startupSourceDropsPending-setup-swap-queued-line",
    ssQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ssSetupStatus),
    ssSetupStatus
  );
  gStartupSource.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gStartupSource.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "startup" },
  });
  const ssDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(await gStartupSource.status()));
  const ssStatus = await gStartupSource.status();
  check(
    "startupSourceDropsPending-decision-line",
    ssDecided === true && /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(ssStatus),
    ssStatus
  );
  check("startupSourceDropsPending-not-swapped", !isSwapped(ssStatus), ssStatus);
  check("startupSourceDropsPending-no-queued-line", !/^- swap queued:/m.test(ssStatus), ssStatus);
  check(
    "startupSourceDropsPending-one-switch-call",
    gStartupSource.session._switches.length === 1,
    JSON.stringify(gStartupSource.session._switches)
  );

  // ---- 2q. automatic-sourced model_change candidate drops pending (not adopted) ----
  const gAutomaticSource = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gAutomaticSource.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "auto1", model: SPARK } });
  gAutomaticSource.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "auto1", success: false, error: "boom" } });
  const auQueued = await waitFor(async () => /^- swap queued:/m.test(await gAutomaticSource.status()));
  const auSetupStatus = await gAutomaticSource.status();
  check(
    "automaticSourceDropsPending-setup-swap-queued-line",
    auQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(auSetupStatus),
    auSetupStatus
  );
  gAutomaticSource.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gAutomaticSource.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "automatic" },
  });
  const auDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(await gAutomaticSource.status()));
  const auStatus = await gAutomaticSource.status();
  check(
    "automaticSourceDropsPending-decision-line",
    auDecided === true && /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(auStatus),
    auStatus
  );
  check("automaticSourceDropsPending-not-swapped", !isSwapped(auStatus), auStatus);
  check("automaticSourceDropsPending-no-queued-line", !/^- swap queued:/m.test(auStatus), auStatus);
  check(
    "automaticSourceDropsPending-one-switch-call",
    gAutomaticSource.session._switches.length === 1,
    JSON.stringify(gAutomaticSource.session._switches)
  );

  // ---- 2r. previous-model mismatch on model_change candidate drops pending ----
  const gPrevMismatch = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gPrevMismatch.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "prev1", model: SPARK } });
  gPrevMismatch.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "prev1", success: false, error: "boom" } });
  const pmQueued = await waitFor(async () => /^- swap queued:/m.test(await gPrevMismatch.status()));
  const pmSetupStatus = await gPrevMismatch.status();
  check(
    "prevMismatchDropsPending-setup-swap-queued-line",
    pmQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(pmSetupStatus),
    pmSetupStatus
  );
  gPrevMismatch.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gPrevMismatch.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: MIMO, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const pmDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(await gPrevMismatch.status()));
  const pmStatus = await gPrevMismatch.status();
  check(
    "prevMismatchDropsPending-decision-line",
    pmDecided === true && /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(pmStatus),
    pmStatus
  );
  check("prevMismatchDropsPending-not-swapped", !isSwapped(pmStatus), pmStatus);
  check("prevMismatchDropsPending-no-queued-line", !/^- swap queued:/m.test(pmStatus), pmStatus);
  check(
    "prevMismatchDropsPending-one-switch-call",
    gPrevMismatch.session._switches.length === 1,
    JSON.stringify(gPrevMismatch.session._switches)
  );

  // ---- 2s. foreign fallback live-check on failure drops pending ----
  const gForeignLiveCheck = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gForeignLiveCheck.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "flc1", model: SPARK } });
  gForeignLiveCheck.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "flc1", success: false, error: "boom" } });
  const flcQueued = await waitFor(async () => /^- swap queued:/m.test(await gForeignLiveCheck.status()));
  const flcSetupStatus = await gForeignLiveCheck.status();
  check(
    "foreignFallbackLiveCheckDropsPending-setup-swap-queued-line",
    flcQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(flcSetupStatus),
    flcSetupStatus
  );
  gForeignLiveCheck.session._live = { modelId: FALLBACK_SHORT, providerId: "evil-pid", reasoningEffort: "max" };
  gForeignLiveCheck.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "flc2", model: FALLBACK_SHORT } });
  gForeignLiveCheck.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "flc2", success: false, error: "boom2" } });
  const flcDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(live fallback model not attributable to pending swap; pending dropped\)$/m.test(await gForeignLiveCheck.status()));
  const flcStatus = await gForeignLiveCheck.status();
  check(
    "foreignFallbackLiveCheckDropsPending-decision-line",
    flcDecided === true && /^- last decision: \S+ stand-down \(live fallback model not attributable to pending swap; pending dropped\)$/m.test(flcStatus),
    flcStatus
  );
  check("foreignFallbackLiveCheckDropsPending-not-swapped", !isSwapped(flcStatus), flcStatus);
  check("foreignFallbackLiveCheckDropsPending-no-queued-line", !/^- swap queued:/m.test(flcStatus), flcStatus);
  check(
    "foreignFallbackLiveCheckDropsPending-one-switch-call",
    gForeignLiveCheck.session._switches.length === 1,
    JSON.stringify(gForeignLiveCheck.session._switches)
  );
  // Fresh (unexpired) pending dropped as unattributable must NOT stash an
  // orphan: stashing is reserved for the expired-queue drop, so no
  // expired-queued line may appear after this drop.
  check(
    "foreignFallbackLiveCheckDropsPending-no-orphan-line",
    !/^- expired queued switch:/m.test(flcStatus),
    flcStatus
  );

  // ---- 2t. aged pending pruned on success while still on origin ----
  const gAgedOrigin = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gAgedOrigin.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ag1", model: SPARK } });
  gAgedOrigin.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ag1", success: false, error: "boom" } });
  const agQueued = await waitFor(async () => /^- swap queued:/m.test(await gAgedOrigin.status()));
  const agSetupStatus = await gAgedOrigin.status();
  check(
    "agedPendingSuccessOnOriginPrunes-setup-swap-queued-line",
    agQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(agSetupStatus),
    agSetupStatus
  );
  const realNowAg = Date.now;
  Date.now = () => realNowAg() + 16 * 60 * 1000;
  try {
    gAgedOrigin.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ag2", model: SPARK } });
    gAgedOrigin.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ag2", success: true, model: SPARK } });
    const agPruned = await waitFor(async () => !/^- swap queued:/m.test(await gAgedOrigin.status()));
    const agExpiredDecided = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gAgedOrigin.status())
    );
    const agStatus = await gAgedOrigin.status();
    check(
      "agedPendingSuccessOnOriginPrunes-no-queued-line",
      agPruned === true && !/^- swap queued:/m.test(agStatus),
      agStatus
    );
    check(
      "agedPendingSuccessOnOriginPrunes-expired-decision-line",
      agExpiredDecided === true &&
        /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(agStatus),
      agStatus
    );
    check(
      "agedPendingSuccessOnOriginPrunes-one-switch-call",
      gAgedOrigin.session._switches.length === 1,
      JSON.stringify(gAgedOrigin.session._switches)
    );
  } finally {
    Date.now = realNowAg;
  }

  // ---- 2u. fresh origin model_change keeps pending; aged origin model_change prunes it ----
  const gFreshOrigin = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gFreshOrigin.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "fo1", model: SPARK } });
  gFreshOrigin.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "fo1", success: false, error: "boom" } });
  const foQueued = await waitFor(async () => /^- swap queued:/m.test(await gFreshOrigin.status()));
  const foSetupStatus = await gFreshOrigin.status();
  check(
    "freshOriginKeepsAgedOriginPrunes-setup-swap-queued-line",
    foQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(foSetupStatus),
    foSetupStatus
  );
  gFreshOrigin.session.emit({
    type: "session.model_change",
    data: { newModel: SPARK, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  gFreshOrigin.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-u1", success: false, outcomeReason: "settle-marker-u1" },
  });
  const foMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-u1\)$/m.test(await gFreshOrigin.status())
  );
  const foFreshStatus = await gFreshOrigin.status();
  check(
    "freshOriginKeepsAgedOriginPrunes-marker-decision-line",
    foMarkerSettled === true && /^- last decision: \S+ ignored \(settle-marker-u1\)$/m.test(foFreshStatus),
    foFreshStatus
  );
  check(
    "freshOriginKeepsAgedOriginPrunes-fresh-queued-line-still-present",
    foMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(foFreshStatus),
    foFreshStatus
  );
  const realNowFo = Date.now;
  Date.now = () => realNowFo() + 16 * 60 * 1000;
  try {
    gFreshOrigin.session.emit({
      type: "session.model_change",
      data: { newModel: SPARK, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
    });
    const foPruned = await waitFor(async () => !/^- swap queued:/m.test(await gFreshOrigin.status()));
    const foStatus = await gFreshOrigin.status();
    check(
      "freshOriginKeepsAgedOriginPrunes-aged-no-queued-line",
      foPruned === true && !/^- swap queued:/m.test(foStatus),
      foStatus
    );
  } finally {
    Date.now = realNowFo;
  }

  // ---- 2v. aged pending adopted at expiry via failure live-check (GATE-1: live is our fallback) ----
  const gAgedFailureLive = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gAgedFailureLive.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "afl1", model: SPARK } });
  gAgedFailureLive.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "afl1", success: false, error: "boom" } });
  const aflQueued = await waitFor(async () => /^- swap queued:/m.test(await gAgedFailureLive.status()));
  const aflSetupStatus = await gAgedFailureLive.status();
  check(
    "agedPendingFailureLiveCheckAdoptsAtExpiry-setup-swap-queued-line",
    aflQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(aflSetupStatus),
    aflSetupStatus
  );
  gAgedFailureLive.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  const realNowAfl = Date.now;
  Date.now = () => realNowAfl() + 16 * 60 * 1000;
  try {
    gAgedFailureLive.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "afl2", model: DEEP } });
    gAgedFailureLive.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "afl2", success: false, error: "boom2" } });
    const aflDecided = await waitFor(async () =>
      /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(await gAgedFailureLive.status())
    );
    const aflDeferredLogLogged = await waitFor(() => hasLog(gAgedFailureLive.session, "deferred switch applied"));
    const aflStatus = await gAgedFailureLive.status();
    check(
      "agedPendingFailureLiveCheckAdoptsAtExpiry-decision-line",
      aflDecided === true &&
        /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(aflStatus),
      aflStatus
    );
    check(
      "agedPendingFailureLiveCheckAdoptsAtExpiry-log-deferred-switch-applied-no-without-managed-swap",
      aflDeferredLogLogged === true &&
        hasLog(gAgedFailureLive.session, "deferred switch applied") &&
        !hasLog(gAgedFailureLive.session, "without a managed swap"),
      logsText(gAgedFailureLive.session)
    );
    check(
      "agedPendingFailureLiveCheckAdoptsAtExpiry-one-switch-call",
      aflDecided === true &&
        gAgedFailureLive.session._switches.length === 1 &&
        gAgedFailureLive.session._switches[0] &&
        gAgedFailureLive.session._switches[0].modelId === DEEP,
      JSON.stringify(gAgedFailureLive.session._switches)
    );
    check(
      "agedPendingFailureLiveCheckAdoptsAtExpiry-swapped-from-origin",
      aflDecided === true &&
        isSwapped(aflStatus) &&
        /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(aflStatus),
      aflStatus
    );
    check(
      "agedPendingFailureLiveCheckAdoptsAtExpiry-no-queued-line",
      aflDecided === true && !/^- swap queued:/m.test(aflStatus),
      aflStatus
    );
  } finally {
    Date.now = realNowAfl;
  }

  // ---- 2w. aged pending adopted at expiry via success live-check, same-event restore (GATE-1: live is our fallback) ----
  const gAgedSuccessLive = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gAgedSuccessLive.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "aw1", model: SPARK } });
  gAgedSuccessLive.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "aw1", success: false, error: "boom" } });
  const awQueued = await waitFor(async () => /^- swap queued:/m.test(await gAgedSuccessLive.status()));
  const awSetupStatus = await gAgedSuccessLive.status();
  check(
    "agedPendingSuccessLiveCheckAdoptsAtExpiry-setup-swap-queued-line",
    awQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(awSetupStatus),
    awSetupStatus
  );
  gAgedSuccessLive.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gAgedSuccessLive.session._mode = "applied";
  const realNowAw = Date.now;
  Date.now = () => realNowAw() + 16 * 60 * 1000;
  try {
    gAgedSuccessLive.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "aw2", model: DEEP } });
    gAgedSuccessLive.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "aw2", success: true, model: DEEP } });
    // Capture the restored decision before the marker below overwrites
    // lastDecision; the pin is asserted gated on the marker settle.
    const awRestoredDecided = await waitFor(async () =>
      /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(await gAgedSuccessLive.status())
    );
    const awRestoredStatus = await gAgedSuccessLive.status();
    gAgedSuccessLive.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-w1", success: false, outcomeReason: "settle-marker-w1" },
    });
    const awMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-w1\)$/m.test(await gAgedSuccessLive.status())
    );
    const awDeferredLogLogged = await waitFor(() => hasLog(gAgedSuccessLive.session, "deferred switch applied"));
    const awRestoredLogLogged = await waitFor(() => hasLog(gAgedSuccessLive.session, "restored muse-spark-1.3-contributor"));
    const awStatus = await gAgedSuccessLive.status();
    check(
      "agedPendingSuccessLiveCheckAdoptsAtExpiry-marker-decision-line",
      awMarkerSettled === true && /^- last decision: \S+ ignored \(settle-marker-w1\)$/m.test(awStatus),
      awStatus
    );
    check(
      "agedPendingSuccessLiveCheckAdoptsAtExpiry-restored-decision-line",
      awMarkerSettled === true &&
        awRestoredDecided === true &&
        /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(awRestoredStatus),
      awRestoredStatus
    );
    check(
      "agedPendingSuccessLiveCheckAdoptsAtExpiry-logs-deferred-applied-restored-no-without-managed-swap",
      awDeferredLogLogged === true &&
        awRestoredLogLogged === true &&
        hasLog(gAgedSuccessLive.session, "deferred switch applied") &&
        hasLog(gAgedSuccessLive.session, "restored muse-spark-1.3-contributor") &&
        !hasLog(gAgedSuccessLive.session, "without a managed swap"),
      logsText(gAgedSuccessLive.session)
    );
    check(
      "agedPendingSuccessLiveCheckAdoptsAtExpiry-two-switch-calls-restore-origin-pid-effort",
      awMarkerSettled === true &&
        gAgedSuccessLive.session._switches.length === 2 &&
        gAgedSuccessLive.session._switches[0] &&
        gAgedSuccessLive.session._switches[0].modelId === DEEP &&
        gAgedSuccessLive.session._switches[1] &&
        gAgedSuccessLive.session._switches[1].modelId === SPARK &&
        gAgedSuccessLive.session._switches[1].providerId === PID &&
        gAgedSuccessLive.session._switches[1].reasoningEffort === "max",
      JSON.stringify(gAgedSuccessLive.session._switches)
    );
    check(
      "agedPendingSuccessLiveCheckAdoptsAtExpiry-armed-not-swapped",
      awMarkerSettled === true && isArmed(awStatus) && !isSwapped(awStatus),
      awStatus
    );
    check(
      "agedPendingSuccessLiveCheckAdoptsAtExpiry-no-queued-line",
      awMarkerSettled === true && !/^- swap queued:/m.test(awStatus),
      awStatus
    );
  } finally {
    Date.now = realNowAw;
  }

  // ---- 2x. swap-retire on model_change is provider-aware: foreign-provider third model (neither our fallback nor swap.from) retires swap ----
  const gSwapRetireForeign = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "applied" });
  gSwapRetireForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sx1", model: SPARK } });
  gSwapRetireForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sx1", success: false, error: "boom" } });
  const sxSwapped = await waitFor(async () => isSwapped(await gSwapRetireForeign.status()));
  const sxSetupStatus = await gSwapRetireForeign.status();
  check(
    "swapRetireForeignProviderRetires-setup-swapped",
    sxSwapped === true && isSwapped(sxSetupStatus),
    sxSetupStatus
  );
  gSwapRetireForeign.session.emit({
    type: "session.model_change",
    data: { newModel: "other-pid/muse-spark-1.3-contributor", previousModel: DEEP, previousProviderId: PID, providerId: "other-pid", source: "sdk" },
  });
  gSwapRetireForeign.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-x", success: false, outcomeReason: "settle-marker-x" },
  });
  const sxMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-x\)$/m.test(await gSwapRetireForeign.status())
  );
  const sxStatus = await gSwapRetireForeign.status();
  check(
    "swapRetireForeignProviderRetires-marker-decision-line",
    sxMarkerSettled === true && /^- last decision: \S+ ignored \(settle-marker-x\)$/m.test(sxStatus),
    sxStatus
  );
  check(
    "swapRetireForeignProviderRetires-armed-not-swapped",
    sxMarkerSettled === true && isArmed(sxStatus) && !isSwapped(sxStatus),
    sxStatus
  );
  // The marker overwrote the visible decision, so a decision-string check
  // here is vacuous; the absence of the restored "(model change applied)"
  // log and the armed (not swapped) state are the durable signals that the
  // foreign-provider third-model change retired the swap without restoring.
  check(
    "swapRetireForeignProviderRetires-no-restored-model-change-decision",
    sxMarkerSettled === true &&
      !hasLog(gSwapRetireForeign.session, "(model change applied)") &&
      isArmed(sxStatus),
    sxStatus
  );

  // ---- 2y. success live-check with foreign fallback drops pending (moved off pending model) ----
  const gSuccessForeignFallback = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gSuccessForeignFallback.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sy1", model: SPARK } });
  gSuccessForeignFallback.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sy1", success: false, error: "boom" } });
  const syQueued = await waitFor(async () => /^- swap queued:/m.test(await gSuccessForeignFallback.status()));
  const sySetupStatus = await gSuccessForeignFallback.status();
  check(
    "successForeignFallbackDropsPending-setup-swap-queued-line",
    syQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(sySetupStatus),
    sySetupStatus
  );
  gSuccessForeignFallback.session._live = { modelId: "evil-pid/deepseek-v4.1-flash", providerId: "evil-pid", reasoningEffort: "max" };
  gSuccessForeignFallback.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sy2", model: EVIL_DEEP } });
  gSuccessForeignFallback.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sy2", success: true, model: EVIL_DEEP } });
  const syDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(session moved off pending model; pending dropped\)$/m.test(await gSuccessForeignFallback.status())
  );
  const syStatus = await gSuccessForeignFallback.status();
  check(
    "successForeignFallbackDropsPending-decision-line",
    syDecided === true && /^- last decision: \S+ stand-down \(session moved off pending model; pending dropped\)$/m.test(syStatus),
    syStatus
  );
  check(
    "successForeignFallbackDropsPending-one-switch-call",
    gSuccessForeignFallback.session._switches.length === 1,
    JSON.stringify(gSuccessForeignFallback.session._switches)
  );
  check("successForeignFallbackDropsPending-no-queued-line", !/^- swap queued:/m.test(syStatus), syStatus);
  check("successForeignFallbackDropsPending-not-swapped", !isSwapped(syStatus), syStatus);

  // ---- 2aa. post-success drain restores immediately (enqueued restore on adoption) ----
  const gPostSuccessDrain = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gPostSuccessDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "aa1", model: SPARK } });
  gPostSuccessDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "aa1", success: false, error: "boom" } });
  const aaQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gPostSuccessDrain.status())
  );
  const aaSetupStatus = await gPostSuccessDrain.status();
  check(
    "postSuccessDrainRestoresImmediately-setup-swap-queued-line",
    aaQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(aaSetupStatus),
    aaSetupStatus
  );
  gPostSuccessDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "aa2", model: SPARK } });
  gPostSuccessDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "aa2", success: true, model: SPARK } });
  gPostSuccessDrain.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-aa", success: false, outcomeReason: "settle-marker-aa" },
  });
  const aaMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-aa\)$/m.test(await gPostSuccessDrain.status())
  );
  const aaAfterSuccessStatus = await gPostSuccessDrain.status();
  check(
    "postSuccessDrainRestoresImmediately-marker-decision-line",
    aaMarkerSettled === true && /^- last decision: \S+ ignored \(settle-marker-aa\)$/m.test(aaAfterSuccessStatus),
    aaAfterSuccessStatus
  );
  check(
    "postSuccessDrainRestoresImmediately-queued-line-still-present-after-success",
    aaMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(aaAfterSuccessStatus),
    aaAfterSuccessStatus
  );
  check(
    "postSuccessDrainRestoresImmediately-one-switch-call-after-success",
    gPostSuccessDrain.session._switches.length === 1,
    JSON.stringify(gPostSuccessDrain.session._switches)
  );
  gPostSuccessDrain.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gPostSuccessDrain.session._mode = "applied";
  gPostSuccessDrain.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  // switches===2 guards the pre-drain armed transient: pending-only state is
  // also armed/not-swapped, so armed alone would pass before adoption runs.
  const aaDrained = await waitFor(async () => {
    const s = await gPostSuccessDrain.status();
    return isArmed(s) && !isSwapped(s) && gPostSuccessDrain.session._switches.length === 2;
  });
  const aaDrainStatus = await gPostSuccessDrain.status();
  check(
    "postSuccessDrainRestoresImmediately-drain-restored-armed-not-swapped",
    aaDrained === true && isArmed(aaDrainStatus) && !isSwapped(aaDrainStatus),
    aaDrainStatus
  );
  check(
    "postSuccessDrainRestoresImmediately-restore-second-switch-spark",
    gPostSuccessDrain.session._switches.length === 2 && gPostSuccessDrain.session._switches[1].modelId === SPARK,
    JSON.stringify(gPostSuccessDrain.session._switches)
  );
  check(
    "postSuccessDrainRestoresImmediately-restore-second-switch-providerId",
    gPostSuccessDrain.session._switches[1] && gPostSuccessDrain.session._switches[1].providerId === PID,
    JSON.stringify(gPostSuccessDrain.session._switches)
  );
  check(
    "postSuccessDrainRestoresImmediately-restore-second-switch-reasoningEffort",
    gPostSuccessDrain.session._switches[1] && gPostSuccessDrain.session._switches[1].reasoningEffort === "max",
    JSON.stringify(gPostSuccessDrain.session._switches)
  );
  check(
    "postSuccessDrainRestoresImmediately-log-deferred-switch-applied",
    hasLog(gPostSuccessDrain.session, "deferred switch applied"),
    logsText(gPostSuccessDrain.session)
  );
  check(
    "postSuccessDrainRestoresImmediately-log-restored",
    hasLog(gPostSuccessDrain.session, "restored"),
    logsText(gPostSuccessDrain.session)
  );

  // ---- 2ac. foreign candidate providerId drops pending even when live still reports our fallback ----
  const gForeignCandidate = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gForeignCandidate.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ac1", model: SPARK } });
  gForeignCandidate.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ac1", success: false, error: "boom" } });
  const acQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gForeignCandidate.status())
  );
  const acSetupStatus = await gForeignCandidate.status();
  check(
    "foreignCandidateEventDropsPending-setup-swap-queued-line",
    acQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(acSetupStatus),
    acSetupStatus
  );
  gForeignCandidate.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gForeignCandidate.session.emit({
    type: "session.model_change",
    data: { newModel: "evil-pid/deepseek-v4.1-flash", previousModel: SPARK, previousProviderId: PID, providerId: "evil-pid", source: "sdk" },
  });
  const acDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(await gForeignCandidate.status())
  );
  const acStatus = await gForeignCandidate.status();
  check(
    "foreignCandidateEventDropsPending-decision-line",
    acDecided === true &&
      /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(acStatus),
    acStatus
  );
  check("foreignCandidateEventDropsPending-not-swapped", !isSwapped(acStatus), acStatus);
  check(
    "foreignCandidateEventDropsPending-one-switch-call",
    gForeignCandidate.session._switches.length === 1,
    JSON.stringify(gForeignCandidate.session._switches)
  );
  check("foreignCandidateEventDropsPending-no-queued-line", !/^- swap queued:/m.test(acStatus), acStatus);

  // ---- 2ad. full-form foreign fallback drain adopts (candidate vs target provider) ----
  const gFullFormFallbackDrain = await createGuard({ env: { COMPACTION_GUARD_FALLBACK_MODEL: FOREIGN_FALLBACK }, live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gFullFormFallbackDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ad1", model: SPARK } });
  gFullFormFallbackDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ad1", success: false, error: "boom" } });
  const ffDrainQueued = await waitFor(async () =>
    /^- swap queued: custom switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gFullFormFallbackDrain.status())
  );
  const ffDrainSetupStatus = await gFullFormFallbackDrain.status();
  check(
    "fullFormFallbackDrainAdopts-setup-swap-queued-line",
    ffDrainQueued === true &&
      /^- swap queued: custom switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ffDrainSetupStatus),
    ffDrainSetupStatus
  );
  gFullFormFallbackDrain.session._live = { modelId: FOREIGN_FALLBACK, providerId: "other-pid", reasoningEffort: "max" };
  gFullFormFallbackDrain.session.emit({
    type: "session.model_change",
    data: { newModel: FOREIGN_FALLBACK, previousModel: SPARK, previousProviderId: PID, providerId: "other-pid", source: "sdk" },
  });
  const ffDrainAdopted = await waitFor(async () =>
    /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to custom; restore on next successful compaction$/m.test(await gFullFormFallbackDrain.status())
  );
  const ffDrainAdoptStatus = await gFullFormFallbackDrain.status();
  check(
    "fullFormFallbackDrainAdopts-swapped-line",
    ffDrainAdopted === true &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to custom; restore on next successful compaction$/m.test(ffDrainAdoptStatus),
    ffDrainAdoptStatus
  );
  check(
    "fullFormFallbackDrainAdopts-decision-line",
    ffDrainAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(ffDrainAdoptStatus),
    ffDrainAdoptStatus
  );
  check(
    "fullFormFallbackDrainAdopts-one-switch-call",
    ffDrainAdopted === true && gFullFormFallbackDrain.session._switches.length === 1,
    JSON.stringify(gFullFormFallbackDrain.session._switches)
  );
  gFullFormFallbackDrain.session._mode = "applied";
  gFullFormFallbackDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ad2", model: FOREIGN_FALLBACK } });
  gFullFormFallbackDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ad2", success: true, model: FOREIGN_FALLBACK } });
  const ffDrainRestored = await waitFor(async () => {
    const s = await gFullFormFallbackDrain.status();
    return isArmed(s) && !isSwapped(s) && gFullFormFallbackDrain.session._switches.length === 2;
  });
  const ffDrainRestoreStatus = await gFullFormFallbackDrain.status();
  check(
    "fullFormFallbackDrainAdopts-restored-armed-not-swapped",
    ffDrainRestored === true && isArmed(ffDrainRestoreStatus) && !isSwapped(ffDrainRestoreStatus),
    ffDrainRestoreStatus
  );
  check(
    "fullFormFallbackDrainAdopts-restore-second-switch-spark",
    ffDrainRestored === true && gFullFormFallbackDrain.session._switches.length === 2 && gFullFormFallbackDrain.session._switches[1].modelId === SPARK,
    JSON.stringify(gFullFormFallbackDrain.session._switches)
  );
  check(
    "fullFormFallbackDrainAdopts-restore-second-switch-providerId",
    ffDrainRestored === true && gFullFormFallbackDrain.session._switches[1] && gFullFormFallbackDrain.session._switches[1].providerId === PID,
    JSON.stringify(gFullFormFallbackDrain.session._switches)
  );

  // ---- 2ae. qualified foreign candidate with no providerId field drops pending ----
  const gForeignQualifiedNoProviderId = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gForeignQualifiedNoProviderId.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ae1", model: SPARK } });
  gForeignQualifiedNoProviderId.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ae1", success: false, error: "boom" } });
  const fqnpQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gForeignQualifiedNoProviderId.status())
  );
  const fqnpSetupStatus = await gForeignQualifiedNoProviderId.status();
  check(
    "foreignQualifiedNoProviderIdDrops-setup-swap-queued-line",
    fqnpQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(fqnpSetupStatus),
    fqnpSetupStatus
  );
  gForeignQualifiedNoProviderId.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gForeignQualifiedNoProviderId.session.emit({
    type: "session.model_change",
    data: { newModel: "evil-pid/deepseek-v4.1-flash", previousModel: SPARK, previousProviderId: PID, source: "sdk" },
  });
  const fqnpDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(await gForeignQualifiedNoProviderId.status())
  );
  const fqnpStatus = await gForeignQualifiedNoProviderId.status();
  check(
    "foreignQualifiedNoProviderIdDrops-decision-line",
    fqnpDecided === true &&
      /^- last decision: \S+ stand-down \(model change not attributable to pending swap; pending dropped\)$/m.test(fqnpStatus),
    fqnpStatus
  );
  check("foreignQualifiedNoProviderIdDrops-not-swapped", !isSwapped(fqnpStatus), fqnpStatus);
  check(
    "foreignQualifiedNoProviderIdDrops-one-switch-call",
    gForeignQualifiedNoProviderId.session._switches.length === 1,
    JSON.stringify(gForeignQualifiedNoProviderId.session._switches)
  );
  check("foreignQualifiedNoProviderIdDrops-no-queued-line", !/^- swap queued:/m.test(fqnpStatus), fqnpStatus);

  // ---- 2af. L-02 FIFO: intervening queued-ahead drain KEEPS pending; later fallback drain adopts ----
  // The host drains queued changes FIFO: a user/model_command change queued
  // ahead of our deferred fallback switch applies FIRST (intervening model).
  // That intervening drain must not drop/strands the pending swap (no
  // stand-down). When our switch then drains (sdk, previousModel = the
  // intervening model), the pending swap is adopted via that intervening
  // model (previousModel == interveningModel, NOT the queued-from origin).
  // Per the approved watchdog decision (iii), a following success then
  // restores the INTERVENING model (MIMO + PID) — not the pre-failure
  // origin SPARK. Same-origin adoption is unchanged; the restore effort
  // stays the origin effort captured at failure.
  const gFifoIntervening = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gFifoIntervening.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "af1", model: SPARK } });
  gFifoIntervening.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "af1", success: false, error: "boom" } });
  const fifoQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gFifoIntervening.status())
  );
  const fifoSetupStatus = await gFifoIntervening.status();
  check(
    "fifoInterveningDrainKeepsPending-setup-swap-queued-line",
    fifoQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(fifoSetupStatus),
    fifoSetupStatus
  );
  // Intervening queued-ahead change drains first (user-sourced).
  gFifoIntervening.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gFifoIntervening.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "model_command" },
  });
  // Settle marker queued AFTER the intervening change in the same serialized
  // chain: once its decision shows, the intervening handler has run.
  gFifoIntervening.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-af-keep", success: false, outcomeReason: "settle-marker-af-keep" },
  });
  const fifoKeepSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-af-keep\)$/m.test(await gFifoIntervening.status())
  );
  const fifoKeptStatus = await gFifoIntervening.status();
  check(
    "fifoInterveningDrainKeepsPending-still-queued",
    fifoKeepSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(fifoKeptStatus) &&
      !isSwapped(fifoKeptStatus),
    fifoKeptStatus
  );
  check(
    "fifoInterveningDrainKeepsPending-no-moved-off-decision",
    fifoKeepSettled === true &&
      /^- last decision: \S+ ignored \(settle-marker-af-keep\)$/m.test(fifoKeptStatus) &&
      !/stand-down \(session moved off/.test(fifoKeptStatus),
    fifoKeptStatus
  );
  check(
    "fifoInterveningDrainKeepsPending-no-dropped-log",
    fifoKeepSettled === true && !hasLog(gFifoIntervening.session, "dropped queued swap"),
    logsText(gFifoIntervening.session)
  );
  check(
    "fifoInterveningDrainKeepsPending-one-switch-call",
    fifoKeepSettled === true && gFifoIntervening.session._switches.length === 1,
    JSON.stringify(gFifoIntervening.session._switches)
  );
  // Our deferred fallback switch drains next: previousModel is the intervening model.
  gFifoIntervening.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gFifoIntervening.session._mode = "applied";
  gFifoIntervening.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: MIMO, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const fifoAdopted = await waitFor(async () =>
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(await gFifoIntervening.status())
  );
  const fifoAdoptStatus = await gFifoIntervening.status();
  check(
    "fifoInterveningDrainKeepsPending-adopted-decision-line",
    fifoAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(fifoAdoptStatus),
    fifoAdoptStatus
  );
  check(
    "fifoInterveningDrainKeepsPending-adopted-swapped",
    fifoAdopted === true && isSwapped(fifoAdoptStatus) && !/^- swap queued:/m.test(fifoAdoptStatus),
    fifoAdoptStatus
  );
  gFifoIntervening.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "af2", model: DEEP } });
  gFifoIntervening.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "af2", success: true, model: DEEP } });
  const fifoRestored = await waitFor(async () => {
    const s = await gFifoIntervening.status();
    return isArmed(s) && !isSwapped(s);
  });
  const fifoRestoreStatus = await gFifoIntervening.status();
  check(
    "fifoInterveningDrainKeepsPending-restored-armed",
    fifoRestored === true && isArmed(fifoRestoreStatus) && !isSwapped(fifoRestoreStatus),
    fifoRestoreStatus
  );
  check(
    "fifoInterveningDrainKeepsPending-restore-second-switch-mimo",
    gFifoIntervening.session._switches.length === 2 && gFifoIntervening.session._switches[1].modelId === MIMO,
    JSON.stringify(gFifoIntervening.session._switches)
  );
  check(
    "fifoInterveningDrainKeepsPending-restore-switch-provider-pid",
    gFifoIntervening.session._switches.length === 2 && gFifoIntervening.session._switches[1].providerId === PID,
    JSON.stringify(gFifoIntervening.session._switches)
  );
  check(
    "fifoInterveningDrainKeepsPending-restored-decision-line",
    fifoRestored === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(fifoRestoreStatus),
    fifoRestoreStatus
  );
  check(
    "fifoInterveningDrainKeepsPending-restore-log-restored",
    hasLog(gFifoIntervening.session, "restored mimo-v2.6-pro"),
    logsText(gFifoIntervening.session)
  );

  // ---- 2af2. R3-1 FIFO: success on the intervening model KEEPS pending ----
  // Deferred pending from SPARK; an intervening queued change drains first
  // (MIMO, pending kept with interveningModel=MIMO); a compaction then
  // SUCCEEDS while live is still MIMO, before our fallback switch drains.
  // That success must treat live==interveningModel as "queue still ahead of
  // us": pending kept + pendingAfterSuccess set — not dropped as moved-off.
  // Our later guard drain (sdk, previousModel=MIMO) then adopts via the
  // intervening model (previousModel == interveningModel, NOT the
  // queued-from origin) and, via pendingAfterSuccess, restores immediately
  // with no extra success event. Per decision (iii) that immediate restore
  // targets the INTERVENING model (MIMO + PID), not the origin SPARK; the
  // restore effort stays the origin effort captured at failure.
  const gR31Success = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gR31Success.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "r31a1", model: SPARK } });
  gR31Success.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "r31a1", success: false, error: "boom-r31a1" } });
  const r31Queued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gR31Success.status())
  );
  const r31SetupStatus = await gR31Success.status();
  check(
    "interveningSuccessKeepsPending-setup-swap-queued-line",
    r31Queued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(r31SetupStatus),
    r31SetupStatus
  );
  check(
    "interveningSuccessKeepsPending-setup-one-switch-call",
    r31Queued === true && gR31Success.session._switches.length === 1,
    JSON.stringify(gR31Success.session._switches)
  );
  // Intervening queued-ahead change drains first (mirror 2af setup).
  gR31Success.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gR31Success.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "model_command" },
  });
  gR31Success.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-r31-keep", success: false, outcomeReason: "settle-marker-r31-keep" },
  });
  const r31InterveningSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-r31-keep\)$/m.test(await gR31Success.status())
  );
  const r31KeptStatus = await gR31Success.status();
  check(
    "interveningSuccessKeepsPending-intervening-still-queued",
    r31InterveningSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(r31KeptStatus) &&
      !isSwapped(r31KeptStatus),
    r31KeptStatus
  );
  check(
    "interveningSuccessKeepsPending-intervening-one-switch-call",
    r31InterveningSettled === true && gR31Success.session._switches.length === 1,
    JSON.stringify(gR31Success.session._switches)
  );
  // Compaction succeeds on the intervening model X while live stays X. A
  // compaction_start settle marker queued after the success is processed
  // only once the success handler has run (serialized chain), and records
  // no decision of its own — so the success decision remains observable
  // in the snapshot taken after it settles.
  gR31Success.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "r31a2", model: MIMO } });
  gR31Success.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "r31a2", success: true, model: MIMO } });
  gR31Success.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "marker-r31-start", model: "r31-settle-start-model" } });
  const r31SuccessSettled = await waitFor(async () =>
    /^- last compaction model seen: r31-settle-start-model$/m.test(await gR31Success.status())
  );
  const r31SuccessStatus = await gR31Success.status();
  check(
    "interveningSuccessKeepsPending-success-queued-line-still-present",
    r31SuccessSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(r31SuccessStatus),
    r31SuccessStatus
  );
  check(
    "interveningSuccessKeepsPending-success-not-swapped",
    r31SuccessSettled === true && !isSwapped(r31SuccessStatus),
    r31SuccessStatus
  );
  check(
    "interveningSuccessKeepsPending-success-decision-not-moved-off",
    r31SuccessSettled === true &&
      !/last decision: \S+ stand-down \(session moved off pending model; pending dropped\)/.test(r31SuccessStatus),
    r31SuccessStatus
  );
  check(
    "interveningSuccessKeepsPending-success-no-dropped-log",
    r31SuccessSettled === true && !hasLog(gR31Success.session, "dropped queued swap"),
    logsText(gR31Success.session)
  );
  check(
    "interveningSuccessKeepsPending-success-no-new-switch",
    r31SuccessSettled === true && gR31Success.session._switches.length === 1,
    JSON.stringify(gR31Success.session._switches)
  );
  // Our deferred fallback switch drains next: previousModel is the
  // intervening model X. Adoption must restore immediately (PAS) — no
  // further success/failure event is emitted in this phase.
  gR31Success.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gR31Success.session._mode = "applied";
  gR31Success.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: MIMO, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const r31Drained = await waitFor(async () => {
    const s = await gR31Success.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gR31Success.session._switches.length === 2;
  });
  const r31FinalStatus = await gR31Success.status();
  check(
    "interveningSuccessKeepsPending-drained-restored-armed-not-swapped",
    r31Drained === true && isArmed(r31FinalStatus) && !isSwapped(r31FinalStatus),
    r31FinalStatus
  );
  check(
    "interveningSuccessKeepsPending-drained-no-queued-line",
    r31Drained === true && !/^- swap queued:/m.test(r31FinalStatus),
    r31FinalStatus
  );
  check(
    "interveningSuccessKeepsPending-drained-restored-decision-line",
    r31Drained === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(r31FinalStatus),
    r31FinalStatus
  );
  check(
    "interveningSuccessKeepsPending-adopted-log-restoring-immediately",
    r31Drained === true && hasLog(gR31Success.session, "restoring mimo-v2.6-pro immediately"),
    logsText(gR31Success.session)
  );
  check(
    "interveningSuccessKeepsPending-restore-two-switch-calls",
    r31Drained === true && gR31Success.session._switches.length === 2,
    JSON.stringify(gR31Success.session._switches)
  );
  check(
    "interveningSuccessKeepsPending-restore-switch-model-mimo",
    r31Drained === true && gR31Success.session._switches[1] && gR31Success.session._switches[1].modelId === MIMO,
    JSON.stringify(gR31Success.session._switches)
  );
  check(
    "interveningSuccessKeepsPending-restore-switch-provider-pid",
    r31Drained === true && gR31Success.session._switches[1] && gR31Success.session._switches[1].providerId === PID,
    JSON.stringify(gR31Success.session._switches)
  );

  // ---- 2af3. FIFO intervening via model_picker: user pick is the restore target ----
  // Mirror of 2af, except the intervening queued-ahead change is the user
  // picking MIMO in the model picker (source "model_picker", previousModel
  // SPARK) after the guard queued its deferred fallback switch from SPARK.
  // The picker drain must keep the pending swap (interveningModel=MIMO);
  // the guard drain (sdk, previousModel=MIMO) then adopts via the
  // intervening model, and per decision (iii) a following success restores
  // MIMO + PID — the user's pick is preserved, not overwritten back to the
  // pre-failure origin SPARK. Restore effort stays the origin effort.
  const gPickerIntervening = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gPickerIntervening.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ip1", model: SPARK } });
  gPickerIntervening.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ip1", success: false, error: "boom-ip1" } });
  const ipQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gPickerIntervening.status())
  );
  const ipSetupStatus = await gPickerIntervening.status();
  check(
    "interveningPickerRestores-setup-swap-queued-line",
    ipQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ipSetupStatus),
    ipSetupStatus
  );
  check(
    "interveningPickerRestores-setup-one-switch-call",
    ipQueued === true && gPickerIntervening.session._switches.length === 1,
    JSON.stringify(gPickerIntervening.session._switches)
  );
  // Intervening change drains first: the user picked MIMO in the picker.
  gPickerIntervening.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gPickerIntervening.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "model_picker" },
  });
  // Settle marker queued AFTER the intervening change in the same serialized
  // chain: once its decision shows, the intervening handler has run.
  gPickerIntervening.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ip-keep", success: false, outcomeReason: "settle-marker-ip-keep" },
  });
  const ipKeepSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ip-keep\)$/m.test(await gPickerIntervening.status())
  );
  const ipKeptStatus = await gPickerIntervening.status();
  check(
    "interveningPickerRestores-still-queued",
    ipKeepSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ipKeptStatus) &&
      !isSwapped(ipKeptStatus),
    ipKeptStatus
  );
  check(
    "interveningPickerRestores-no-moved-off-decision",
    ipKeepSettled === true &&
      /^- last decision: \S+ ignored \(settle-marker-ip-keep\)$/m.test(ipKeptStatus) &&
      !/stand-down \(session moved off/.test(ipKeptStatus),
    ipKeptStatus
  );
  check(
    "interveningPickerRestores-no-dropped-log",
    ipKeepSettled === true && !hasLog(gPickerIntervening.session, "dropped queued swap"),
    logsText(gPickerIntervening.session)
  );
  check(
    "interveningPickerRestores-one-switch-call-after-picker",
    ipKeepSettled === true && gPickerIntervening.session._switches.length === 1,
    JSON.stringify(gPickerIntervening.session._switches)
  );
  // Our deferred fallback switch drains next: previousModel is the
  // intervening (picker-picked) model.
  gPickerIntervening.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gPickerIntervening.session._mode = "applied";
  gPickerIntervening.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: MIMO, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const ipAdopted = await waitFor(async () =>
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(await gPickerIntervening.status())
  );
  const ipAdoptStatus = await gPickerIntervening.status();
  check(
    "interveningPickerRestores-adopted-decision-line",
    ipAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(ipAdoptStatus),
    ipAdoptStatus
  );
  check(
    "interveningPickerRestores-adopted-swapped",
    ipAdopted === true && isSwapped(ipAdoptStatus) && !/^- swap queued:/m.test(ipAdoptStatus),
    ipAdoptStatus
  );
  gPickerIntervening.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ip2", model: DEEP } });
  gPickerIntervening.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ip2", success: true, model: DEEP } });
  const ipRestored = await waitFor(async () => {
    const s = await gPickerIntervening.status();
    return isArmed(s) && !isSwapped(s);
  });
  const ipRestoreStatus = await gPickerIntervening.status();
  check(
    "interveningPickerRestores-restored-armed",
    ipRestored === true && isArmed(ipRestoreStatus) && !isSwapped(ipRestoreStatus),
    ipRestoreStatus
  );
  check(
    "interveningPickerRestores-restore-second-switch-mimo",
    gPickerIntervening.session._switches.length === 2 && gPickerIntervening.session._switches[1].modelId === MIMO,
    JSON.stringify(gPickerIntervening.session._switches)
  );
  check(
    "interveningPickerRestores-restore-switch-provider-pid",
    gPickerIntervening.session._switches.length === 2 && gPickerIntervening.session._switches[1].providerId === PID,
    JSON.stringify(gPickerIntervening.session._switches)
  );
  check(
    "interveningPickerRestores-restored-decision-line",
    ipRestored === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(ipRestoreStatus),
    ipRestoreStatus
  );
  check(
    "interveningPickerRestores-restore-log-restored",
    hasLog(gPickerIntervening.session, "restored mimo-v2.6-pro"),
    logsText(gPickerIntervening.session)
  );

  // ---- 2ag. adoption inside maybeRestore does not enqueue a second restore ----
  const gAdoptInRestore = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gAdoptInRestore.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "agdr1", model: SPARK } });
  gAdoptInRestore.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "agdr1", success: false, error: "boom" } });
  const adrQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gAdoptInRestore.status())
  );
  const adrSetupStatus = await gAdoptInRestore.status();
  check(
    "adoptInRestoreNoDoubleRestore-setup-swap-queued-line",
    adrQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(adrSetupStatus),
    adrSetupStatus
  );
  gAdoptInRestore.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "agdr2", model: SPARK } });
  gAdoptInRestore.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "agdr2", success: true, model: SPARK } });
  gAdoptInRestore.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-agdr1", success: false, outcomeReason: "settle-marker-ag1" },
  });
  const adrMarker1Settled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ag1\)$/m.test(await gAdoptInRestore.status())
  );
  const adrAfterSuccess1Status = await gAdoptInRestore.status();
  check(
    "adoptInRestoreNoDoubleRestore-queued-line-still-present-after-success1",
    adrMarker1Settled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(adrAfterSuccess1Status),
    adrAfterSuccess1Status
  );
  check(
    "adoptInRestoreNoDoubleRestore-one-switch-call-after-success1",
    adrMarker1Settled === true && gAdoptInRestore.session._switches.length === 1,
    JSON.stringify(gAdoptInRestore.session._switches)
  );
  gAdoptInRestore.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gAdoptInRestore.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "agdr3", model: DEEP } });
  gAdoptInRestore.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "agdr3", success: true, model: DEEP } });
  gAdoptInRestore.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-agdr2", success: false, outcomeReason: "settle-marker-ag2" },
  });
  const adrMarker2Settled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ag2\)$/m.test(await gAdoptInRestore.status())
  );
  // A restore enqueued during adoption lands behind the ag2 marker in the
  // FIFO chain; settle once more so the switch count below is observed only
  // after the chain has drained past any such enqueued restore.
  gAdoptInRestore.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-agdr2b", success: false, outcomeReason: "settle-marker-ag2b" },
  });
  const adrMarker2bSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ag2b\)$/m.test(await gAdoptInRestore.status())
  );
  const adrStatus = await gAdoptInRestore.status();
  check(
    "adoptInRestoreNoDoubleRestore-two-switch-calls-exactly",
    adrMarker2Settled === true && adrMarker2bSettled === true && gAdoptInRestore.session._switches.length === 2,
    JSON.stringify(gAdoptInRestore.session._switches)
  );
  check(
    "adoptInRestoreNoDoubleRestore-last-restore-failed-line",
    adrMarker2bSettled === true &&
      /^- last restore failed: switch deferred \(turn active or change queued\); live model unchanged \(will retry on next successful compaction\)$/m.test(adrStatus),
    adrStatus
  );

  // ---- 2ah. successful compaction with unreadable live still marks episode-succeeded ----
  const gUnreadableSuccess = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gUnreadableSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ah1", model: SPARK } });
  gUnreadableSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ah1", success: false, error: "boom" } });
  const unrQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gUnreadableSuccess.status())
  );
  const unrSetupStatus = await gUnreadableSuccess.status();
  check(
    "unreadableSuccessSetsEpisodeSucceeded-setup-swap-queued-line",
    unrQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(unrSetupStatus),
    unrSetupStatus
  );
  gUnreadableSuccess.session._live = null;
  gUnreadableSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ah2", model: SPARK } });
  gUnreadableSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ah2", success: true, model: SPARK } });
  gUnreadableSuccess.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ah", success: false, outcomeReason: "settle-marker-ah" },
  });
  const unrMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ah\)$/m.test(await gUnreadableSuccess.status())
  );
  const unrAfterSuccessStatus = await gUnreadableSuccess.status();
  check(
    "unreadableSuccessSetsEpisodeSucceeded-queued-line-still-present-after-unreadable-success",
    unrMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(unrAfterSuccessStatus),
    unrAfterSuccessStatus
  );
  check(
    "unreadableSuccessSetsEpisodeSucceeded-one-switch-call-after-unreadable-success",
    unrMarkerSettled === true && gUnreadableSuccess.session._switches.length === 1,
    JSON.stringify(gUnreadableSuccess.session._switches)
  );
  gUnreadableSuccess.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gUnreadableSuccess.session._mode = "applied";
  gUnreadableSuccess.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const unrDrained = await waitFor(async () => {
    const s = await gUnreadableSuccess.status();
    return isArmed(s) && !isSwapped(s) && gUnreadableSuccess.session._switches.length === 2;
  });
  const unrDrainStatus = await gUnreadableSuccess.status();
  check(
    "unreadableSuccessSetsEpisodeSucceeded-drain-restored-armed-not-swapped",
    unrDrained === true && isArmed(unrDrainStatus) && !isSwapped(unrDrainStatus),
    unrDrainStatus
  );
  check(
    "unreadableSuccessSetsEpisodeSucceeded-restore-second-switch-spark",
    unrDrained === true && gUnreadableSuccess.session._switches.length === 2 && gUnreadableSuccess.session._switches[1].modelId === SPARK,
    JSON.stringify(gUnreadableSuccess.session._switches)
  );
  check(
    "unreadableSuccessSetsEpisodeSucceeded-restore-second-switch-providerId",
    unrDrained === true && gUnreadableSuccess.session._switches[1] && gUnreadableSuccess.session._switches[1].providerId === PID,
    JSON.stringify(gUnreadableSuccess.session._switches)
  );

  // ---- 2ai. a new compaction failure resets the episode-succeeded flag ----
  const gNewFailureInvalidates = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gNewFailureInvalidates.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nfi1", model: SPARK } });
  gNewFailureInvalidates.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nfi1", success: false, error: "boom" } });
  const nfiQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gNewFailureInvalidates.status())
  );
  const nfiSetupStatus = await gNewFailureInvalidates.status();
  check(
    "newFailureInvalidatesEpisodeSuccess-setup-swap-queued-line",
    nfiQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(nfiSetupStatus),
    nfiSetupStatus
  );
  gNewFailureInvalidates.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nfi2", model: SPARK } });
  gNewFailureInvalidates.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nfi2", success: true, model: SPARK } });
  gNewFailureInvalidates.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-nfi1", success: false, outcomeReason: "settle-marker-ai1" },
  });
  const nfiMarker1Settled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ai1\)$/m.test(await gNewFailureInvalidates.status())
  );
  const nfiAfterSuccessStatus = await gNewFailureInvalidates.status();
  check(
    "newFailureInvalidatesEpisodeSuccess-queued-line-still-present-after-success",
    nfiMarker1Settled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(nfiAfterSuccessStatus),
    nfiAfterSuccessStatus
  );
  check(
    "newFailureInvalidatesEpisodeSuccess-one-switch-call-after-success",
    nfiMarker1Settled === true && gNewFailureInvalidates.session._switches.length === 1,
    JSON.stringify(gNewFailureInvalidates.session._switches)
  );
  gNewFailureInvalidates.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nfi3", model: SPARK } });
  gNewFailureInvalidates.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nfi3", success: false, error: "boom" } });
  gNewFailureInvalidates.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-nfi2", success: false, outcomeReason: "settle-marker-ai2" },
  });
  const nfiMarker2Settled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ai2\)$/m.test(await gNewFailureInvalidates.status())
  );
  const nfiAfterFailureStatus = await gNewFailureInvalidates.status();
  check(
    "newFailureInvalidatesEpisodeSuccess-queued-line-still-present-after-new-failure",
    nfiMarker2Settled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(nfiAfterFailureStatus),
    nfiAfterFailureStatus
  );
  check(
    "newFailureInvalidatesEpisodeSuccess-one-switch-call-after-new-failure",
    nfiMarker2Settled === true && gNewFailureInvalidates.session._switches.length === 1,
    JSON.stringify(gNewFailureInvalidates.session._switches)
  );
  gNewFailureInvalidates.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gNewFailureInvalidates.session._mode = "applied";
  gNewFailureInvalidates.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  gNewFailureInvalidates.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-nfi3", success: false, outcomeReason: "settle-marker-ai3" },
  });
  const nfiMarker3Settled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ai3\)$/m.test(await gNewFailureInvalidates.status())
  );
  // As in 2ag, a restore enqueued during adoption lands behind the ai3
  // marker in the FIFO chain; settle once more so the final state below is
  // observed only after any such immediate restore has drained.
  gNewFailureInvalidates.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-nfi3b", success: false, outcomeReason: "settle-marker-ai3b" },
  });
  const nfiMarker3bSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ai3b\)$/m.test(await gNewFailureInvalidates.status())
  );
  const nfiStatus = await gNewFailureInvalidates.status();
  check(
    "newFailureInvalidatesEpisodeSuccess-swapped-line-present-after-drain",
    nfiMarker3Settled === true && nfiMarker3bSettled === true &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(nfiStatus),
    nfiStatus
  );
  check(
    "newFailureInvalidatesEpisodeSuccess-one-switch-call-after-drain",
    nfiMarker3Settled === true && nfiMarker3bSettled === true && gNewFailureInvalidates.session._switches.length === 1,
    JSON.stringify(gNewFailureInvalidates.session._switches)
  );

  // ---- 2aj. burst failure after drain adoption cancels the enqueued restore ----
  const gBurstFailureCancel = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gBurstFailureCancel.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "aj1", model: SPARK } });
  gBurstFailureCancel.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "aj1", success: false, error: "boom" } });
  const ajQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gBurstFailureCancel.status())
  );
  const ajSetupStatus = await gBurstFailureCancel.status();
  check(
    "burstFailureCancelsEnqueuedRestore-setup-swap-queued-line",
    ajQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ajSetupStatus),
    ajSetupStatus
  );
  check(
    "burstFailureCancelsEnqueuedRestore-setup-one-switch-call",
    ajQueued === true && gBurstFailureCancel.session._switches.length === 1,
    JSON.stringify(gBurstFailureCancel.session._switches)
  );
  gBurstFailureCancel.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "aj2", model: SPARK } });
  gBurstFailureCancel.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "aj2", success: true, model: SPARK } });
  gBurstFailureCancel.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-aj1", success: false, outcomeReason: "settle-marker-aj1" },
  });
  const ajMarker1Settled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-aj1\)$/m.test(await gBurstFailureCancel.status())
  );
  const ajAfterSuccessStatus = await gBurstFailureCancel.status();
  check(
    "burstFailureCancelsEnqueuedRestore-queued-line-still-present-after-success",
    ajMarker1Settled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ajAfterSuccessStatus),
    ajAfterSuccessStatus
  );
  check(
    "burstFailureCancelsEnqueuedRestore-one-switch-call-after-success",
    ajMarker1Settled === true && gBurstFailureCancel.session._switches.length === 1,
    JSON.stringify(gBurstFailureCancel.session._switches)
  );
  gBurstFailureCancel.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gBurstFailureCancel.session._mode = "applied";
  // Burst: no awaits between emits, so the failure is handled after the
  // drain adoption but before its enqueued restore runs. That failure must
  // invalidate the enqueued restore (episode generation): the swap stays
  // active and no restore switch or restored log may follow.
  gBurstFailureCancel.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  gBurstFailureCancel.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "aj3", model: DEEP } });
  gBurstFailureCancel.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "aj3", success: false, error: "burst-boom", model: DEEP } });
  gBurstFailureCancel.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-aj2", success: false, outcomeReason: "settle-marker-aj2" },
  });
  await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-aj2\)$/m.test(await gBurstFailureCancel.status())
  );
  // As in 2ag/2ai, a restore enqueued during adoption lands behind the aj2
  // marker in the FIFO chain; settle once more so the final state below is
  // observed only after any such enqueued restore has drained (or no-opped).
  // The aj2 settle result is deliberately not gated on in the checks below:
  // an enqueued restore running right behind aj2 can overwrite its decision
  // before the next poll observes it, so aj2b is the drain proof (cf. the
  // 2ag last-restore-failed check, gated on its second settle only).
  gBurstFailureCancel.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-aj2b", success: false, outcomeReason: "settle-marker-aj2b" },
  });
  const ajMarker2bSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-aj2b\)$/m.test(await gBurstFailureCancel.status())
  );
  const ajFinalStatus = await gBurstFailureCancel.status();
  check(
    "burstFailureCancelsEnqueuedRestore-swapped-line-present-after-burst-failure",
    ajMarker2bSettled === true &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(ajFinalStatus),
    ajFinalStatus
  );
  check(
    "burstFailureCancelsEnqueuedRestore-one-switch-call-after-burst-failure",
    ajMarker2bSettled === true && gBurstFailureCancel.session._switches.length === 1,
    JSON.stringify(gBurstFailureCancel.session._switches)
  );
  check(
    "burstFailureCancelsEnqueuedRestore-no-restored-log-after-burst-failure",
    ajMarker2bSettled === true && !hasLog(gBurstFailureCancel.session, "compaction succeeded — restored"),
    logsText(gBurstFailureCancel.session)
  );

  // ---- 2ak. burst success after drain adoption cancels the enqueued restore ----
  const gBurstSuccessCancel = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gBurstSuccessCancel.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ak1", model: SPARK } });
  gBurstSuccessCancel.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ak1", success: false, error: "boom" } });
  const akQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gBurstSuccessCancel.status())
  );
  const akSetupStatus = await gBurstSuccessCancel.status();
  check(
    "burstSuccessCancelsEnqueuedRestore-setup-swap-queued-line",
    akQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(akSetupStatus),
    akSetupStatus
  );
  check(
    "burstSuccessCancelsEnqueuedRestore-setup-one-switch-call",
    akQueued === true && gBurstSuccessCancel.session._switches.length === 1,
    JSON.stringify(gBurstSuccessCancel.session._switches)
  );
  gBurstSuccessCancel.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ak2", model: SPARK } });
  gBurstSuccessCancel.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ak2", success: true, model: SPARK } });
  gBurstSuccessCancel.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ak1", success: false, outcomeReason: "settle-marker-ak1" },
  });
  const akMarker1Settled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ak1\)$/m.test(await gBurstSuccessCancel.status())
  );
  const akAfterSuccessStatus = await gBurstSuccessCancel.status();
  check(
    "burstSuccessCancelsEnqueuedRestore-queued-line-still-present-after-success",
    akMarker1Settled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(akAfterSuccessStatus),
    akAfterSuccessStatus
  );
  check(
    "burstSuccessCancelsEnqueuedRestore-one-switch-call-after-success",
    akMarker1Settled === true && gBurstSuccessCancel.session._switches.length === 1,
    JSON.stringify(gBurstSuccessCancel.session._switches)
  );
  gBurstSuccessCancel.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  // _mode stays "deferred": the burst success's own restore attempt defers,
  // and the enqueued restore must no-op instead of retrying it a second time.
  // Burst: no awaits between emits, so the success is handled after the
  // drain adoption but before its enqueued restore runs.
  gBurstSuccessCancel.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  gBurstSuccessCancel.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ak3", model: DEEP } });
  gBurstSuccessCancel.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ak3", success: true, model: DEEP } });
  gBurstSuccessCancel.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ak2", success: false, outcomeReason: "settle-marker-ak2" },
  });
  await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ak2\)$/m.test(await gBurstSuccessCancel.status())
  );
  // As in 2ag/2ai, a restore enqueued during adoption lands behind the ak2
  // marker in the FIFO chain; settle once more so the switch count below is
  // observed only after any such enqueued restore has drained (or no-opped).
  // The ak2 settle result is deliberately not gated on in the checks below:
  // an enqueued restore running right behind ak2 can overwrite its decision
  // before the next poll observes it, so ak2b is the drain proof (cf. the
  // 2ag last-restore-failed check, gated on its second settle only).
  gBurstSuccessCancel.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ak2b", success: false, outcomeReason: "settle-marker-ak2b" },
  });
  const akMarker2bSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ak2b\)$/m.test(await gBurstSuccessCancel.status())
  );
  const akFinalStatus = await gBurstSuccessCancel.status();
  check(
    "burstSuccessCancelsEnqueuedRestore-swapped-line-present-after-burst-success",
    akMarker2bSettled === true &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(akFinalStatus),
    akFinalStatus
  );
  check(
    "burstSuccessCancelsEnqueuedRestore-two-switch-calls-after-burst-success",
    akMarker2bSettled === true && gBurstSuccessCancel.session._switches.length === 2,
    JSON.stringify(gBurstSuccessCancel.session._switches)
  );
  check(
    "burstSuccessCancelsEnqueuedRestore-last-restore-failed-line",
    akMarker2bSettled === true &&
      /^- last restore failed: switch deferred \(turn active or change queued\); live model unchanged \(will retry on next successful compaction\)$/m.test(akFinalStatus),
    akFinalStatus
  );

  // ---- 2al. restore guard: bare fallback short from a foreign provider is not our fallback ----
  const gRestoreGuardForeign = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "applied" });
  gRestoreGuardForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "al1", model: SPARK } });
  gRestoreGuardForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "al1", success: false, error: "boom" } });
  const rgSetupSwapped = await waitFor(async () =>
    /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(await gRestoreGuardForeign.status())
  );
  const rgSetupStatus = await gRestoreGuardForeign.status();
  check(
    "restoreGuardForeignFallbackStandsDown-setup-swapped-line",
    rgSetupSwapped === true &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(rgSetupStatus),
    rgSetupStatus
  );
  check(
    "restoreGuardForeignFallbackStandsDown-setup-one-switch-call",
    rgSetupSwapped === true && gRestoreGuardForeign.session._switches.length === 1,
    JSON.stringify(gRestoreGuardForeign.session._switches)
  );
  gRestoreGuardForeign.session._live = { modelId: FALLBACK_SHORT, providerId: "evil-pid", reasoningEffort: "max" };
  gRestoreGuardForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "al2", model: FALLBACK_SHORT } });
  gRestoreGuardForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "al2", success: true, model: FALLBACK_SHORT } });
  const rgDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(expected fallback but live model is deepseek-v4\.1-flash\)$/m.test(await gRestoreGuardForeign.status())
  );
  const rgArmed = await waitFor(async () => {
    const s = await gRestoreGuardForeign.status();
    return isArmed(s) && !isSwapped(s);
  });
  const rgFinalStatus = await gRestoreGuardForeign.status();
  check(
    "restoreGuardForeignFallbackStandsDown-decision-line",
    rgDecided === true && /^- last decision: \S+ stand-down \(expected fallback but live model is deepseek-v4\.1-flash\)$/m.test(rgFinalStatus),
    rgFinalStatus
  );
  check(
    "restoreGuardForeignFallbackStandsDown-one-switch-call",
    gRestoreGuardForeign.session._switches.length === 1,
    JSON.stringify(gRestoreGuardForeign.session._switches)
  );
  check(
    "restoreGuardForeignFallbackStandsDown-armed-not-swapped",
    rgArmed === true && isArmed(rgFinalStatus) && !isSwapped(rgFinalStatus),
    rgFinalStatus
  );

  // ---- 2am. swap-active check: bare fallback short from a foreign provider retires the swap on failure ----
  const gSwapActiveForeign = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "applied" });
  gSwapActiveForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "am1", model: SPARK } });
  gSwapActiveForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "am1", success: false, error: "boom" } });
  const sfSetupSwapped = await waitFor(async () =>
    /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(await gSwapActiveForeign.status())
  );
  const sfSetupStatus = await gSwapActiveForeign.status();
  check(
    "swapActiveForeignFallbackRetiresOnFailure-setup-swapped-line",
    sfSetupSwapped === true &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(sfSetupStatus),
    sfSetupStatus
  );
  check(
    "swapActiveForeignFallbackRetiresOnFailure-setup-one-switch-call",
    sfSetupSwapped === true && gSwapActiveForeign.session._switches.length === 1,
    JSON.stringify(gSwapActiveForeign.session._switches)
  );
  gSwapActiveForeign.session._live = { modelId: FALLBACK_SHORT, providerId: "evil-pid", reasoningEffort: "max" };
  gSwapActiveForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "am2", model: FALLBACK_SHORT } });
  gSwapActiveForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "am2", success: false, error: "boom2", model: FALLBACK_SHORT } });
  const sfDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(fallback-short model belongs to another provider\)$/m.test(await gSwapActiveForeign.status())
  );
  const sfArmed = await waitFor(async () => {
    const s = await gSwapActiveForeign.status();
    return isArmed(s) && !isSwapped(s);
  });
  const sfFinalStatus = await gSwapActiveForeign.status();
  check(
    "swapActiveForeignFallbackRetiresOnFailure-decision-line",
    sfDecided === true && /^- last decision: \S+ stand-down \(fallback-short model belongs to another provider\)$/m.test(sfFinalStatus),
    sfFinalStatus
  );
  check(
    "swapActiveForeignFallbackRetiresOnFailure-one-switch-call",
    gSwapActiveForeign.session._switches.length === 1,
    JSON.stringify(gSwapActiveForeign.session._switches)
  );
  check(
    "swapActiveForeignFallbackRetiresOnFailure-armed-not-swapped",
    sfArmed === true && isArmed(sfFinalStatus) && !isSwapped(sfFinalStatus),
    sfFinalStatus
  );

  // ---- 3. confirmation_required ----
  const gConf = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "confirmation" });
  gConf.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "c1", model: SPARK } });
  gConf.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "c1", success: false, error: "boom" } });
  const confLogged = await waitFor(() => hasLog(gConf.session, "did not apply"));
  const confStatus = await gConf.status();
  check("confirmation-no-swap-armed", isArmed(confStatus) && !isSwapped(confStatus), confStatus);
  check(
    "confirmation-honest-log",
    confLogged && hasLog(gConf.session, "confirmation"),
    logsText(gConf.session)
  );
  check(
    "confirmation-decision-line",
    /^- last decision: \S+ stand-down \(swap did not apply: switch needs confirmation \(model-switch compaction preflight\)\)$/m.test(confStatus),
    confStatus
  );
  check(
    "confirmation-failure-line",
    /^- last failure: \S+ boom$/m.test(confStatus),
    confStatus
  );
  gConf.session._mode = "applied";
  gConf.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "c2", model: SPARK } });
  gConf.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "c2", success: false, error: "boom2" } });
  const confRetry = await waitFor(async () => isSwapped(await gConf.status()));
  check(
    "confirmation-retry-second-switch",
    confRetry && gConf.session._switches.length === 2,
    `${JSON.stringify(gConf.session._switches)} ${await gConf.status()}`
  );

  // ---- reject mode (programmable mock path) ----
  const gRej = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "reject" });
  gRej.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "r1", model: SPARK } });
  gRej.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "r1", success: false, error: "boom" } });
  const rejLogged = await waitFor(() => hasLog(gRej.session, "did not apply"));
  const rejStatus = await gRej.status();
  check(
    "rejected-no-swap-honest",
    rejLogged && hasLog(gRej.session, "switch rejected") && isArmed(rejStatus) && !isSwapped(rejStatus),
    `${logsText(gRej.session)} ${rejStatus}`
  );
  check(
    "rejected-decision-line",
    /^- last decision: \S+ stand-down \(swap did not apply: switch rejected: switch rejected by host\)$/m.test(rejStatus),
    rejStatus
  );
  check(
    "rejected-failure-line",
    /^- last failure: \S+ boom$/m.test(rejStatus),
    rejStatus
  );
  gRej.session._mode = "applied";
  gRej.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "r2", model: SPARK } });
  gRej.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "r2", success: false, error: "boom2" } });
  const rejRetry = await waitFor(async () => isSwapped(await gRej.status()));
  check(
    "rejected-retry-swaps",
    rejRetry && gRej.session._switches.length === 2,
    `${JSON.stringify(gRej.session._switches)} ${await gRej.status()}`
  );

  // ---- 4. restore carries ORIGINAL effort ----
  const gRes = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rs1", model: SPARK } });
  gRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rs1", success: false, error: "boom" } });
  const resSetup = await waitFor(async () => isSwapped(await gRes.status()));
  check("restore-setup-swapped", resSetup === true, await gRes.status());
  gRes.session._live.reasoningEffort = "low";
  gRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rs2", model: DEEP } });
  gRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rs2", success: true, model: DEEP } });
  const resArmed = await waitFor(async () => {
    const s = await gRes.status();
    return isArmed(s) && !isSwapped(s);
  });
  check("restore-clears-armed", resArmed === true, await gRes.status());
  check(
    "restore-switch-model-original",
    gRes.session._switches.length === 2 && gRes.session._switches[1].modelId === SPARK,
    JSON.stringify(gRes.session._switches)
  );
  check(
    "restore-switch-effort-original",
    gRes.session._switches[1] && gRes.session._switches[1].reasoningEffort === "max",
    JSON.stringify(gRes.session._switches)
  );
  check(
    "restore-switch-provider-managed",
    gRes.session._switches[1] && gRes.session._switches[1].providerId === PID,
    JSON.stringify(gRes.session._switches)
  );
  check("restore-log-restored", hasLog(gRes.session, "restored") && hasLog(gRes.session, SPARK_SHORT), logsText(gRes.session));
  const resStatus = await gRes.status();
  check(
    "restore-decision-line",
    /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(resStatus),
    resStatus
  );

  // ---- 5. unknown event + live-on-fallback restores (live-gated) ----
  const gUnk = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gUnk.session.emit({ type: "session.compaction_complete", data: { success: false, error: "boom" } });
  const unkSetup = await waitFor(async () => isSwapped(await gUnk.status()));
  check("unknown-setup-swapped", unkSetup === true, await gUnk.status());
  gUnk.session.emit({ type: "session.compaction_complete", data: { success: true } });
  const unkRestored = await waitFor(async () => {
    const s = await gUnk.status();
    return isArmed(s) && !isSwapped(s);
  });
  check(
    "unknown-restores-on-fallback",
    unkRestored && gUnk.session._switches.length === 2 && gUnk.session._switches[1].modelId === SPARK,
    `${JSON.stringify(gUnk.session._switches)} ${await gUnk.status()}`
  );
  check("unknown-log-restored", hasLog(gUnk.session, "restored"), logsText(gUnk.session));

  // ---- 6. restore failure (deferred) retains, retry clears ----
  const gRF = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gRF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rf1", model: SPARK } });
  gRF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rf1", success: false, error: "boom" } });
  const rfSetup = await waitFor(async () => isSwapped(await gRF.status()));
  check("restoreFail-setup-swapped", rfSetup === true, await gRF.status());
  gRF.session._mode = "deferred";
  gRF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rf2", model: DEEP } });
  gRF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rf2", success: true, model: DEEP } });
  const rfLogged = await waitFor(() => hasLog(gRF.session, "did not apply"));
  const rfStatus = await gRF.status();
  check(
    "restoreFail-retained-with-error",
    isSwapped(rfStatus) && rfStatus.includes("last restore failed"),
    rfStatus
  );
  check("restoreFail-honest-log", rfLogged && hasLog(gRF.session, "will retry"), logsText(gRF.session));
  check(
    "restoreFail-decision-line",
    /^- last decision: \S+ restore-deferred \(restore did not apply: switch deferred \(turn active or change queued\); live model unchanged\)$/m.test(rfStatus),
    rfStatus
  );
  gRF.session._mode = "applied";
  gRF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rf3", model: DEEP } });
  gRF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rf3", success: true, model: DEEP } });
  const rfCleared = await waitFor(async () => {
    const s = await gRF.status();
    return isArmed(s) && !isSwapped(s) && !s.includes("last restore failed");
  });
  check(
    "restoreFail-retry-clears",
    rfCleared && gRF.session._switches.length === 3,
    `${JSON.stringify(gRF.session._switches)} ${await gRF.status()}`
  );

  // ---- 7. live-on-fallback + foreign event restores (live-gated, replaces stand-down) ----
  const gFS = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gFS.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "fs1", model: SPARK } });
  gFS.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "fs1", success: false, error: "boom" } });
  const fsSetup = await waitFor(async () => isSwapped(await gFS.status()));
  check("foreignSuccess-setup-swapped", fsSetup === true, await gFS.status());
  gFS.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "fs2", success: true, model: MIMO } });
  const fsArmed = await waitFor(async () => {
    const s = await gFS.status();
    return isArmed(s) && !isSwapped(s);
  });
  check(
    "foreignSuccess-restores-original",
    fsArmed && gFS.session._switches.length === 2 && gFS.session._switches[1].modelId === SPARK,
    `${JSON.stringify(gFS.session._switches)} ${await gFS.status()}`
  );
  check(
    "foreignSuccess-log-restored",
    hasLog(gFS.session, "restored"),
    logsText(gFS.session)
  );

  // ---- 8a. foreign failure: no switch ----
  const gFF = await createGuard({ live: { modelId: FOREIGN, providerId: "openai", reasoningEffort: "max" } });
  gFF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ff1", model: FOREIGN } });
  gFF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ff1", success: false, error: "x" } });
  const ffDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(live provider is openai\)$/m.test(await gFF.status()));
  // Timeout unavoidable: proving a negative (no switch) requires waiting; the decision wait above proves the handler ran.
  const ffAppeared = await waitFor(() => gFF.session._switches.length > 0, { timeout: 1000 });
  const ffStatus = await gFF.status();
  check(
    "foreign-failure-no-switch",
    ffDecided === true && ffAppeared === false && gFF.session._switches.length === 0 && isArmed(ffStatus) && !isSwapped(ffStatus),
    `${JSON.stringify(gFF.session._switches)} ${ffStatus}`
  );
  check(
    "foreign-failure-decision-line",
    /^- last decision: \S+ stand-down \(live provider is openai\)$/m.test(ffStatus),
    ffStatus
  );
  check(
    "foreign-failure-failure-line",
    /^- last failure: \S+ x$/m.test(ffStatus),
    ffStatus
  );

  // ---- 8b. already-on-fallback failure: no switch ----
  const gOF = await createGuard({ live: { modelId: DEEP, providerId: PID, reasoningEffort: "max" } });
  gOF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "of1", model: DEEP } });
  gOF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "of1", success: false, error: "boom" } });
  const ofDecided = await waitFor(async () => /^- last decision: \S+ no-op \(already on the fallback\)$/m.test(await gOF.status()));
  // Timeout unavoidable: proving a negative (no switch) requires waiting; the decision wait above proves the handler ran.
  const ofAppeared = await waitFor(() => gOF.session._switches.length > 0, { timeout: 1000 });
  const ofStatus = await gOF.status();
  check(
    "on-fallback-failure-no-switch",
    ofDecided === true && ofAppeared === false && gOF.session._switches.length === 0 && isArmed(ofStatus) && !isSwapped(ofStatus),
    `${JSON.stringify(gOF.session._switches)} ${ofStatus}`
  );
  check(
    "on-fallback-decision-line",
    /^- last decision: \S+ no-op \(already on the fallback\)$/m.test(ofStatus),
    ofStatus
  );
  check(
    "on-fallback-failure-line",
    /^- last failure: \S+ boom$/m.test(ofStatus),
    ofStatus
  );

  // ---- 8c. no-double-switch while swap active ----
  const gND = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gND.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nd1", model: SPARK } });
  gND.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nd1", success: false, error: "boom" } });
  const ndSetup = await waitFor(async () => isSwapped(await gND.status()));
  check("noDouble-setup-swapped", ndSetup === true && gND.session._switches.length === 1, await gND.status());
  gND.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nd2", model: DEEP } });
  gND.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nd2", success: false, error: "boom2" } });
  const ndSecondDecided = await waitFor(async () => /^- last decision: \S+ no-op \(swap already active\)$/m.test(await gND.status()));
  // Timeout unavoidable: proving a negative (no second switch) requires waiting; the decision wait above proves the handler ran.
  const ndSecond = await waitFor(() => gND.session._switches.length > 1, { timeout: 1000 });
  const ndSecondStatus = await gND.status();
  check("noDouble-no-second-switch", ndSecondDecided === true && ndSecond === false && gND.session._switches.length === 1, `${JSON.stringify(gND.session._switches)} ${ndSecondStatus}`);
  check(
    "noDouble-second-decision-line",
    /^- last decision: \S+ no-op \(swap already active\)$/m.test(ndSecondStatus),
    ndSecondStatus
  );
  check(
    "noDouble-second-failure-line",
    /^- last failure: \S+ boom2$/m.test(ndSecondStatus),
    ndSecondStatus
  );
  // L-03 stale-swap retire fall-through: live moved back to the ORIGIN
  // unobserved while the swap was active. A failure on the origin must retire
  // the stale swap AND serve the current failure (switchTo the fallback
  // again, status SWAPPED from the origin) -- not stand down with no reswap.
  // The unique "swapped ... boom3" decision gates the wait (status was
  // already SWAPPED before this failure, so isSwapped alone would be stale).
  gND.session._live = { modelId: SPARK, providerId: PID, reasoningEffort: "max" };
  gND.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nd3", model: SPARK } });
  gND.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nd3", success: false, error: "boom3" } });
  const ndThirdDecided = await waitFor(async () => /^- last decision: \S+ swapped \(via rpc-attributed; boom3\)$/m.test(await gND.status()));
  const ndThirdStatus = await gND.status();
  check(
    "staleSwapFallThrough-live-reset-swaps",
    ndThirdDecided === true && gND.session._switches.length === 2 && gND.session._switches[1].modelId === DEEP && isSwapped(ndThirdStatus),
    `${JSON.stringify(gND.session._switches)} ${ndThirdStatus}`
  );
  check(
    "staleSwapFallThrough-decision-line",
    ndThirdDecided === true && /^- last decision: \S+ swapped \(via rpc-attributed; boom3\)$/m.test(ndThirdStatus),
    ndThirdStatus
  );
  check(
    "staleSwapFallThrough-swapped-line-from-origin",
    /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(ndThirdStatus),
    ndThirdStatus
  );
  check(
    "staleSwapFallThrough-third-failure-line",
    /^- last failure: \S+ boom3$/m.test(ndThirdStatus),
    ndThirdStatus
  );

  // ---- 9. subagent events ignored ----
  const gSub = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gSub.session.emit({ type: "session.compaction_start", agentId: "sub1", data: { compactionAttemptId: "s1", model: SPARK } });
  gSub.session.emit({ type: "session.compaction_complete", agentId: "sub1", data: { compactionAttemptId: "s1", success: false, error: "boom", model: SPARK } });
  const subDecided = await waitFor(async () => /^- last decision: \S+ ignored \(subagent compaction\)$/m.test(await gSub.status()));
  // Timeout unavoidable: proving a negative (no switch) requires waiting; the decision wait above proves the handler ran.
  const subSwitched = await waitFor(() => gSub.session._switches.length > 0, { timeout: 1000 });
  const subEarlyStatus = await gSub.status();
  check("subagent-failure-no-switch", subDecided === true && subSwitched === false && gSub.session._switches.length === 0, `${JSON.stringify(gSub.session._switches)} ${subEarlyStatus}`);
  check("subagent-no-state-change", subEarlyStatus.includes("no compaction observed yet"), subEarlyStatus);
  check(
    "subagent-failure-decision-line",
    /^- last decision: \S+ ignored \(subagent compaction\)$/m.test(subEarlyStatus),
    subEarlyStatus
  );
  check(
    "subagent-failure-no-failure-line",
    !/^- last failure:/m.test(subEarlyStatus),
    subEarlyStatus
  );
  gSub.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "real1", model: SPARK } });
  gSub.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "real1", success: false, error: "boom" } });
  const subSetup = await waitFor(async () => isSwapped(await gSub.status()));
  check("subagent-setup-swapped", subSetup === true, await gSub.status());
  gSub.session.emit({ type: "session.compaction_complete", agentId: "sub2", data: { success: true, model: DEEP } });
  const subIgnored = await waitFor(async () => /^- last decision: \S+ ignored \(subagent compaction\)$/m.test(await gSub.status()));
  // Timeout unavoidable: proving a negative (no restore switch) requires waiting; the decision wait above proves the handler ran.
  const subRestore = await waitFor(() => gSub.session._switches.length > 1, { timeout: 1000 });
  const subLateStatus = await gSub.status();
  check(
    "subagent-success-ignored",
    subIgnored === true && subRestore === false && gSub.session._switches.length === 1 && isSwapped(subLateStatus),
    `${JSON.stringify(gSub.session._switches)} ${subLateStatus}`
  );
  check(
    "subagent-success-decision-line",
    /^- last decision: \S+ ignored \(subagent compaction\)$/m.test(subLateStatus),
    subLateStatus
  );

  // ---- 10. error hook: /compaction/i + in-flight ----
  const gHook = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  await gHook.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "Compaction failed badly" });
  const hookNoStartDecided = await waitFor(async () => /^- last decision: \S+ ignored \(no compaction attempt in flight\)$/m.test(await gHook.status()));
  // Timeout unavoidable: proving a negative (no switch) requires waiting; the decision wait above proves the handler ran.
  const hookNoStart = await waitFor(() => gHook.session._switches.length > 0, { timeout: 1000 });
  const hookNoStartStatus = await gHook.status();
  check("hook-no-start-no-switch", hookNoStartDecided === true && hookNoStart === false && gHook.session._switches.length === 0, `${JSON.stringify(gHook.session._switches)} ${hookNoStartStatus}`);
  check(
    "hook-no-start-decision-line",
    /^- last decision: \S+ ignored \(no compaction attempt in flight\)$/m.test(hookNoStartStatus),
    hookNoStartStatus
  );
  check(
    "hook-no-start-no-failure-line",
    !/^- last failure:/m.test(hookNoStartStatus),
    hookNoStartStatus
  );
  gHook.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "h1", model: SPARK } });
  const hookInflight = await waitFor(async () => (await gHook.status()).includes(SPARK));
  check("hook-setup-inflight", hookInflight === true, await gHook.status());
  const hookCompactBeforeStatus = await gHook.status();
  const hookCompactBeforeAt = /^- last decision: (\S+) /m.exec(hookCompactBeforeStatus)?.[1] ?? null;
  await gHook.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "payload too compact" });
  // Timeout truly unavoidable here: the hook early-returns before the compaction-mention gate and records
  // nothing (no decision, no failure), so there is no status line to gate on; the wait proves no switch.
  const hookCompact = await waitFor(() => gHook.session._switches.length > 0, { timeout: 1000 });
  const hookCompactStatus = await gHook.status();
  check("hook-compact-no-switch", hookCompact === false && gHook.session._switches.length === 0, `${JSON.stringify(gHook.session._switches)} ${logsText(gHook.session)} ${hookCompactStatus}`);
  const hookCompactAfterAt = /^- last decision: (\S+) /m.exec(hookCompactStatus)?.[1] ?? null;
  check(
    "hook-compact-records-nothing",
    hookCompactBeforeAt !== null &&
      hookCompactAfterAt === hookCompactBeforeAt &&
      /^- last decision: \S+ ignored \(no compaction attempt in flight\)$/m.test(hookCompactStatus) &&
      !/^- last failure:/m.test(hookCompactStatus),
    `${hookCompactBeforeAt} -> ${hookCompactAfterAt} ${hookCompactStatus}`
  );
  await gHook.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "Compaction failed badly" });
  const hookSwitched = await waitFor(async () => isSwapped(await gHook.status()));
  const hookSwappedStatus = await gHook.status();
  check(
    "hook-with-both-switches",
    hookSwitched && gHook.session._switches.length === 1 && gHook.session._switches[0].modelId === DEEP,
    `${JSON.stringify(gHook.session._switches)} ${hookSwappedStatus}`
  );
  check(
    "hook-with-both-decision-line",
    /^- last decision: \S+ swapped \(via rpc-attributed; model-call error mentioning compaction\)$/m.test(hookSwappedStatus),
    hookSwappedStatus
  );
  check(
    "hook-with-both-failure-line",
    /^- last failure: \S+ Compaction failed badly$/m.test(hookSwappedStatus),
    hookSwappedStatus
  );

  // ---- 11. env forms ----
  const FULL = "other-pid-123/custom-model-x";
  const gFull = await createGuard({ env: { COMPACTION_GUARD_FALLBACK_MODEL: FULL } });
  const stFull = await gFull.status();
  check("env-full-form-used-as-is", stFull.includes("- fallback model: other-pid-123/custom-model-x"), stFull);
  const gShort = await createGuard({ env: { COMPACTION_GUARD_FALLBACK_MODEL: "my-short-model" } });
  const stShort = await gShort.status();
  check("env-short-form-qualified", stShort.includes("- fallback model: c54b9653-0828-4c58-9a6f-bc67320cfea8/my-short-model"), stShort);
  const gCustom = await createGuard({ env: { COMPACTION_GUARD_PROVIDER_ID: "custom-pid-999", COMPACTION_GUARD_FALLBACK_MODEL: "shorty" } });
  const stCustom = await gCustom.status();
  check("env-custom-provider-short-qualified", stCustom.includes("- fallback model: custom-pid-999/shorty"), stCustom);

  // ---- 12. serialization: two back-to-back failures -> exactly one switch ----
  const gSer = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  const p1 = gSer.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ser1", success: false, error: "boom1", model: SPARK } });
  const p2 = gSer.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ser2", success: false, error: "boom2", model: SPARK } });
  await Promise.all([Promise.resolve(p1), Promise.resolve(p2)]);
  const serSwapped = await waitFor(async () => isSwapped(await gSer.status()));
  const serSecond = await waitFor(() => gSer.session._switches.length > 1, { timeout: 1000 });
  check(
    "serialization-single-switch",
    serSwapped && serSecond === false && gSer.session._switches.length === 1,
    `${JSON.stringify(gSer.session._switches)} ${await gSer.status()}`
  );

  // ---- R2a. foreign fallback (other-pid/custom) verifies against target ----
  const gFFB = await createGuard({ env: { COMPACTION_GUARD_FALLBACK_MODEL: FOREIGN_FALLBACK }, live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gFFB.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ffb1", model: SPARK } });
  gFFB.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ffb1", success: false, error: "boom" } });
  const ffbSwapped = await waitFor(async () => isSwapped(await gFFB.status()));
  check(
    "foreignFallback-failure-swapped",
    ffbSwapped && gFFB.session._switches.length === 1 && gFFB.session._switches[0].modelId === FOREIGN_FALLBACK,
    `${JSON.stringify(gFFB.session._switches)} ${await gFFB.status()}`
  );
  check(
    "foreignFallback-live-shows-foreign",
    !!gFFB.session._live && gFFB.session._live.modelId === FOREIGN_FALLBACK && gFFB.session._live.providerId === "other-pid",
    JSON.stringify(gFFB.session._live)
  );
  gFFB.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ffb2", model: FOREIGN_FALLBACK } });
  gFFB.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ffb2", success: true, model: FOREIGN_FALLBACK } });
  const ffbRestored = await waitFor(async () => {
    const s = await gFFB.status();
    return isArmed(s) && !isSwapped(s);
  });
  check(
    "foreignFallback-restore-original",
    ffbRestored && gFFB.session._switches.length === 2 && gFFB.session._switches[1].modelId === SPARK,
    `${JSON.stringify(gFFB.session._switches)} ${await gFFB.status()}`
  );
  check(
    "foreignFallback-restore-provider-managed",
    gFFB.session._switches[1] && gFFB.session._switches[1].providerId === PID,
    JSON.stringify(gFFB.session._switches)
  );

  // ---- R2b. live evil same-short must NOT count as fallback (live-gated exact) ----
  const gEvil = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gEvil.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ev1", model: SPARK } });
  gEvil.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ev1", success: false, error: "boom" } });
  const evilSetup = await waitFor(async () => isSwapped(await gEvil.status()));
  check("evilFallback-setup-swapped", evilSetup === true, await gEvil.status());
  gEvil.session._live = { modelId: EVIL_DEEP, providerId: "evil-pid", reasoningEffort: "max" };
  gEvil.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ev2", success: true, model: DEEP } });
  const evilArmed = await waitFor(async () => {
    const s = await gEvil.status();
    return isArmed(s) && !isSwapped(s);
  });
  const evilNoSecond = await waitFor(() => gEvil.session._switches.length > 1, { timeout: 1000 });
  check(
    "evilLive-stands-down-no-restore",
    evilArmed && evilNoSecond === false && gEvil.session._switches.length === 1,
    `${JSON.stringify(gEvil.session._switches)} ${await gEvil.status()}`
  );
  check(
    "evilLive-log-expected-vs-live",
    hasLog(gEvil.session, "expected to still be on") && hasLog(gEvil.session, FALLBACK_SHORT) && hasLog(gEvil.session, EVIL_DEEP),
    logsText(gEvil.session)
  );
  const evilStatus = await gEvil.status();
  check(
    "evilLive-decision-line",
    /^- last decision: \S+ stand-down \(expected fallback but live model is evil-pid\/deepseek-v4\.1-flash\)$/m.test(evilStatus),
    evilStatus
  );

  // ---- R2c. empty event + live-on-fallback restores (live-gated) ----
  const gEmpty = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gEmpty.session.emit({ type: "session.compaction_complete", data: { success: false, error: "boom" } });
  const emptySetup = await waitFor(async () => isSwapped(await gEmpty.status()));
  check("emptySuccess-setup-swapped", emptySetup === true, await gEmpty.status());
  gEmpty.session.emit({ type: "session.compaction_complete", data: { success: true, model: "" } });
  const emptyRestored = await waitFor(async () => {
    const s = await gEmpty.status();
    return isArmed(s) && !isSwapped(s);
  });
  check(
    "emptySuccess-restores-on-fallback",
    emptyRestored && gEmpty.session._switches.length === 2 && gEmpty.session._switches[1].modelId === SPARK,
    `${JSON.stringify(gEmpty.session._switches)} ${await gEmpty.status()}`
  );
  check("emptySuccess-log-restored", hasLog(gEmpty.session, "restored"), logsText(gEmpty.session));

  // ---- R2d. blind: unreadable live must not switch ----
  const gBlindT = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gBlindT.session._getCurrentThrows = true;
  gBlindT.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bt1", model: SPARK } });
  gBlindT.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bt1", success: false, error: "boom" } });
  const blindTLogged = await waitFor(() => hasLog(gBlindT.session, "not switching blind"));
  const blindTSwitched = await waitFor(() => gBlindT.session._switches.length > 0, { timeout: 1000 });
  const blindTStatus = await gBlindT.status();
  check(
    "blindThrow-no-switch-blind-log",
    blindTLogged && blindTSwitched === false && gBlindT.session._switches.length === 0 && isArmed(blindTStatus) && !isSwapped(blindTStatus),
    `${JSON.stringify(gBlindT.session._switches)} ${logsText(gBlindT.session)} ${blindTStatus}`
  );
  check(
    "blindThrow-decision-line",
    /^- last decision: \S+ stand-down \(live model unreadable\)$/m.test(blindTStatus),
    blindTStatus
  );
  check(
    "blindThrow-failure-line",
    /^- last failure: \S+ boom$/m.test(blindTStatus),
    blindTStatus
  );
  gBlindT.session._getCurrentThrows = false;
  gBlindT.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bt2", model: SPARK } });
  gBlindT.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bt2", success: false, error: "boom2" } });
  const blindTRetry = await waitFor(async () => isSwapped(await gBlindT.status()));
  check(
    "blindThrow-retry-swaps",
    blindTRetry && gBlindT.session._switches.length === 1,
    `${JSON.stringify(gBlindT.session._switches)} ${await gBlindT.status()}`
  );
  const gBlindN = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gBlindN.session._live = null;
  gBlindN.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bn1", model: SPARK } });
  gBlindN.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bn1", success: false, error: "boom" } });
  const blindNLogged = await waitFor(() => hasLog(gBlindN.session, "not switching blind"));
  const blindNSwitched = await waitFor(() => gBlindN.session._switches.length > 0, { timeout: 1000 });
  const blindNStatus = await gBlindN.status();
  check(
    "blindNull-no-switch-blind-log",
    blindNLogged && blindNSwitched === false && gBlindN.session._switches.length === 0 && isArmed(blindNStatus) && !isSwapped(blindNStatus),
    `${JSON.stringify(gBlindN.session._switches)} ${logsText(gBlindN.session)} ${blindNStatus}`
  );
  check(
    "blindNull-decision-line",
    /^- last decision: \S+ stand-down \(live model unreadable\)$/m.test(blindNStatus),
    blindNStatus
  );
  check(
    "blindNull-failure-line",
    /^- last failure: \S+ boom$/m.test(blindNStatus),
    blindNStatus
  );
  gBlindN.session._live = { modelId: SPARK, providerId: PID, reasoningEffort: "max" };
  gBlindN.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bn2", model: SPARK } });
  gBlindN.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bn2", success: false, error: "boom2" } });
  const blindNRetry = await waitFor(async () => isSwapped(await gBlindN.status()));
  check(
    "blindNull-retry-swaps",
    blindNRetry && gBlindN.session._switches.length === 1,
    `${JSON.stringify(gBlindN.session._switches)} ${await gBlindN.status()}`
  );

  // ---- R2e. whitespace env falls back to defaults ----
  const gWSF = await createGuard({ env: { COMPACTION_GUARD_FALLBACK_MODEL: "   " } });
  const stWSF = await gWSF.status();
  check("env-whitespace-fallback-default", stWSF.includes("- fallback model: c54b9653-0828-4c58-9a6f-bc67320cfea8/deepseek-v4.1-flash"), stWSF);
  const gWSP = await createGuard({ env: { COMPACTION_GUARD_PROVIDER_ID: "   ", COMPACTION_GUARD_FALLBACK_MODEL: "my-short-model" } });
  const stWSP = await gWSP.status();
  check("env-whitespace-provider-default", stWSP.includes("- fallback model: c54b9653-0828-4c58-9a6f-bc67320cfea8/my-short-model"), stWSP);
  const gWSB = await createGuard({ env: { COMPACTION_GUARD_PROVIDER_ID: "   ", COMPACTION_GUARD_FALLBACK_MODEL: "   " } });
  const stWSB = await gWSB.status();
  check("env-whitespace-both-default", stWSB.includes("- fallback model: c54b9653-0828-4c58-9a6f-bc67320cfea8/deepseek-v4.1-flash"), stWSB);

  // ---- R2f. prune stale attempts (via sandbox extension namespace) ----
  const gPruneFresh = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  const freshSize = gPruneFresh.prune();
  check("prune-fresh-returns-zero", freshSize === 0, `prune()=${freshSize}`);
  gPruneFresh.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "pr1", model: SPARK } });
  const prInflight = await waitFor(async () => (await gPruneFresh.status()).includes(SPARK));
  const recentSize = gPruneFresh.prune();
  check("prune-recent-unchanged", prInflight && recentSize === 1, `prune()=${recentSize} ${await gPruneFresh.status()}`);
  const futureSize = gPruneFresh.prune(Date.now() + 960000);
  check("prune-future-drops-to-zero", futureSize === 0, `prune(future)=${futureSize}`);
  await gPruneFresh.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "Compaction failed badly" });
  const pruneHookSwitched = await waitFor(() => gPruneFresh.session._switches.length > 0, { timeout: 1000 });
  check(
    "prune-disarms-hook",
    pruneHookSwitched === false && gPruneFresh.session._switches.length === 0,
    JSON.stringify(gPruneFresh.session._switches)
  );

  // ---- R3a. unattributed qualified live must match provider prefix ----
  const gUnattrWrong = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "evil-unattributed" });
  gUnattrWrong.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "uw1", model: SPARK } });
  gUnattrWrong.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "uw1", success: false, error: "boom" } });
  const uwLogged = await waitFor(() => hasLog(gUnattrWrong.session, "did not apply"));
  const uwStatus = await gUnattrWrong.status();
  check(
    "unattributedWrong-no-swap-armed",
    isArmed(uwStatus) && !isSwapped(uwStatus) && gUnattrWrong.session._switches.length === 1,
    `${JSON.stringify(gUnattrWrong.session._switches)} ${uwStatus}`
  );
  check(
    "unattributedWrong-honest-log",
    uwLogged && hasLog(gUnattrWrong.session, "live model is") && hasLog(gUnattrWrong.session, "(unattributed)") && hasLog(gUnattrWrong.session, EVIL_DEEP),
    logsText(gUnattrWrong.session)
  );
  gUnattrWrong.session._mode = "applied";
  gUnattrWrong.session._live = { modelId: SPARK, providerId: PID, reasoningEffort: "max" };
  gUnattrWrong.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "uw2", model: SPARK } });
  gUnattrWrong.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "uw2", success: false, error: "boom2" } });
  const uwRetry = await waitFor(async () => isSwapped(await gUnattrWrong.status()));
  check(
    "unattributedWrong-retry-swaps",
    uwRetry && gUnattrWrong.session._switches.length === 2,
    `${JSON.stringify(gUnattrWrong.session._switches)} ${await gUnattrWrong.status()}`
  );
  const gUnattrMatch = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "matching-unattributed" });
  gUnattrMatch.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "um1", model: SPARK } });
  gUnattrMatch.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "um1", success: false, error: "boom" } });
  const umSwapped = await waitFor(async () => isSwapped(await gUnattrMatch.status()));
  check(
    "unattributedMatching-verifies-swapped",
    umSwapped && gUnattrMatch.session._switches.length === 1 && gUnattrMatch.session._switches[0].modelId === DEEP,
    `${JSON.stringify(gUnattrMatch.session._switches)} ${await gUnattrMatch.status()}`
  );
  check(
    "unattributedMatching-live-unattributed",
    !!gUnattrMatch.session._live && gUnattrMatch.session._live.modelId === DEEP && !gUnattrMatch.session._live.providerId,
    JSON.stringify(gUnattrMatch.session._live)
  );

  // ---- Blind-a. managed other-pid restore pins other-pid ----
  const gOtherMgr = await createGuard({ env: { COMPACTION_GUARD_PROVIDER_ID: "other-pid", COMPACTION_GUARD_FALLBACK_MODEL: "custom" }, live: { modelId: "other-pid/original-model", providerId: "other-pid", reasoningEffort: "max" } });
  gOtherMgr.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "om1", model: "other-pid/original-model" } });
  gOtherMgr.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "om1", success: false, error: "boom" } });
  const omSwapped = await waitFor(async () => isSwapped(await gOtherMgr.status()));
  check("otherManaged-setup-swapped", omSwapped === true, await gOtherMgr.status());
  gOtherMgr.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "om2", model: FOREIGN_FALLBACK } });
  gOtherMgr.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "om2", success: true, model: FOREIGN_FALLBACK } });
  const omArmed = await waitFor(async () => {
    const s = await gOtherMgr.status();
    return isArmed(s) && !isSwapped(s);
  });
  check(
    "otherManaged-restore-pins-otherpid",
    omArmed && gOtherMgr.session._switches.length === 2 && gOtherMgr.session._switches[1].modelId === "other-pid/original-model" && gOtherMgr.session._switches[1].providerId === "other-pid",
    `${JSON.stringify(gOtherMgr.session._switches)} ${await gOtherMgr.status()}`
  );

  // ---- Blind-b. outcomeReason gates, bare outcome does not ----
  const gOutcome = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gOutcome.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "oc1", model: SPARK } });
  gOutcome.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "oc1", success: false, error: "boom", outcomeReason: "cancelled" } });
  const ocLogged = await waitFor(() => hasLog(gOutcome.session, "did not apply"));
  const ocNoSwitch = await waitFor(() => gOutcome.session._switches.length > 0, { timeout: 1000 });
  const ocStatus = await gOutcome.status();
  check(
    "outcomeReason-no-switch",
    ocNoSwitch === false && gOutcome.session._switches.length === 0 && isArmed(ocStatus) && !isSwapped(ocStatus),
    `${JSON.stringify(gOutcome.session._switches)} ${ocStatus}`
  );
  check(
    "outcomeReason-honest-log-last-updated",
    ocLogged && hasLog(gOutcome.session, "cancelled") && ocStatus.includes(SPARK),
    `${logsText(gOutcome.session)} ${ocStatus}`
  );
  check(
    "outcomeReason-decision-line",
    /^- last decision: \S+ ignored \(cancelled\)$/m.test(ocStatus),
    ocStatus
  );
  check(
    "outcomeReason-no-failure-line",
    !/^- last failure:/m.test(ocStatus),
    ocStatus
  );
  const gBareOutcome = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gBareOutcome.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bo1", model: SPARK } });
  gBareOutcome.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bo1", success: false, error: "boom", outcome: "cancelled" } });
  const boSwapped = await waitFor(async () => isSwapped(await gBareOutcome.status()));
  check(
    "bareOutcome-still-switches",
    boSwapped && gBareOutcome.session._switches.length === 1,
    `${JSON.stringify(gBareOutcome.session._switches)} ${await gBareOutcome.status()}`
  );

  // ---- Blind-c. live-moved-away stand-down (live-gated) ----
  const gMoved = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gMoved.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "mv1", model: SPARK } });
  gMoved.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "mv1", success: false, error: "boom" } });
  const mvSetup = await waitFor(async () => isSwapped(await gMoved.status()));
  check("movedAway-setup-swapped", mvSetup === true, await gMoved.status());
  gMoved.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gMoved.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "mv2", success: true, model: DEEP } });
  const mvArmed = await waitFor(async () => {
    const s = await gMoved.status();
    return isArmed(s) && !isSwapped(s);
  });
  const mvNoSecond = await waitFor(() => gMoved.session._switches.length > 1, { timeout: 1000 });
  check(
    "movedAway-stands-down-no-switch",
    mvArmed && mvNoSecond === false && gMoved.session._switches.length === 1,
    `${JSON.stringify(gMoved.session._switches)} ${await gMoved.status()}`
  );
  check(
    "movedAway-log-expected-vs-live",
    hasLog(gMoved.session, "expected to still be on") && hasLog(gMoved.session, FALLBACK_SHORT) && hasLog(gMoved.session, MIMO),
    logsText(gMoved.session)
  );
  const mvStatus = await gMoved.status();
  check(
    "movedAway-decision-line",
    /^- last decision: \S+ stand-down \(expected fallback but live model is c54b9653-0828-4c58-9a6f-bc67320cfea8\/mimo-v2\.6-pro\)$/m.test(mvStatus),
    mvStatus
  );

  // ---- Blind-c. unreadable live retains on success (throw) ----
  const gUnrT = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gUnrT.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ut1", model: SPARK } });
  gUnrT.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ut1", success: false, error: "boom" } });
  const utSetup = await waitFor(async () => isSwapped(await gUnrT.status()));
  check("unreadableThrow-setup-swapped", utSetup === true, await gUnrT.status());
  gUnrT.session._getCurrentThrows = true;
  gUnrT.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ut2", success: true, model: DEEP } });
  const utKept = await waitFor(() => hasLog(gUnrT.session, "live model is unreadable"));
  const utNoSecond = await waitFor(() => gUnrT.session._switches.length > 1, { timeout: 1000 });
  const utStatus = await gUnrT.status();
  check(
    "unreadableThrow-retains-swapped",
    utKept && utNoSecond === false && gUnrT.session._switches.length === 1 && isSwapped(utStatus),
    `${JSON.stringify(gUnrT.session._switches)} ${logsText(gUnrT.session)} ${utStatus}`
  );
  check(
    "unreadableThrow-decision-line",
    /^- last decision: \S+ restore-deferred \(live model unreadable, keeping the swap\)$/m.test(utStatus),
    utStatus
  );
  gUnrT.session._getCurrentThrows = false;
  gUnrT.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ut3", success: true, model: DEEP } });
  const utRetry = await waitFor(async () => {
    const s = await gUnrT.status();
    return isArmed(s) && !isSwapped(s);
  });
  check(
    "unreadableThrow-retry-restores",
    utRetry && gUnrT.session._switches.length === 2,
    `${JSON.stringify(gUnrT.session._switches)} ${await gUnrT.status()}`
  );

  // ---- Blind-c. unreadable live retains on success (null) ----
  const gUnrN = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gUnrN.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "un1", model: SPARK } });
  gUnrN.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "un1", success: false, error: "boom" } });
  const unSetup = await waitFor(async () => isSwapped(await gUnrN.status()));
  check("unreadableNull-setup-swapped", unSetup === true, await gUnrN.status());
  gUnrN.session._live = null;
  gUnrN.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "un2", success: true, model: DEEP } });
  const unKept = await waitFor(() => hasLog(gUnrN.session, "live model is unreadable"));
  const unNoSecond = await waitFor(() => gUnrN.session._switches.length > 1, { timeout: 1000 });
  const unStatus = await gUnrN.status();
  check(
    "unreadableNull-retains-swapped",
    unKept && unNoSecond === false && gUnrN.session._switches.length === 1 && isSwapped(unStatus),
    `${JSON.stringify(gUnrN.session._switches)} ${logsText(gUnrN.session)} ${unStatus}`
  );
  check(
    "unreadableNull-decision-line",
    /^- last decision: \S+ restore-deferred \(live model unreadable, keeping the swap\)$/m.test(unStatus),
    unStatus
  );
  gUnrN.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gUnrN.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "un3", success: true, model: DEEP } });
  const unRetry = await waitFor(async () => {
    const s = await gUnrN.status();
    return isArmed(s) && !isSwapped(s);
  });
  check(
    "unreadableNull-retry-restores",
    unRetry && gUnrN.session._switches.length === 2,
    `${JSON.stringify(gUnrN.session._switches)} ${await gUnrN.status()}`
  );

  // ---- Blind-d. swap active + live moved away + failure reconciles (retire logged, fall-through re-swaps for live model) ----
  const gRec = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gRec.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rc1", model: SPARK } });
  gRec.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rc1", success: false, error: "boom" } });
  const rcSetup = await waitFor(async () => isSwapped(await gRec.status()));
  check("reconcile-setup-swapped", rcSetup === true, await gRec.status());
  gRec.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gRec.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rc2", model: MIMO } });
  gRec.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rc2", success: false, error: "boom2" } });
  const rcReswapped = await waitFor(async () => {
    const s = await gRec.status();
    return (
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/mimo-v2\.6-pro to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(s) &&
      gRec.session._switches.length === 2
    );
  });
  const rcStatus = await gRec.status();
  check(
    "reconcile-falls-through-reswaps",
    rcReswapped === true &&
      gRec.session._switches.length === 2 &&
      gRec.session._switches[1].modelId === DEEP &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/mimo-v2\.6-pro to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(rcStatus),
    `${JSON.stringify(gRec.session._switches)} ${rcStatus}`
  );
  check(
    "reconcile-log-no-longer-applies",
    hasLog(gRec.session, "swap no longer applies") && hasLog(gRec.session, MIMO) && hasLog(gRec.session, "standing down"),
    logsText(gRec.session)
  );
  check(
    "reconcile-decision-line",
    /^- last decision: \S+ swapped \(via rpc-attributed; boom2\)$/m.test(rcStatus),
    rcStatus
  );
  check(
    "reconcile-failure-line",
    /^- last failure: \S+ boom2$/m.test(rcStatus),
    rcStatus
  );

  // ---- Blind-e. modelState preferred over lagging getCurrent ----
  const gMS = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "modelState-matching" });
  gMS.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ms1", model: SPARK } });
  gMS.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ms1", success: false, error: "boom" } });
  const msSwapped = await waitFor(async () => isSwapped(await gMS.status()));
  check(
    "modelState-verifies-despite-lag",
    msSwapped && gMS.session._switches.length === 1,
    `${JSON.stringify(gMS.session._switches)} ${await gMS.status()} ${JSON.stringify(gMS.session._live)}`
  );
  check(
    "modelState-live-still-lagging",
    !!gMS.session._live && gMS.session._live.modelId === SPARK,
    JSON.stringify(gMS.session._live)
  );

  // ---- SDB1. unattributed bare + matching sessions row swaps (bug fix) ----
  const gSdbSwap = await createGuard({ live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
  check(
    "sessionsDb-seam-present",
    typeof gSdbSwap.extNs.setDbRowReader === "function",
    String(typeof gSdbSwap.extNs.setDbRowReader)
  );
  let sdbSwapCalls = 0;
  let sdbSwapArg = null;
  gSdbSwap.extNs.setDbRowReader((sid) => {
    sdbSwapCalls++;
    sdbSwapArg = sid;
    return { model: SPARK, provider_id: PID };
  });
  gSdbSwap.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdb1", model: SPARK_SHORT } });
  gSdbSwap.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdb1", success: false, error: "boom-sessions-swap" } });
  const sdbSwapped = await waitFor(async () => isSwapped(await gSdbSwap.status()));
  const sdbSwapStatus = await gSdbSwap.status();
  check("sessionsDb-swap-status-swapped", sdbSwapped === true, sdbSwapStatus);
  check(
    "sessionsDb-swap-calls-fallback",
    gSdbSwap.session._switches.length === 1 && gSdbSwap.session._switches[0].modelId === DEEP,
    JSON.stringify(gSdbSwap.session._switches)
  );
  check("sessionsDb-swap-consulted-db", sdbSwapCalls >= 1, `dbCalls=${sdbSwapCalls}`);
  check("sessionsDb-swap-db-arg-session", sdbSwapArg === "test-session-id", JSON.stringify(sdbSwapArg));
  check(
    "sessionsDb-swap-live-shows-fallback",
    !!gSdbSwap.session._live && gSdbSwap.session._live.modelId === DEEP,
    JSON.stringify(gSdbSwap.session._live)
  );
  check(
    "sessionsDb-swap-swapped-line",
    /^- SWAPPED: session moved from muse-spark-1.3-contributor to deepseek-v4.1-flash; restore on next successful compaction$/m.test(sdbSwapStatus),
    sdbSwapStatus
  );
  check(
    "sessionsDb-swap-last-failure-line",
    /^- last failure: \S+ boom-sessions-swap$/m.test(sdbSwapStatus),
    sdbSwapStatus
  );
  check(
    "sessionsDb-swap-last-decision-line",
    /^- last decision: \S+ swapped \(via sessions-db; boom-sessions-swap\)$/m.test(sdbSwapStatus),
    sdbSwapStatus
  );
  check(
    "sessionsDb-swap-log-claims-switch",
    hasLog(gSdbSwap.session, "switched to") && hasLog(gSdbSwap.session, FALLBACK_SHORT),
    logsText(gSdbSwap.session)
  );
  gSdbSwap.extNs.setDbRowReader(null);

  // ---- SDB2. bare + sessions row with DIFFERENT provider -> no swap ----
  const gSdbDiff = await createGuard({ live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
  let sdbDiffCalls = 0;
  gSdbDiff.extNs.setDbRowReader(() => {
    sdbDiffCalls++;
    return { model: SPARK, provider_id: "other-pid" };
  });
  gSdbDiff.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdb2", model: SPARK_SHORT } });
  gSdbDiff.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdb2", success: false, error: "boom-diff-provider" } });
  const sdbDiffDecided = await waitFor(async () => (await gSdbDiff.status()).includes("stand-down"));
  const sdbDiffNoSwitch = await waitFor(() => gSdbDiff.session._switches.length > 0, { timeout: 1000 });
  const sdbDiffStatus = await gSdbDiff.status();
  check(
    "sessionsDb-diffProvider-no-switch",
    sdbDiffDecided === true && sdbDiffNoSwitch === false && gSdbDiff.session._switches.length === 0 && isArmed(sdbDiffStatus) && !isSwapped(sdbDiffStatus),
    `${JSON.stringify(gSdbDiff.session._switches)} ${sdbDiffStatus}`
  );
  check("sessionsDb-diffProvider-consulted-db", sdbDiffCalls >= 1, `dbCalls=${sdbDiffCalls}`);
  check(
    "sessionsDb-diffProvider-decision-line",
    /^- last decision: \S+ stand-down \(bare selection with no matching sessions row\)$/m.test(sdbDiffStatus),
    sdbDiffStatus
  );
  check(
    "sessionsDb-diffProvider-failure-line",
    /^- last failure: \S+ boom-diff-provider$/m.test(sdbDiffStatus),
    sdbDiffStatus
  );
  gSdbDiff.extNs.setDbRowReader(null);

  // ---- SDB3. bare + stale row (short differs) -> no swap ----
  const gSdbStale = await createGuard({ live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
  let sdbStaleCalls = 0;
  gSdbStale.extNs.setDbRowReader(() => {
    sdbStaleCalls++;
    return { model: MIMO, provider_id: PID };
  });
  gSdbStale.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdb3", model: SPARK_SHORT } });
  gSdbStale.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdb3", success: false, error: "boom-stale-row" } });
  const sdbStaleDecided = await waitFor(async () => (await gSdbStale.status()).includes("stand-down"));
  const sdbStaleNoSwitch = await waitFor(() => gSdbStale.session._switches.length > 0, { timeout: 1000 });
  const sdbStaleStatus = await gSdbStale.status();
  check(
    "sessionsDb-staleRow-no-switch",
    sdbStaleDecided === true && sdbStaleNoSwitch === false && gSdbStale.session._switches.length === 0 && isArmed(sdbStaleStatus),
    `${JSON.stringify(gSdbStale.session._switches)} ${sdbStaleStatus}`
  );
  check("sessionsDb-staleRow-consulted-db", sdbStaleCalls >= 1, `dbCalls=${sdbStaleCalls}`);
  check(
    "sessionsDb-staleRow-decision-line",
    /^- last decision: \S+ stand-down \(bare selection with no matching sessions row\)$/m.test(sdbStaleStatus),
    sdbStaleStatus
  );
  check(
    "sessionsDb-staleRow-failure-line",
    /^- last failure: \S+ boom-stale-row$/m.test(sdbStaleStatus),
    sdbStaleStatus
  );
  gSdbStale.extNs.setDbRowReader(null);

  // ---- SDB4. bare + null row -> no swap ----
  const gSdbNull = await createGuard({ live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
  let sdbNullCalls = 0;
  gSdbNull.extNs.setDbRowReader(() => {
    sdbNullCalls++;
    return null;
  });
  gSdbNull.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdb4", model: SPARK_SHORT } });
  gSdbNull.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdb4", success: false, error: "boom-null-row" } });
  const sdbNullDecided = await waitFor(async () => (await gSdbNull.status()).includes("stand-down"));
  const sdbNullNoSwitch = await waitFor(() => gSdbNull.session._switches.length > 0, { timeout: 1000 });
  const sdbNullStatus = await gSdbNull.status();
  check(
    "sessionsDb-nullRow-no-switch",
    sdbNullDecided === true && sdbNullNoSwitch === false && gSdbNull.session._switches.length === 0 && isArmed(sdbNullStatus),
    `${JSON.stringify(gSdbNull.session._switches)} ${sdbNullStatus}`
  );
  check("sessionsDb-nullRow-consulted-db", sdbNullCalls >= 1, `dbCalls=${sdbNullCalls}`);
  check(
    "sessionsDb-nullRow-decision-line",
    /^- last decision: \S+ stand-down \(bare selection with no matching sessions row\)$/m.test(sdbNullStatus),
    sdbNullStatus
  );
  check(
    "sessionsDb-nullRow-failure-line",
    /^- last failure: \S+ boom-null-row$/m.test(sdbNullStatus),
    sdbNullStatus
  );
  gSdbNull.extNs.setDbRowReader(null);

  // ---- SDB5. restore from unattributed swap pins provider from sessions row ----
  const gSdbRes = await createGuard({ live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
  gSdbRes.extNs.setDbRowReader(() => ({ model: SPARK, provider_id: PID }));
  gSdbRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdbr1", model: SPARK_SHORT } });
  gSdbRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdbr1", success: false, error: "boom-sessions-restore" } });
  const sdbResSetup = await waitFor(async () => isSwapped(await gSdbRes.status()));
  check("sessionsDb-restore-setup-swapped", sdbResSetup === true, await gSdbRes.status());
  gSdbRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdbr2", model: DEEP } });
  gSdbRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdbr2", success: true, model: DEEP } });
  const sdbResArmed = await waitFor(async () => {
    const s = await gSdbRes.status();
    return isArmed(s) && !isSwapped(s);
  });
  check("sessionsDb-restore-clears-armed", sdbResArmed === true, await gSdbRes.status());
  check(
    "sessionsDb-restore-model-bare",
    gSdbRes.session._switches.length === 2 && gSdbRes.session._switches[1].modelId === SPARK_SHORT,
    JSON.stringify(gSdbRes.session._switches)
  );
  check(
    "sessionsDb-restore-provider-pinned",
    gSdbRes.session._switches[1] && gSdbRes.session._switches[1].providerId === PID,
    JSON.stringify(gSdbRes.session._switches)
  );
  check(
    "sessionsDb-restore-live-honors-pin",
    !!gSdbRes.session._live && gSdbRes.session._live.modelId === SPARK_SHORT && gSdbRes.session._live.providerId === PID,
    JSON.stringify(gSdbRes.session._live)
  );
  check(
    "sessionsDb-restore-effort-original",
    gSdbRes.session._switches[1] && gSdbRes.session._switches[1].reasoningEffort === "max",
    JSON.stringify(gSdbRes.session._switches)
  );
  check(
    "sessionsDb-restore-log-restored",
    hasLog(gSdbRes.session, "restored") && hasLog(gSdbRes.session, SPARK_SHORT),
    logsText(gSdbRes.session)
  );
  const sdbResStatus = await gSdbRes.status();
  check(
    "sessionsDb-restore-decision-line",
    /^- last decision: \S+ restored \(muse-spark-1.3-contributor\)$/m.test(sdbResStatus),
    sdbResStatus
  );
  gSdbRes.extNs.setDbRowReader(null);

  // ---- SDB6. attributed paths never consult the DB reader ----
  const gAttrMgr = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  let attrMgrCalls = 0;
  gAttrMgr.extNs.setDbRowReader(() => {
    attrMgrCalls++;
    return null;
  });
  gAttrMgr.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdbm1", model: SPARK } });
  gAttrMgr.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdbm1", success: false, error: "boom-attributed-managed" } });
  const attrMgrSwapped = await waitFor(async () => isSwapped(await gAttrMgr.status()));
  const attrMgrStatus = await gAttrMgr.status();
  check(
    "sessionsDb-attributedManaged-swaps",
    attrMgrSwapped === true && gAttrMgr.session._switches.length === 1 && gAttrMgr.session._switches[0].modelId === DEEP,
    `${JSON.stringify(gAttrMgr.session._switches)} ${attrMgrStatus}`
  );
  check("sessionsDb-attributedManaged-no-db", attrMgrCalls === 0, `dbCalls=${attrMgrCalls}`);
  check(
    "sessionsDb-attributedManaged-decision-line",
    /^- last decision: \S+ swapped \(via rpc-attributed; boom-attributed-managed\)$/m.test(attrMgrStatus),
    attrMgrStatus
  );
  gAttrMgr.extNs.setDbRowReader(null);

  const gAttrFor = await createGuard({ live: { modelId: FOREIGN, providerId: "openai", reasoningEffort: "max" } });
  let attrForCalls = 0;
  gAttrFor.extNs.setDbRowReader(() => {
    attrForCalls++;
    return { model: SPARK, provider_id: PID };
  });
  gAttrFor.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdbf1", model: FOREIGN } });
  gAttrFor.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdbf1", success: false, error: "boom-attributed-foreign" } });
  const attrForDecided = await waitFor(async () => (await gAttrFor.status()).includes("stand-down"));
  const attrForNoSwitch = await waitFor(() => gAttrFor.session._switches.length > 0, { timeout: 1000 });
  const attrForStatus = await gAttrFor.status();
  check(
    "sessionsDb-attributedForeign-no-switch",
    attrForDecided === true && attrForNoSwitch === false && gAttrFor.session._switches.length === 0 && isArmed(attrForStatus),
    `${JSON.stringify(gAttrFor.session._switches)} ${attrForStatus}`
  );
  check("sessionsDb-attributedForeign-no-db", attrForCalls === 0, `dbCalls=${attrForCalls}`);
  check(
    "sessionsDb-attributedForeign-decision-line",
    /^- last decision: \S+ stand-down \(live provider is openai\)$/m.test(attrForStatus),
    attrForStatus
  );
  check(
    "sessionsDb-attributedForeign-failure-line",
    /^- last failure: \S+ boom-attributed-foreign$/m.test(attrForStatus),
    attrForStatus
  );
  gAttrFor.extNs.setDbRowReader(null);

  // ---- SDB7. throwing sessions-DB reader -> distinct db-error (covers try/catch + via db-error + safeLog) ----
  const gSdbThrow = await createGuard({ live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
  let sdbThrowCalls = 0;
  gSdbThrow.extNs.setDbRowReader(() => {
    sdbThrowCalls++;
    throw new Error("boom-db");
  });
  gSdbThrow.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "sdbt1", model: SPARK_SHORT } });
  gSdbThrow.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "sdbt1", success: false, error: "boom-throw-case" } });
  const sdbThrowDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(sessions DB unreadable: unreadable\)$/m.test(await gSdbThrow.status()));
  const sdbThrowSwitched = await waitFor(() => gSdbThrow.session._switches.length > 0, { timeout: 1000 });
  const sdbThrowStatus = await gSdbThrow.status();
  check(
    "sessionsDb-throw-no-switch",
    sdbThrowDecided === true && sdbThrowSwitched === false && gSdbThrow.session._switches.length === 0 && isArmed(sdbThrowStatus) && !isSwapped(sdbThrowStatus),
    `${JSON.stringify(gSdbThrow.session._switches)} ${sdbThrowStatus}`
  );
  check("sessionsDb-throw-consulted-db", sdbThrowCalls >= 1, `dbCalls=${sdbThrowCalls}`);
  check(
    "sessionsDb-throw-decision-line",
    /^- last decision: \S+ stand-down \(sessions DB unreadable: unreadable\)$/m.test(sdbThrowStatus),
    sdbThrowStatus
  );
  check(
    "sessionsDb-throw-failure-line",
    /^- last failure: \S+ boom-throw-case$/m.test(sdbThrowStatus),
    sdbThrowStatus
  );
  check(
    "sessionsDb-throw-log-read-failed",
    hasLog(gSdbThrow.session, "sessions DB read failed (unreadable); leaving the model alone."),
    logsText(gSdbThrow.session)
  );
  check(
    "sessionsDb-throw-no-raw-db-message",
    !logsText(gSdbThrow.session).includes("boom-db") && !sdbThrowStatus.includes("boom-db"),
    `${logsText(gSdbThrow.session)}\n${sdbThrowStatus}`
  );
  gSdbThrow.extNs.setDbRowReader(null);

  // ---- SDB8. REAL defaultDbRowReader via temp DB (env override) — swap + restore pins provider ----
  const realDbDir = mkdtempSync(join(tmpdir(), "guard-realdb-"));
  const realDbPath = join(realDbDir, "sessions.db");
  {
    const _realDb = new DatabaseSync(realDbPath);
    _realDb.exec("CREATE TABLE sessions(id TEXT PRIMARY KEY, model TEXT, provider_id TEXT, reasoning_effort TEXT)");
    _realDb.prepare("INSERT INTO sessions(id, model, provider_id) VALUES (?, ?, ?)").run("test-session-id", SPARK, PID);
    _realDb.close();
  }
  const savedRealDbEnv = process.env.COMPACTION_GUARD_SESSIONS_DB;
  process.env.COMPACTION_GUARD_SESSIONS_DB = realDbPath;
  let gReal = null;
  try {
    gReal = await createGuard({ env: { COMPACTION_GUARD_SESSIONS_DB: realDbPath }, live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
    gReal.extNs.setDbRowReader(null);
    gReal.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "real1", model: SPARK_SHORT } });
    gReal.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "real1", success: false, error: "boom-realdb" } });
    const realSwapped = await waitFor(async () => isSwapped(await gReal.status()));
    const realSwapStatus = await gReal.status();
    check("realDb-swap-status-swapped", realSwapped === true, realSwapStatus);
    check(
      "realDb-swap-calls-fallback",
      gReal.session._switches.length === 1 && gReal.session._switches[0].modelId === DEEP,
      JSON.stringify(gReal.session._switches)
    );
    check(
      "realDb-swap-decision-line",
      /^- last decision: \S+ swapped \(via sessions-db; boom-realdb\)$/m.test(realSwapStatus),
      realSwapStatus
    );
    check(
      "realDb-swap-failure-line",
      /^- last failure: \S+ boom-realdb$/m.test(realSwapStatus),
      realSwapStatus
    );
    gReal.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "real2", model: DEEP } });
    gReal.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "real2", success: true, model: DEEP } });
    const realArmed = await waitFor(async () => {
      const s = await gReal.status();
      return isArmed(s) && !isSwapped(s);
    });
    const realRestoreStatus = await gReal.status();
    check("realDb-restore-clears-armed", realArmed === true, realRestoreStatus);
    check(
      "realDb-restore-provider-pinned",
      gReal.session._switches.length === 2 && gReal.session._switches[1].modelId === SPARK_SHORT && gReal.session._switches[1].providerId === PID,
      JSON.stringify(gReal.session._switches)
    );
    check(
      "realDb-restore-decision-line",
      /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(realRestoreStatus),
      realRestoreStatus
    );
  } finally {
    if (savedRealDbEnv === undefined) delete process.env.COMPACTION_GUARD_SESSIONS_DB;
    else process.env.COMPACTION_GUARD_SESSIONS_DB = savedRealDbEnv;
    try {
      if (gReal) gReal.extNs.setDbRowReader(null);
    } catch {}
    try {
      rmSync(realDbDir, { recursive: true, force: true });
    } catch {}
  }

  // ---- SDB8b. missing-file variant: env points at nonexistent path -> db-error stand-down ----
  const missingDir = mkdtempSync(join(tmpdir(), "guard-missing-"));
  const missingPath = join(missingDir, "no-such.db");
  const savedMissingEnv = process.env.COMPACTION_GUARD_SESSIONS_DB;
  process.env.COMPACTION_GUARD_SESSIONS_DB = missingPath;
  let gMissing = null;
  try {
    gMissing = await createGuard({ env: { COMPACTION_GUARD_SESSIONS_DB: missingPath }, live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
    gMissing.extNs.setDbRowReader(null);
    gMissing.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "miss1", model: SPARK_SHORT } });
    gMissing.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "miss1", success: false, error: "boom-missing-file" } });
    // L-11 generic errors: category only ("not found"), never the absolute path.
    const missingRe = /^- last decision: \S+ stand-down \(sessions DB unreadable: not found\)$/m;
    const missingDecided = await waitFor(async () => missingRe.test(await gMissing.status()));
    const missingSwitched = await waitFor(() => gMissing.session._switches.length > 0, { timeout: 1000 });
    const missingStatus = await gMissing.status();
    check(
      "realDb-missing-no-switch",
      missingDecided === true && missingSwitched === false && gMissing.session._switches.length === 0 && isArmed(missingStatus) && !isSwapped(missingStatus),
      `${JSON.stringify(gMissing.session._switches)} ${missingStatus}`
    );
    check("realDb-missing-decision-line", missingRe.test(missingStatus), missingStatus);
    check(
      "realDb-missing-failure-line",
      /^- last failure: \S+ boom-missing-file$/m.test(missingStatus),
      missingStatus
    );
    check(
      "realDb-missing-log-read-failed",
      hasLog(gMissing.session, "sessions DB read failed (not found); leaving the model alone."),
      logsText(gMissing.session)
    );
    const missingCombined = `${missingStatus}\n${logsText(gMissing.session)}`;
    check(
      "realDb-missing-no-absolute-path",
      !missingCombined.includes(missingPath) &&
        !missingCombined.includes(missingDir) &&
        !/[A-Za-z]:[\\/]/.test(missingCombined),
      missingCombined
    );
  } finally {
    if (savedMissingEnv === undefined) delete process.env.COMPACTION_GUARD_SESSIONS_DB;
    else process.env.COMPACTION_GUARD_SESSIONS_DB = savedMissingEnv;
    try {
      if (gMissing) gMissing.extNs.setDbRowReader(null);
    } catch {}
    try {
      rmSync(missingDir, { recursive: true, force: true });
    } catch {}
  }

  // ---- SDB9. setDbRowReader non-function guard resets to default (behavioural via real reader) ----
  const nonFuncDir = mkdtempSync(join(tmpdir(), "guard-nonfunc-"));
  const nonFuncPath = join(nonFuncDir, "sessions.db");
  {
    const _nfDb = new DatabaseSync(nonFuncPath);
    _nfDb.exec("CREATE TABLE sessions(id TEXT PRIMARY KEY, model TEXT, provider_id TEXT, reasoning_effort TEXT)");
    _nfDb.prepare("INSERT INTO sessions(id, model, provider_id) VALUES (?, ?, ?)").run("test-session-id", SPARK, PID);
    _nfDb.close();
  }
  const savedNonFuncEnv = process.env.COMPACTION_GUARD_SESSIONS_DB;
  process.env.COMPACTION_GUARD_SESSIONS_DB = nonFuncPath;
  let gNonFuncStr = null;
  let gNonFuncNum = null;
  try {
    gNonFuncStr = await createGuard({ env: { COMPACTION_GUARD_SESSIONS_DB: nonFuncPath }, live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
    gNonFuncStr.extNs.setDbRowReader("nope");
    gNonFuncStr.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nf1", model: SPARK_SHORT } });
    gNonFuncStr.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nf1", success: false, error: "boom-nonfunc-string" } });
    const nfStrSwapped = await waitFor(async () => isSwapped(await gNonFuncStr.status()));
    const nfStrStatus = await gNonFuncStr.status();
    check(
      "nonFunc-string-swapped",
      nfStrSwapped === true && gNonFuncStr.session._switches.length === 1 && gNonFuncStr.session._switches[0].modelId === DEEP,
      `${JSON.stringify(gNonFuncStr.session._switches)} ${nfStrStatus}`
    );
    check(
      "nonFunc-string-decision-line",
      /^- last decision: \S+ swapped \(via sessions-db; boom-nonfunc-string\)$/m.test(nfStrStatus),
      nfStrStatus
    );
    check("nonFunc-string-no-internal", !hasLog(gNonFuncStr.session, "internal error"), logsText(gNonFuncStr.session));

    gNonFuncNum = await createGuard({ env: { COMPACTION_GUARD_SESSIONS_DB: nonFuncPath }, live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
    gNonFuncNum.extNs.setDbRowReader(42);
    gNonFuncNum.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nf2", model: SPARK_SHORT } });
    gNonFuncNum.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nf2", success: false, error: "boom-nonfunc-number" } });
    const nfNumSwapped = await waitFor(async () => isSwapped(await gNonFuncNum.status()));
    const nfNumStatus = await gNonFuncNum.status();
    check(
      "nonFunc-number-swapped",
      nfNumSwapped === true && gNonFuncNum.session._switches.length === 1 && gNonFuncNum.session._switches[0].modelId === DEEP,
      `${JSON.stringify(gNonFuncNum.session._switches)} ${nfNumStatus}`
    );
    check(
      "nonFunc-number-decision-line",
      /^- last decision: \S+ swapped \(via sessions-db; boom-nonfunc-number\)$/m.test(nfNumStatus),
      nfNumStatus
    );
    check("nonFunc-number-no-internal", !hasLog(gNonFuncNum.session, "internal error"), logsText(gNonFuncNum.session));
  } finally {
    if (savedNonFuncEnv === undefined) delete process.env.COMPACTION_GUARD_SESSIONS_DB;
    else process.env.COMPACTION_GUARD_SESSIONS_DB = savedNonFuncEnv;
    try {
      if (gNonFuncStr) gNonFuncStr.extNs.setDbRowReader(null);
    } catch {}
    try {
      if (gNonFuncNum) gNonFuncNum.extNs.setDbRowReader(null);
    } catch {}
    try {
      rmSync(nonFuncDir, { recursive: true, force: true });
    } catch {}
  }

  // ---- SDB10. env override honored: temp DB with DIFFERENT provider -> no-matching-row stand-down ----
  const diffDir = mkdtempSync(join(tmpdir(), "guard-diffenv-"));
  const diffPath = join(diffDir, "sessions.db");
  {
    const _diffDb = new DatabaseSync(diffPath);
    _diffDb.exec("CREATE TABLE sessions(id TEXT PRIMARY KEY, model TEXT, provider_id TEXT, reasoning_effort TEXT)");
    _diffDb.prepare("INSERT INTO sessions(id, model, provider_id) VALUES (?, ?, ?)").run("test-session-id", SPARK, "other-pid");
    _diffDb.close();
  }
  const savedDiffEnv = process.env.COMPACTION_GUARD_SESSIONS_DB;
  process.env.COMPACTION_GUARD_SESSIONS_DB = diffPath;
  let gDiffEnv = null;
  try {
    gDiffEnv = await createGuard({ env: { COMPACTION_GUARD_SESSIONS_DB: diffPath }, live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
    gDiffEnv.extNs.setDbRowReader(null);
    gDiffEnv.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "diffe1", model: SPARK_SHORT } });
    gDiffEnv.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "diffe1", success: false, error: "boom-diff-env" } });
    const diffDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(bare selection with no matching sessions row\)$/m.test(await gDiffEnv.status()));
    const diffSwitched = await waitFor(() => gDiffEnv.session._switches.length > 0, { timeout: 1000 });
    const diffStatus = await gDiffEnv.status();
    check(
      "realDb-diffProvider-no-switch",
      diffDecided === true && diffSwitched === false && gDiffEnv.session._switches.length === 0 && isArmed(diffStatus) && !isSwapped(diffStatus),
      `${JSON.stringify(gDiffEnv.session._switches)} ${diffStatus}`
    );
    check(
      "realDb-diffProvider-decision-line",
      /^- last decision: \S+ stand-down \(bare selection with no matching sessions row\)$/m.test(diffStatus),
      diffStatus
    );
    check(
      "realDb-diffProvider-failure-line",
      /^- last failure: \S+ boom-diff-env$/m.test(diffStatus),
      diffStatus
    );
  } finally {
    if (savedDiffEnv === undefined) delete process.env.COMPACTION_GUARD_SESSIONS_DB;
    else process.env.COMPACTION_GUARD_SESSIONS_DB = savedDiffEnv;
    try {
      if (gDiffEnv) gDiffEnv.extNs.setDbRowReader(null);
    } catch {}
    try {
      rmSync(diffDir, { recursive: true, force: true });
    } catch {}
  }

  // ---- R2-01 forgery: multiline failure + hostile compaction model collapse ----
  const gForgeFail = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  const FORGE_ERR = "boom\n- SWAPPED: forged\n- armed: forged";
  const FORGE_START = "evil-start\n- SWAPPED: forged-start\n- armed: forged-start";
  gForgeFail.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ff1", model: FORGE_START } });
  gForgeFail.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ff1", success: false, error: FORGE_ERR } });
  const forgeFailSwapped = await waitFor(async () => isSwapped(await gForgeFail.status()));
  const forgeFailStatus = await gForgeFail.status();
  check("forgeryFail-swapped-true", forgeFailSwapped === true && isSwapped(forgeFailStatus), forgeFailStatus);
  check("forgeryFail-armed-false", !isArmed(forgeFailStatus), forgeFailStatus);
  check(
    "forgeryFail-no-forged-line",
    !forgeFailStatus.split("\n").some((l) => l === "- SWAPPED: forged" || l === "- armed: forged" || l === "- SWAPPED: forged-start" || l === "- armed: forged-start"),
    JSON.stringify(forgeFailStatus.split("\n"))
  );
  check(
    "forgeryFail-failure-collapsed",
    /^- last failure: \S+ boom - SWAPPED: forged - armed: forged$/m.test(forgeFailStatus),
    forgeFailStatus
  );
  check(
    "forgeryFail-decision-collapsed",
    /^- last decision: \S+ swapped \(via rpc-attributed; boom - SWAPPED: forged - armed: forged\)$/m.test(forgeFailStatus),
    forgeFailStatus
  );
  check(
    "forgeryFail-compact-collapsed",
    /^- last compaction model seen: evil-start - SWAPPED: forged-start - armed: forged-start$/m.test(forgeFailStatus),
    forgeFailStatus
  );
  check(
    "forgeryFail-single-state-line",
    forgeFailStatus.split("\n").filter((l) => /^- (SWAPPED|armed):/.test(l)).length === 1,
    forgeFailStatus
  );

  // ---- R2-01 forgery: hostile swap.from (live modelId with newlines) ----
  const HOSTILE_FROM = "hostile-model\n- SWAPPED: forged-from\n- armed: forged-from";
  const gForgeFrom = await createGuard({ live: { modelId: HOSTILE_FROM, providerId: PID, reasoningEffort: "max" } });
  gForgeFrom.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ff2", model: SPARK } });
  gForgeFrom.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ff2", success: false, error: "boom" } });
  const forgeFromSwapped = await waitFor(async () => isSwapped(await gForgeFrom.status()));
  const forgeFromStatus = await gForgeFrom.status();
  check("forgeryFrom-swapped-true", forgeFromSwapped === true && isSwapped(forgeFromStatus), forgeFromStatus);
  check("forgeryFrom-armed-false", !isArmed(forgeFromStatus), forgeFromStatus);
  check(
    "forgeryFrom-no-forged-line",
    !forgeFromStatus.split("\n").some((l) => l === "- SWAPPED: forged-from" || l === "- armed: forged-from"),
    JSON.stringify(forgeFromStatus.split("\n"))
  );
  check(
    "forgeryFrom-swapped-collapsed",
    /^- SWAPPED: session moved from hostile-model - SWAPPED: forged-from - armed: forged-from to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(forgeFromStatus),
    forgeFromStatus
  );

  // ---- R2-01 forgery: hostile restore error collapses ----
  const gForgeRes = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gForgeRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ffr1", model: SPARK } });
  gForgeRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ffr1", success: false, error: "boom" } });
  const forgeResSetup = await waitFor(async () => isSwapped(await gForgeRes.status()));
  check("forgeryRestore-setup-swapped", forgeResSetup === true, await gForgeRes.status());
  gForgeRes.session._mode = "reject";
  gForgeRes.session._rejectMessage = "bad\n- SWAPPED: forged-restore\n- armed: forged-restore";
  gForgeRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ffr2", model: DEEP } });
  gForgeRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ffr2", success: true, model: DEEP } });
  const forgeResFailed = await waitFor(async () => (await gForgeRes.status()).includes("last restore failed"));
  const forgeResStatus = await gForgeRes.status();
  check("forgeryRestore-swapped-true", forgeResFailed === true && isSwapped(forgeResStatus), forgeResStatus);
  check("forgeryRestore-armed-false", !isArmed(forgeResStatus), forgeResStatus);
  check(
    "forgeryRestore-no-forged-line",
    !forgeResStatus.split("\n").some((l) => l === "- SWAPPED: forged-restore" || l === "- armed: forged-restore"),
    JSON.stringify(forgeResStatus.split("\n"))
  );
  check(
    "forgeryRestore-failed-collapsed",
    /^- last restore failed: switch rejected: bad - SWAPPED: forged-restore - armed: forged-restore \(will retry on next successful compaction\)$/m.test(forgeResStatus),
    forgeResStatus
  );
  check(
    "forgeryRestore-decision-collapsed",
    /^- last decision: \S+ restore-deferred \(restore did not apply: switch rejected: bad - SWAPPED: forged-restore - armed: forged-restore\)$/m.test(forgeResStatus),
    forgeResStatus
  );

  // ---- R2-02 bare fallback no-op: no DB consult ----
  const gBareFb = await createGuard({ live: { modelId: FALLBACK_SHORT, reasoningEffort: "max" } });
  let bareFbCalls = 0;
  gBareFb.extNs.setDbRowReader(() => {
    bareFbCalls++;
    return null;
  });
  gBareFb.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bfb1", model: FALLBACK_SHORT } });
  gBareFb.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bfb1", success: false, error: "boom-bare-fallback" } });
  const bareFbDecided = await waitFor(async () => /^- last decision: \S+ no-op \(already on the fallback\)$/m.test(await gBareFb.status()));
  const bareFbSwitched = await waitFor(() => gBareFb.session._switches.length > 0, { timeout: 1000 });
  const bareFbStatus = await gBareFb.status();
  check(
    "bareFallback-no-switch",
    bareFbDecided === true && bareFbSwitched === false && gBareFb.session._switches.length === 0 && isArmed(bareFbStatus) && !isSwapped(bareFbStatus),
    `${JSON.stringify(gBareFb.session._switches)} ${bareFbStatus}`
  );
  check("bareFallback-no-db", bareFbCalls === 0, `dbCalls=${bareFbCalls}`);
  check(
    "bareFallback-decision-line",
    /^- last decision: \S+ no-op \(already on the fallback\)$/m.test(bareFbStatus),
    bareFbStatus
  );
  check(
    "bareFallback-failure-line",
    /^- last failure: \S+ boom-bare-fallback$/m.test(bareFbStatus),
    bareFbStatus
  );
  gBareFb.extNs.setDbRowReader(null);

  // ---- R2-05 truncation: 500-char multiline error collapses to 200 ----
  const TRUNC_ERR = "A".repeat(250) + "\n" + "B".repeat(249);
  const gTrunc = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gTrunc.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "tr1", model: SPARK } });
  gTrunc.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "tr1", success: false, error: TRUNC_ERR } });
  const truncSwapped = await waitFor(async () => isSwapped(await gTrunc.status()));
  const truncStatus = await gTrunc.status();
  const truncFailLine = truncStatus.split("\n").find((l) => l.startsWith("- last failure: ")) ?? "";
  const truncFailText = truncFailLine.replace(/^- last failure: \S+ /, "");
  check("trunc-swapped-true", truncSwapped === true && isSwapped(truncStatus), truncStatus);
  check(
    "trunc-failure-collapsed",
    /^- last failure: \S+ A{200}$/m.test(truncStatus),
    truncStatus
  );
  check(
    "trunc-decision-collapsed",
    /^- last decision: \S+ swapped \(via rpc-attributed; A{180}\)$/m.test(truncStatus),
    truncStatus
  );
  check("trunc-failure-length", truncFailText.length === 200 && truncFailText.length <= 200, `${truncFailText.length} ${truncFailLine.slice(0, 80)}`);
  check(
    "trunc-single-failure-line",
    truncStatus.split("\n").filter((l) => l.startsWith("- last failure:")).length === 1 && !truncFailText.includes("\n") && truncStatus.split("\n").length === 6,
    truncStatus
  );

  // ---- R2-06 corrupt DB: file without sessions table -> db-error stand-down ----
  const corruptDir = mkdtempSync(join(tmpdir(), "guard-corrupt-"));
  const corruptPath = join(corruptDir, "sessions.db");
  {
    const _corrDb = new DatabaseSync(corruptPath);
    _corrDb.exec("CREATE TABLE other(id TEXT)");
    _corrDb.close();
  }
  const savedCorruptEnv = process.env.COMPACTION_GUARD_SESSIONS_DB;
  process.env.COMPACTION_GUARD_SESSIONS_DB = corruptPath;
  let gCorrupt = null;
  try {
    gCorrupt = await createGuard({ env: { COMPACTION_GUARD_SESSIONS_DB: corruptPath }, live: { modelId: SPARK_SHORT, reasoningEffort: "max" } });
    gCorrupt.extNs.setDbRowReader(null);
    gCorrupt.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "corr1", model: SPARK_SHORT } });
    gCorrupt.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "corr1", success: false, error: "boom-corrupt" } });
    // L-11 generic errors: category only ("unreadable"), no raw SQLite detail.
    const corruptDecided = await waitFor(async () => /^- last decision: \S+ stand-down \(sessions DB unreadable: unreadable\)$/m.test(await gCorrupt.status()));
    const corruptSwitched = await waitFor(() => gCorrupt.session._switches.length > 0, { timeout: 1000 });
    const corruptStatus = await gCorrupt.status();
    check(
      "realDb-corrupt-no-switch",
      corruptDecided === true && corruptSwitched === false && gCorrupt.session._switches.length === 0 && isArmed(corruptStatus) && !isSwapped(corruptStatus),
      `${JSON.stringify(gCorrupt.session._switches)} ${corruptStatus}`
    );
    check(
      "realDb-corrupt-decision-line",
      /^- last decision: \S+ stand-down \(sessions DB unreadable: unreadable\)$/m.test(corruptStatus),
      corruptStatus
    );
    check(
      "realDb-corrupt-failure-line",
      /^- last failure: \S+ boom-corrupt$/m.test(corruptStatus),
      corruptStatus
    );
    check(
      "realDb-corrupt-log-read-failed",
      hasLog(gCorrupt.session, "sessions DB read failed (unreadable); leaving the model alone."),
      logsText(gCorrupt.session)
    );
    const corruptCombined = `${corruptStatus}\n${logsText(gCorrupt.session)}`;
    check(
      "realDb-corrupt-no-raw-sqlite-or-path",
      !corruptCombined.includes("no such table") &&
        !corruptCombined.includes(corruptPath) &&
        !corruptCombined.includes(corruptDir) &&
        !/[A-Za-z]:[\\/]/.test(corruptCombined),
      corruptCombined
    );
  } finally {
    if (savedCorruptEnv === undefined) delete process.env.COMPACTION_GUARD_SESSIONS_DB;
    else process.env.COMPACTION_GUARD_SESSIONS_DB = savedCorruptEnv;
    try {
      if (gCorrupt) gCorrupt.extNs.setDbRowReader(null);
    } catch {}
    try {
      rmSync(corruptDir, { recursive: true, force: true });
    } catch {}
  }

  // ---- L-04..L-15 planned-fix pins (RED against pre-fix production) ----
  // Each story below pins the approved fix behavior exactly as specified.
  // Stories whose allowed-side already works today are noted in the report
  // (not twisted to force red).

  // ---- L-04 oneLine strips controls (ESC[2K, BEL, U+202E bidi, C1 \x85) ----
  // NEW-4: also U+200B ZWSP, U+2060 word joiner, U+200D ZWJ (invisible
  // format chars) must be stripped from failure/decision lines.
  const gCtrl = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  // GATE-A1: also \u2061 (function application), \u206a (inhibit symmetric
  // sampling), \u00ad (soft hyphen), \ufffb (interlinear annotation anchor —
  // the \ufff9-\ufffb range) must not survive into status text.
  // GATE2-6: also \u2065 (unassigned in the invisible-operators block),
  // \u034f (combining grapheme joiner), \u115f/\u3164 (hangul fillers),
  // \uffa0 (halfwidth hangul filler)
  // and a tag char \uDB40\uDC01 (U+E0041) must not survive: the corrected
  // oneLine class covers [\u2065\u034f\u115f\u3164\uffa0] plus the tag
  // surrogates \uDB40 / \uDC00-\uDC7F. (The literal range
  // [\uDB40\uDC00-\uDB40\uDC7F] is a SyntaxError — range out of order — so the
  // test class matches the high surrogate \uDB40 and low range \uDC00-\uDC7F
  // separately, which detects either half of a surviving tag pair.)
  const CTRL_ERR = "boom\x1b[2K\x07evil\u202e\u200b\u2060\u200dsp\x85oof\u2061\u206a\u00ad\ufffb\u2065\u034f\u115f\u3164\uffa0\uDB40\uDC01" + "x".repeat(250);
  const CTRL_RE = /[\x00-\x1f\x7f-\x9f\u202e\u200b-\u200f\u2060\u2061-\u2065\u206a-\u206f\u00ad\u180e\ufff9-\ufffb\u034f\u115f\u3164\uffa0\uDB40\uDC00-\uDC7F]/;
  const CTRL_FMT_RE = /[\u200b-\u200f\u2060\u2061-\u2065\u206a-\u206f\u00ad\u180e\ufff9-\ufffb\u034f\u115f\u3164\uffa0\uDB40\uDC00-\uDC7F]/;
  const CTRL_GATE_RE = /[\u2061-\u2065\u206a-\u206f\u00ad\u180e\ufff9-\ufffb\u034f\u115f\u3164\uffa0\uDB40\uDC00-\uDC7F]/;
  gCtrl.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ctrl1", model: SPARK } });
  gCtrl.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ctrl1", success: false, error: CTRL_ERR } });
  const ctrlSwapped = await waitFor(async () => isSwapped(await gCtrl.status()));
  const ctrlStatus = await gCtrl.status();
  const ctrlFailLine = ctrlStatus.split("\n").find((l) => l.startsWith("- last failure: ")) ?? "";
  const ctrlDecLine = ctrlStatus.split("\n").find((l) => l.startsWith("- last decision: ")) ?? "";
  const ctrlFailText = ctrlFailLine.replace(/^- last failure: \S+ /, "");
  const ctrlDecReason = /\((.*)\)$/.exec(ctrlDecLine)?.[1] ?? "";
  check("ctrl-swapped-true", ctrlSwapped === true && isSwapped(ctrlStatus), ctrlStatus);
  check(
    "ctrl-failure-line-no-controls",
    ctrlFailLine !== "" && !CTRL_RE.test(ctrlFailLine),
    JSON.stringify(ctrlFailLine)
  );
  check(
    "ctrl-decision-line-no-controls",
    ctrlDecLine !== "" && !CTRL_RE.test(ctrlDecLine),
    JSON.stringify(ctrlDecLine)
  );
  check(
    "ctrl-status-no-evil-chars",
    !ctrlStatus.includes("\x1b") && !ctrlStatus.includes("\x07") && !ctrlStatus.includes("\x85") && !ctrlStatus.includes("\u202e") && !CTRL_GATE_RE.test(ctrlStatus),
    JSON.stringify(ctrlStatus)
  );
  check(
    "ctrl-gateA1-status-no-extended-format-chars",
    !CTRL_GATE_RE.test(ctrlStatus),
    JSON.stringify(ctrlStatus)
  );
  check(
    "ctrl-gate2-status-no-new-invisible-chars",
    !/[\u2065\u034f\u115f\u3164\uffa0\uDB40\uDC00-\uDC7F]/.test(ctrlStatus),
    JSON.stringify(ctrlStatus)
  );
  check(
    "ctrl-failure-line-no-format-chars",
    ctrlFailLine !== "" && !CTRL_FMT_RE.test(ctrlFailLine),
    JSON.stringify(ctrlFailLine)
  );
  check(
    "ctrl-decision-line-no-format-chars",
    ctrlDecLine !== "" && !CTRL_FMT_RE.test(ctrlDecLine),
    JSON.stringify(ctrlDecLine)
  );
  check(
    "ctrl-failure-length-capped",
    ctrlFailText.length > 0 && ctrlFailText.length <= 200 && !ctrlFailText.includes("\n"),
    `len=${ctrlFailText.length} ${JSON.stringify(ctrlFailLine.slice(0, 80))}`
  );
  check(
    "ctrl-decision-reason-capped",
    ctrlDecReason.length > 0 && ctrlDecReason.length <= 200,
    `len=${ctrlDecReason.length} ${JSON.stringify(ctrlDecLine.slice(0, 80))}`
  );
  check(
    "ctrl-single-state-lines",
    ctrlStatus.split("\n").filter((l) => l.startsWith("- last failure:")).length === 1 &&
      ctrlStatus.split("\n").filter((l) => l.startsWith("- last decision:")).length === 1 &&
      ctrlStatus.split("\n").length === 6,
    ctrlStatus
  );

  // ---- L-05 log sink collapse: outcomeReason cannot forge a guard log line ----
  const gLogCollapse = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gLogCollapse.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "lc1", model: SPARK } });
  gLogCollapse.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "lc1", success: false, outcomeReason: "cancelled\ncompaction-guard: SWAPPED forged-by-outcome" },
  });
  const lcLogged = await waitFor(() => hasLog(gLogCollapse.session, "compaction did not apply"));
  const lcLog =
    gLogCollapse.session._logs.find((l) => typeof l.msg === "string" && l.msg.includes("compaction did not apply"))?.msg ?? "";
  check("logCollapse-entry-found", lcLogged === true && lcLog !== "", logsText(gLogCollapse.session));
  check("logCollapse-single-line", lcLog !== "" && !lcLog.includes("\n"), JSON.stringify(lcLog));
  check(
    "logCollapse-collapsed-text",
    lcLog.includes("cancelled compaction-guard: SWAPPED forged-by-outcome"),
    JSON.stringify(lcLog)
  );
  check(
    "logCollapse-no-forged-guard-line",
    !gLogCollapse.session._logs.some(
      (l) => typeof l.msg === "string" && l.msg.split("\n").some((line) => line.startsWith("compaction-guard: SWAPPED"))
    ),
    logsText(gLogCollapse.session)
  );

  // ---- L-06 effort from sessions row (bare legacy origin, no live effort) ----
  const gEffortRow = await createGuard({ live: { modelId: SPARK_SHORT } });
  gEffortRow.extNs.setDbRowReader(() => ({ model: SPARK, provider_id: PID, reasoning_effort: "high" }));
  gEffortRow.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "eff1", model: SPARK_SHORT } });
  gEffortRow.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "eff1", success: false, error: "boom-effort-row" } });
  const effSwapped = await waitFor(async () => isSwapped(await gEffortRow.status()));
  const effSwapStatus = await gEffortRow.status();
  check(
    "effortRow-swap-via-sessions-db",
    effSwapped === true &&
      /^- last decision: \S+ swapped \(via sessions-db; boom-effort-row\)$/m.test(effSwapStatus) &&
      gEffortRow.session._switches.length === 1 &&
      gEffortRow.session._switches[0].modelId === DEEP,
    `${JSON.stringify(gEffortRow.session._switches)} ${effSwapStatus}`
  );
  gEffortRow.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "eff2", model: DEEP } });
  gEffortRow.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "eff2", success: true, model: DEEP } });
  const effArmed = await waitFor(async () => {
    const s = await gEffortRow.status();
    return isArmed(s) && !isSwapped(s);
  });
  check("effortRow-restore-clears-armed", effArmed === true, await gEffortRow.status());
  check(
    "effortRow-restore-effort-high",
    gEffortRow.session._switches[1] && gEffortRow.session._switches[1].reasoningEffort === "high",
    JSON.stringify(gEffortRow.session._switches)
  );
  check(
    "effortRow-restore-provider-pinned",
    gEffortRow.session._switches[1] && gEffortRow.session._switches[1].providerId === PID,
    JSON.stringify(gEffortRow.session._switches)
  );
  check(
    "effortRow-restore-model-bare",
    gEffortRow.session._switches[1] && gEffortRow.session._switches[1].modelId === SPARK_SHORT,
    JSON.stringify(gEffortRow.session._switches)
  );
  gEffortRow.extNs.setDbRowReader(null);

  // ---- L-07 WAL reader: committed row readable under a held write txn (real DB) ----
  const walDir = mkdtempSync(join(tmpdir(), "guard-wal-"));
  const walPath = join(walDir, "sessions.db");
  let walWriter = null;
  let gWal = null;
  try {
    {
      const _walInitDb = new DatabaseSync(walPath);
      _walInitDb.exec("PRAGMA journal_mode=WAL");
      _walInitDb.exec("CREATE TABLE sessions(id TEXT PRIMARY KEY, model TEXT, provider_id TEXT, reasoning_effort TEXT)");
      _walInitDb.prepare("INSERT INTO sessions(id, model, provider_id, reasoning_effort) VALUES (?, ?, ?, ?)").run("test-session-id", SPARK_SHORT, PID, null);
      _walInitDb.close();
    }
    walWriter = new DatabaseSync(walPath);
    walWriter.exec("BEGIN IMMEDIATE");
    walWriter.prepare("UPDATE sessions SET provider_id = ?, reasoning_effort = ? WHERE id = ?").run("uncommitted-foreign", "low", "test-session-id");
    gWal = await createGuard({
      env: { COMPACTION_GUARD_SESSIONS_DB: walPath },
      live: { modelId: SPARK_SHORT, reasoningEffort: "max" },
    });
    gWal.extNs.setDbRowReader(null);
    gWal.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "wal1", model: SPARK_SHORT } });
    gWal.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "wal1", success: false, error: "boom-wal" } });
    const walSwapped = await waitFor(async () => isSwapped(await gWal.status()));
    const walStatus = await gWal.status();
    check(
      "wal-swap-decision-sessions-db",
      walSwapped === true && /^- last decision: \S+ swapped \(via sessions-db; boom-wal\)$/m.test(walStatus),
      walStatus
    );
    check(
      "wal-swap-calls-fallback",
      walSwapped === true && gWal.session._switches.length === 1 && gWal.session._switches[0].modelId === DEEP,
      JSON.stringify(gWal.session._switches)
    );
    check("wal-no-db-error-log", walSwapped === true && !hasLog(gWal.session, "sessions DB read failed"), logsText(gWal.session));
  } finally {
    try {
      if (walWriter) walWriter.exec("ROLLBACK");
    } catch {}
    try {
      if (walWriter) walWriter.close();
    } catch {}
    try {
      if (gWal) gWal.extNs.setDbRowReader(null);
    } catch {}
    try {
      rmSync(walDir, { recursive: true, force: true });
    } catch {}
  }

  // ---- L-08/L-09 bare-live DB gate: adoption blocked (foreign row) ----
  const gBareAdoptBlocked = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gBareAdoptBlocked.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bab1", model: SPARK } });
  gBareAdoptBlocked.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bab1", success: false, error: "boom-bab1" } });
  const babQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gBareAdoptBlocked.status())
  );
  check(
    "bareAdoptBlocked-setup-swap-queued-line",
    babQueued === true && /^- swap queued: deepseek-v4\.1-flash/m.test(await gBareAdoptBlocked.status()),
    await gBareAdoptBlocked.status()
  );
  let babCalls = 0;
  gBareAdoptBlocked.extNs.setDbRowReader(() => {
    babCalls++;
    return { model: FALLBACK_SHORT, provider_id: "foreign-pid" };
  });
  gBareAdoptBlocked.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gBareAdoptBlocked.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bab2", model: FALLBACK_SHORT } });
  gBareAdoptBlocked.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bab2", success: false, error: "boom-bab2" } });
  const babDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(.*not attributable to pending swap; pending dropped\)$/m.test(await gBareAdoptBlocked.status())
  );
  const babStatus = await gBareAdoptBlocked.status();
  check(
    "bareAdoptBlocked-decision-line",
    babDecided === true && /^- last decision: \S+ stand-down \(.*not attributable to pending swap; pending dropped\)$/m.test(babStatus),
    babStatus
  );
  check("bareAdoptBlocked-not-swapped", !isSwapped(babStatus), babStatus);
  check("bareAdoptBlocked-pending-dropped", !/^- swap queued:/m.test(babStatus), babStatus);
  check("bareAdoptBlocked-consulted-db", babCalls >= 1, `dbCalls=${babCalls}`);
  check(
    "bareAdoptBlocked-one-switch-call",
    gBareAdoptBlocked.session._switches.length === 1,
    JSON.stringify(gBareAdoptBlocked.session._switches)
  );
  gBareAdoptBlocked.extNs.setDbRowReader(null);

  // ---- L-08/L-09 bare-live DB gate: adoption allowed (our row) ----
  const gBareAdoptAllowed = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gBareAdoptAllowed.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "baa1", model: SPARK } });
  gBareAdoptAllowed.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "baa1", success: false, error: "boom-baa1" } });
  const baaQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gBareAdoptAllowed.status())
  );
  check(
    "bareAdoptAllowed-setup-swap-queued-line",
    baaQueued === true && /^- swap queued: deepseek-v4\.1-flash/m.test(await gBareAdoptAllowed.status()),
    await gBareAdoptAllowed.status()
  );
  let baaCalls = 0;
  gBareAdoptAllowed.extNs.setDbRowReader(() => {
    baaCalls++;
    return { model: FALLBACK_SHORT, provider_id: PID };
  });
  gBareAdoptAllowed.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gBareAdoptAllowed.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "baa2", model: FALLBACK_SHORT } });
  gBareAdoptAllowed.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "baa2", success: false, error: "boom-baa2" } });
  const baaAdopted = await waitFor(async () =>
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(await gBareAdoptAllowed.status())
  );
  const baaStatus = await gBareAdoptAllowed.status();
  check("bareAdoptAllowed-swapped", baaAdopted === true && isSwapped(baaStatus), baaStatus);
  check(
    "bareAdoptAllowed-decision-line",
    baaAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(baaStatus),
    baaStatus
  );
  check("bareAdoptAllowed-consulted-db", baaCalls >= 1, `dbCalls=${baaCalls}`);
  check(
    "bareAdoptAllowed-no-extra-switch",
    gBareAdoptAllowed.session._switches.length === 1,
    JSON.stringify(gBareAdoptAllowed.session._switches)
  );
  gBareAdoptAllowed.extNs.setDbRowReader(null);

  // ---- L-08/L-09 bare-live DB gate: restore blocked (foreign row) ----
  const gBareRestoreBlocked = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gBareRestoreBlocked.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "brb1", model: SPARK } });
  gBareRestoreBlocked.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "brb1", success: false, error: "boom-brb1" } });
  const brbSetup = await waitFor(async () => isSwapped(await gBareRestoreBlocked.status()));
  check("bareRestoreBlocked-setup-swapped", brbSetup === true, await gBareRestoreBlocked.status());
  let brbCalls = 0;
  gBareRestoreBlocked.extNs.setDbRowReader(() => {
    brbCalls++;
    return { model: FALLBACK_SHORT, provider_id: "foreign-pid" };
  });
  gBareRestoreBlocked.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gBareRestoreBlocked.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "brb2", model: DEEP } });
  gBareRestoreBlocked.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "brb2", success: true, model: DEEP } });
  const brbDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(expected fallback but live model is deepseek-v4\.1-flash\)$/m.test(await gBareRestoreBlocked.status())
  );
  const brbStatus = await gBareRestoreBlocked.status();
  check(
    "bareRestoreBlocked-decision-expected-fallback",
    brbDecided === true && /^- last decision: \S+ stand-down \(expected fallback but live model is deepseek-v4\.1-flash\)$/m.test(brbStatus),
    brbStatus
  );
  check(
    "bareRestoreBlocked-no-restore-switch",
    gBareRestoreBlocked.session._switches.length === 1,
    JSON.stringify(gBareRestoreBlocked.session._switches)
  );
  check(
    "bareRestoreBlocked-swap-retired-armed",
    isArmed(brbStatus) && !isSwapped(brbStatus) && !/^- swap queued:/m.test(brbStatus),
    brbStatus
  );
  check("bareRestoreBlocked-consulted-db", brbCalls >= 1, `dbCalls=${brbCalls}`);
  gBareRestoreBlocked.extNs.setDbRowReader(null);

  // ---- L-08/L-09 bare-live DB gate: restore allowed-unknown (DB throws) ----
  const gBareRestoreUnknown = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gBareRestoreUnknown.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bru1", model: SPARK } });
  gBareRestoreUnknown.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bru1", success: false, error: "boom-bru1" } });
  const bruSetup = await waitFor(async () => isSwapped(await gBareRestoreUnknown.status()));
  check("bareRestoreUnknown-setup-swapped", bruSetup === true, await gBareRestoreUnknown.status());
  let bruCalls = 0;
  gBareRestoreUnknown.extNs.setDbRowReader(() => {
    bruCalls++;
    throw new Error("boom-db-unknown");
  });
  gBareRestoreUnknown.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gBareRestoreUnknown.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bru2", model: DEEP } });
  gBareRestoreUnknown.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bru2", success: true, model: DEEP } });
  const bruArmed = await waitFor(async () => {
    const s = await gBareRestoreUnknown.status();
    return isArmed(s) && !isSwapped(s);
  });
  const bruStatus = await gBareRestoreUnknown.status();
  check(
    "bareRestoreUnknown-restores-anyway",
    bruArmed === true &&
      gBareRestoreUnknown.session._switches.length === 2 &&
      gBareRestoreUnknown.session._switches[1].modelId === SPARK,
    `${JSON.stringify(gBareRestoreUnknown.session._switches)} ${bruStatus}`
  );
  check(
    "bareRestoreUnknown-decision-restored",
    /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(bruStatus),
    bruStatus
  );
  check("bareRestoreUnknown-consulted-db", bruCalls >= 1, `dbCalls=${bruCalls}`);
  gBareRestoreUnknown.extNs.setDbRowReader(null);

  // ---- L-13 foreign bare-fallback wording: stand-down, belongs to another provider ----
  const gForeignBareFb = await createGuard({ live: { modelId: FALLBACK_SHORT, providerId: "evil-pid", reasoningEffort: "max" } });
  gForeignBareFb.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "fbf1", model: FALLBACK_SHORT } });
  gForeignBareFb.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "fbf1", success: false, error: "boom-fbf" } });
  const fbfDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \([^)]*belongs to another provider[^)]*\)$/m.test(await gForeignBareFb.status())
  );
  const fbfStatus = await gForeignBareFb.status();
  check(
    "foreignBareFallback-decision-line",
    fbfDecided === true && /^- last decision: \S+ stand-down \([^)]*belongs to another provider[^)]*\)$/m.test(fbfStatus),
    fbfStatus
  );
  check("foreignBareFallback-not-noop-already-fallback", !/no-op \(already on the fallback\)/.test(fbfStatus), fbfStatus);
  check(
    "foreignBareFallback-no-switch",
    gForeignBareFb.session._switches.length === 0 && isArmed(fbfStatus) && !isSwapped(fbfStatus),
    `${JSON.stringify(gForeignBareFb.session._switches)} ${fbfStatus}`
  );

  // ---- L-14 swap retire on third-model change ----
  const gThirdRetire = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gThirdRetire.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "tmr1", model: SPARK } });
  gThirdRetire.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "tmr1", success: false, error: "boom-tmr1" } });
  const tmrSetup = await waitFor(async () => isSwapped(await gThirdRetire.status()));
  check("thirdModelRetire-setup-swapped", tmrSetup === true, await gThirdRetire.status());
  gThirdRetire.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gThirdRetire.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, previousModel: DEEP, previousProviderId: PID, providerId: PID, source: "model_command" },
  });
  const tmrDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(swap retired, model changed to mimo-v2\.6-pro while swapped\)$/m.test(await gThirdRetire.status())
  );
  const tmrStatus = await gThirdRetire.status();
  check(
    "thirdModelRetire-decision-line",
    tmrDecided === true && /^- last decision: \S+ stand-down \(swap retired, model changed to mimo-v2\.6-pro while swapped\)$/m.test(tmrStatus),
    tmrStatus
  );
  check(
    "thirdModelRetire-armed-not-swapped",
    isArmed(tmrStatus) && !isSwapped(tmrStatus),
    tmrStatus
  );
  check(
    "thirdModelRetire-no-restore-switch",
    gThirdRetire.session._switches.length === 1,
    JSON.stringify(gThirdRetire.session._switches)
  );

  // ---- L-15 id-less completion clears attempts ----
  const gIdless = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gIdless.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "idl1", model: SPARK } });
  gIdless.session.emit({ type: "session.compaction_complete", data: { success: true } });
  await gIdless.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "compaction failed on retry" });
  const idlDecided = await waitFor(async () =>
    /^- last decision: \S+ ignored \(no compaction attempt in flight\)$/m.test(await gIdless.status())
  );
  const idlStatus = await gIdless.status();
  check(
    "idlessCompletion-decision-line",
    idlDecided === true && /^- last decision: \S+ ignored \(no compaction attempt in flight\)$/m.test(idlStatus),
    idlStatus
  );
  check("idlessCompletion-no-switch", gIdless.session._switches.length === 0, JSON.stringify(gIdless.session._switches));
  check("idlessCompletion-armed-not-swapped", isArmed(idlStatus) && !isSwapped(idlStatus), idlStatus);
  check("idlessCompletion-no-failure-line", !/^- last failure:/m.test(idlStatus), idlStatus);

  // ---- L-12/B176 qualified-id attribution (providerId null) ----
  const gQual = await createGuard({ live: { modelId: SPARK, providerId: null, reasoningEffort: "medium" } });
  gQual.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "qual1", model: SPARK } });
  gQual.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "qual1", success: false, error: "boom-qual" } });
  const qualSwapped = await waitFor(async () => isSwapped(await gQual.status()));
  const qualSwapStatus = await gQual.status();
  check(
    "qualifiedId-swapped-via-qualified-id",
    qualSwapped === true &&
      /^- last decision: \S+ swapped \(via qualified-id; boom-qual\)$/m.test(qualSwapStatus) &&
      gQual.session._switches.length === 1 &&
      gQual.session._switches[0].modelId === DEEP,
    `${JSON.stringify(gQual.session._switches)} ${qualSwapStatus}`
  );
  gQual.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "qual2", model: DEEP } });
  gQual.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "qual2", success: true, model: DEEP } });
  const qualArmed = await waitFor(async () => {
    const s = await gQual.status();
    return isArmed(s) && !isSwapped(s);
  });
  const qualRestoreStatus = await gQual.status();
  check(
    "qualifiedId-restored-armed",
    qualArmed === true && isArmed(qualRestoreStatus) && !isSwapped(qualRestoreStatus),
    qualRestoreStatus
  );
  check(
    "qualifiedId-restore-model-qualified-origin",
    gQual.session._switches[1] && gQual.session._switches[1].modelId === SPARK,
    JSON.stringify(gQual.session._switches)
  );
  check(
    "qualifiedId-restore-provider-absent",
    !!gQual.session._switches[1] && gQual.session._switches[1].providerId === undefined,
    JSON.stringify(gQual.session._switches)
  );
  check(
    "qualifiedId-restore-effort-medium",
    gQual.session._switches[1] && gQual.session._switches[1].reasoningEffort === "medium",
    JSON.stringify(gQual.session._switches)
  );

  // ---- NEW-1 bare-unknown success keeps pending (mirrors failure path) ----
  // Deferred pending + bare fallback live + sessions-DB attribution unknown
  // (reader throws) on a compaction SUCCESS: pending must be kept with
  // pendingAfterSuccess set — not dropped as superseded elsewhere, no
  // adoption, no restore switch yet. A later success once the row
  // positively attributes to ours adopts + restores immediately.
  const gBareUnknownSuccess = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gBareUnknownSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "buk1", model: SPARK } });
  gBareUnknownSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "buk1", success: false, error: "boom-buk1" } });
  const bukQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gBareUnknownSuccess.status())
  );
  const bukSetupStatus = await gBareUnknownSuccess.status();
  check(
    "bareUnknownSuccessKeepsPending-setup-swap-queued-line",
    bukQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(bukSetupStatus),
    bukSetupStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-setup-one-switch-call",
    bukQueued === true && gBareUnknownSuccess.session._switches.length === 1,
    JSON.stringify(gBareUnknownSuccess.session._switches)
  );
  let bukCalls = 0;
  let bukThrows = true;
  gBareUnknownSuccess.extNs.setDbRowReader(() => {
    bukCalls++;
    if (bukThrows) throw new Error("boom-db-buk-unknown");
    return { model: FALLBACK_SHORT, provider_id: PID };
  });
  gBareUnknownSuccess.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gBareUnknownSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "buk2", model: FALLBACK_SHORT } });
  gBareUnknownSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "buk2", success: true, model: FALLBACK_SHORT } });
  const bukConsulted = await waitFor(() => bukCalls >= 1);
  const bukAfterSuccessStatus = await gBareUnknownSuccess.status();
  gBareUnknownSuccess.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-buk1", success: false, outcomeReason: "settle-marker-buk1" },
  });
  const bukMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-buk1\)$/m.test(await gBareUnknownSuccess.status())
  );
  const bukSettledStatus = await gBareUnknownSuccess.status();
  check(
    "bareUnknownSuccessKeepsPending-consulted-db",
    bukConsulted === true && bukCalls >= 1,
    `dbCalls=${bukCalls}`
  );
  check(
    "bareUnknownSuccessKeepsPending-queued-line-still-present",
    bukMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(bukSettledStatus),
    bukSettledStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-not-swapped",
    bukMarkerSettled === true && !isSwapped(bukSettledStatus),
    bukSettledStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-not-restored-decision",
    bukConsulted === true && !/^- last decision: \S+ restored \(/m.test(bukAfterSuccessStatus),
    bukAfterSuccessStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-decision-bare-unattributable-kept",
    bukConsulted === true &&
      /^- last decision: \S+ stand-down \(bare fallback unattributable; pending kept\)$/m.test(bukAfterSuccessStatus) &&
      !/session moved off pending model; pending dropped/.test(bukAfterSuccessStatus),
    bukAfterSuccessStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-no-restore-switch",
    bukMarkerSettled === true && gBareUnknownSuccess.session._switches.length === 1,
    JSON.stringify(gBareUnknownSuccess.session._switches)
  );
  const bukCallsAfterPhase1 = bukCalls;
  bukThrows = false;
  gBareUnknownSuccess.session._mode = "applied";
  gBareUnknownSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "buk3", model: FALLBACK_SHORT } });
  gBareUnknownSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "buk3", success: true, model: FALLBACK_SHORT } });
  const bukRestored = await waitFor(async () => {
    const s = await gBareUnknownSuccess.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gBareUnknownSuccess.session._switches.length === 2;
  });
  const bukFinalStatus = await gBareUnknownSuccess.status();
  check(
    "bareUnknownSuccessKeepsPending-restored-armed-not-swapped",
    bukRestored === true && isArmed(bukFinalStatus) && !isSwapped(bukFinalStatus),
    bukFinalStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-restored-no-queued-line",
    bukRestored === true && !/^- swap queued:/m.test(bukFinalStatus),
    bukFinalStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-restored-decision-line",
    bukRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(bukFinalStatus),
    bukFinalStatus
  );
  check(
    "bareUnknownSuccessKeepsPending-restored-two-switch-calls",
    bukRestored === true && gBareUnknownSuccess.session._switches.length === 2,
    JSON.stringify(gBareUnknownSuccess.session._switches)
  );
  check(
    "bareUnknownSuccessKeepsPending-restore-model-origin",
    gBareUnknownSuccess.session._switches[1] && gBareUnknownSuccess.session._switches[1].modelId === SPARK,
    JSON.stringify(gBareUnknownSuccess.session._switches)
  );
  check(
    "bareUnknownSuccessKeepsPending-restore-provider-pid",
    gBareUnknownSuccess.session._switches[1] && gBareUnknownSuccess.session._switches[1].providerId === PID,
    JSON.stringify(gBareUnknownSuccess.session._switches)
  );
  check(
    "bareUnknownSuccessKeepsPending-restored-consulted-db",
    bukRestored === true && bukCalls > bukCallsAfterPhase1,
    `dbCalls=${bukCalls} afterPhase1=${bukCallsAfterPhase1}`
  );
  gBareUnknownSuccess.extNs.setDbRowReader(null);

  // ---- NEW-1b. R3-3 bare-unknown success keeps pending; model_change drain restores ----
  // Same phase 1 as NEW-1, but the later adoption arrives as a model_change
  // drain (sdk, previousModel = origin) rather than a second success. That
  // drain must adopt with pendingAfterSuccess set by the bare-unknown
  // success branch, so the restore is enqueued immediately — no further
  // success/failure event. If PAS were not set, the session would sit
  // SWAPPED on the fallback after adoption.
  const gBareUnknownDrain = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gBareUnknownDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bud1", model: SPARK } });
  gBareUnknownDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bud1", success: false, error: "boom-bud1" } });
  const budQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gBareUnknownDrain.status())
  );
  const budSetupStatus = await gBareUnknownDrain.status();
  check(
    "bareUnknownDrainRestores-setup-swap-queued-line",
    budQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(budSetupStatus),
    budSetupStatus
  );
  check(
    "bareUnknownDrainRestores-setup-one-switch-call",
    budQueued === true && gBareUnknownDrain.session._switches.length === 1,
    JSON.stringify(gBareUnknownDrain.session._switches)
  );
  let budCalls = 0;
  gBareUnknownDrain.extNs.setDbRowReader(() => {
    budCalls++;
    throw new Error("boom-db-bud-unknown");
  });
  gBareUnknownDrain.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gBareUnknownDrain.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bud2", model: FALLBACK_SHORT } });
  gBareUnknownDrain.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bud2", success: true, model: FALLBACK_SHORT } });
  const budConsulted = await waitFor(() => budCalls >= 1);
  const budAfterSuccessStatus = await gBareUnknownDrain.status();
  gBareUnknownDrain.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-bud1", success: false, outcomeReason: "settle-marker-bud1" },
  });
  const budMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-bud1\)$/m.test(await gBareUnknownDrain.status())
  );
  const budSettledStatus = await gBareUnknownDrain.status();
  check(
    "bareUnknownDrainRestores-consulted-db",
    budConsulted === true && budCalls >= 1,
    `dbCalls=${budCalls}`
  );
  check(
    "bareUnknownDrainRestores-decision-bare-unattributable-kept",
    budConsulted === true &&
      /^- last decision: \S+ stand-down \(bare fallback unattributable; pending kept\)$/m.test(budAfterSuccessStatus) &&
      !/session moved off pending model; pending dropped/.test(budAfterSuccessStatus),
    budAfterSuccessStatus
  );
  check(
    "bareUnknownDrainRestores-phase1-queued-line-still-present",
    budMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(budSettledStatus),
    budSettledStatus
  );
  check(
    "bareUnknownDrainRestores-phase1-not-swapped",
    budMarkerSettled === true && !isSwapped(budSettledStatus),
    budSettledStatus
  );
  check(
    "bareUnknownDrainRestores-phase1-no-restore-switch",
    budMarkerSettled === true && gBareUnknownDrain.session._switches.length === 1,
    JSON.stringify(gBareUnknownDrain.session._switches)
  );
  // Guard drain arrives as model_change (sdk, previousModel = origin) while
  // live is still the bare fallback and the DB stub still throws (unknown).
  // Adoption via model_change + PAS must enqueue the restore immediately,
  // with no further compaction event.
  gBareUnknownDrain.session._mode = "applied";
  gBareUnknownDrain.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, previousModel: SPARK, previousProviderId: PID, providerId: PID, source: "sdk" },
  });
  const budDrained = await waitFor(async () => {
    const s = await gBareUnknownDrain.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gBareUnknownDrain.session._switches.length === 2;
  });
  const budFinalStatus = await gBareUnknownDrain.status();
  check(
    "bareUnknownDrainRestores-drained-restored-armed-not-swapped",
    budDrained === true && isArmed(budFinalStatus) && !isSwapped(budFinalStatus),
    budFinalStatus
  );
  check(
    "bareUnknownDrainRestores-drained-no-queued-line",
    budDrained === true && !/^- swap queued:/m.test(budFinalStatus),
    budFinalStatus
  );
  check(
    "bareUnknownDrainRestores-drained-restored-decision-line",
    budDrained === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(budFinalStatus),
    budFinalStatus
  );
  check(
    "bareUnknownDrainRestores-adopted-log-restoring-immediately",
    budDrained === true && hasLog(gBareUnknownDrain.session, "restoring muse-spark-1.3-contributor immediately"),
    logsText(gBareUnknownDrain.session)
  );
  check(
    "bareUnknownDrainRestores-restore-two-switch-calls",
    budDrained === true && gBareUnknownDrain.session._switches.length === 2,
    JSON.stringify(gBareUnknownDrain.session._switches)
  );
  check(
    "bareUnknownDrainRestores-restore-switch-model-origin",
    budDrained === true && gBareUnknownDrain.session._switches[1] && gBareUnknownDrain.session._switches[1].modelId === SPARK,
    JSON.stringify(gBareUnknownDrain.session._switches)
  );
  check(
    "bareUnknownDrainRestores-restore-switch-provider-pid",
    budDrained === true && gBareUnknownDrain.session._switches[1] && gBareUnknownDrain.session._switches[1].providerId === PID,
    JSON.stringify(gBareUnknownDrain.session._switches)
  );
  gBareUnknownDrain.extNs.setDbRowReader(null);

  // ---- NEW-2 bareAttribution "foreign" requires row short-match ----
  // Row attributes a DIFFERENT short model to a foreign provider: that is
  // not positive attribution of the bare fallback live model elsewhere, so
  // the failure-path adoption gate must keep pending (unknown), not drop.
  const gBareForeignMismatch = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gBareForeignMismatch.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bfm1", model: SPARK } });
  gBareForeignMismatch.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bfm1", success: false, error: "boom-bfm1" } });
  const bfmQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gBareForeignMismatch.status())
  );
  const bfmSetupStatus = await gBareForeignMismatch.status();
  check(
    "bareForeignMismatchKeepsPending-setup-swap-queued-line",
    bfmQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(bfmSetupStatus),
    bfmSetupStatus
  );
  check(
    "bareForeignMismatchKeepsPending-setup-one-switch-call",
    bfmQueued === true && gBareForeignMismatch.session._switches.length === 1,
    JSON.stringify(gBareForeignMismatch.session._switches)
  );
  let bfmCalls = 0;
  gBareForeignMismatch.extNs.setDbRowReader(() => {
    bfmCalls++;
    return { model: "some-other-model", provider_id: "foreign-pid" };
  });
  gBareForeignMismatch.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gBareForeignMismatch.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bfm2", model: FALLBACK_SHORT } });
  gBareForeignMismatch.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bfm2", success: false, error: "boom-bfm2", model: FALLBACK_SHORT } });
  const bfmSettled = await waitFor(async () => {
    const s = await gBareForeignMismatch.status();
    return (
      /bare fallback unattributable; pending kept/.test(s) ||
      /not attributable to pending swap; pending dropped/.test(s)
    );
  });
  const bfmStatus = await gBareForeignMismatch.status();
  check(
    "bareForeignMismatchKeepsPending-decision-pending-kept",
    bfmSettled === true && /^- last decision: \S+ stand-down \(bare fallback unattributable; pending kept\)$/m.test(bfmStatus),
    bfmStatus
  );
  check(
    "bareForeignMismatchKeepsPending-queued-line-still-present",
    bfmSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(bfmStatus),
    bfmStatus
  );
  check(
    "bareForeignMismatchKeepsPending-not-swapped",
    bfmSettled === true && !isSwapped(bfmStatus),
    bfmStatus
  );
  check(
    "bareForeignMismatchKeepsPending-no-extra-switch",
    bfmSettled === true && gBareForeignMismatch.session._switches.length === 1,
    JSON.stringify(gBareForeignMismatch.session._switches)
  );
  check(
    "bareForeignMismatchKeepsPending-consulted-db",
    bfmSettled === true && bfmCalls >= 1,
    `dbCalls=${bfmCalls}`
  );
  gBareForeignMismatch.extNs.setDbRowReader(null);

  // ---- G1-a. expired unverified pending adopts at expiry via live check (failure) ----
  // Unverified pending (switch sent, verify-time live still the origin, mode
  // "stale" per the 1c story) then applies silently: live becomes the
  // attributed fallback with no model_change observed. Sitting past the
  // 15-minute pending TTL, the next failure must adopt the expired pending
  // into swap (decision "adopted deferred fallback switch via live model
  // check", SWAPPED from the origin, no new fallback switchTo, queued line
  // gone) instead of prune-dropping it and stranding the session on the
  // fallback, unmanaged and still "armed".
  const gExpiredAdoptFailure = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "stale" });
  gExpiredAdoptFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ea1", model: SPARK } });
  gExpiredAdoptFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ea1", success: false, error: "boom-ea1" } });
  const eaDecided = await waitFor(async () =>
    /^- last decision: \S+ stand-down \(swap did not apply: live model is c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor \(c54b9653-0828-4c58-9a6f-bc67320cfea8\), not c54b9653-0828-4c58-9a6f-bc67320cfea8\/deepseek-v4\.1-flash\)$/m.test(await gExpiredAdoptFailure.status())
  );
  const eaSetupStatus = await gExpiredAdoptFailure.status();
  check(
    "expiredAdoptFailure-setup-decision-line",
    eaDecided === true &&
      /^- last decision: \S+ stand-down \(swap did not apply: live model is c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor \(c54b9653-0828-4c58-9a6f-bc67320cfea8\), not c54b9653-0828-4c58-9a6f-bc67320cfea8\/deepseek-v4\.1-flash\)$/m.test(eaSetupStatus),
    eaSetupStatus
  );
  check(
    "expiredAdoptFailure-setup-queued-unverified-line",
    eaDecided === true &&
      isArmed(eaSetupStatus) &&
      !isSwapped(eaSetupStatus) &&
      /^- swap queued: deepseek-v4\.1-flash switch unverified; adopts if it applies \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(eaSetupStatus),
    eaSetupStatus
  );
  check(
    "expiredAdoptFailure-setup-one-switch-call",
    eaDecided === true && gExpiredAdoptFailure.session._switches.length === 1 && gExpiredAdoptFailure.session._switches[0].modelId === DEEP,
    JSON.stringify(gExpiredAdoptFailure.session._switches)
  );
  gExpiredAdoptFailure.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  const realNowEa = Date.now;
  Date.now = () => realNowEa() + 16 * 60 * 1000;
  try {
    gExpiredAdoptFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ea2", model: DEEP } });
    gExpiredAdoptFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ea2", success: false, error: "boom-ea2" } });
    const eaAdopted = await waitFor(async () =>
      /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(await gExpiredAdoptFailure.status())
    );
    const eaAdoptStatus = await gExpiredAdoptFailure.status();
    check(
      "expiredAdoptFailure-adopted-decision-line",
      eaAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(eaAdoptStatus),
      eaAdoptStatus
    );
    check(
      "expiredAdoptFailure-adopted-swapped-from-origin",
      eaAdopted === true &&
        isSwapped(eaAdoptStatus) &&
        /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(eaAdoptStatus),
      eaAdoptStatus
    );
    check(
      "expiredAdoptFailure-adopted-no-queued-line",
      eaAdopted === true && !/^- swap queued:/m.test(eaAdoptStatus),
      eaAdoptStatus
    );
    check(
      "expiredAdoptFailure-adopted-no-new-fallback-switch",
      eaAdopted === true && gExpiredAdoptFailure.session._switches.length === 1 && gExpiredAdoptFailure.session._switches[0].modelId === DEEP,
      JSON.stringify(gExpiredAdoptFailure.session._switches)
    );
    gExpiredAdoptFailure.session._mode = "applied";
    gExpiredAdoptFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ea3", model: DEEP } });
    gExpiredAdoptFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ea3", success: true, model: DEEP } });
    const eaRestored = await waitFor(async () => {
      const s = await gExpiredAdoptFailure.status();
      return isArmed(s) && !isSwapped(s) && gExpiredAdoptFailure.session._switches.length === 2;
    });
    const eaRestoreStatus = await gExpiredAdoptFailure.status();
    check(
      "expiredAdoptFailure-restored-armed",
      eaRestored === true && isArmed(eaRestoreStatus) && !isSwapped(eaRestoreStatus),
      eaRestoreStatus
    );
    check(
      "expiredAdoptFailure-restored-decision-line",
      eaRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(eaRestoreStatus),
      eaRestoreStatus
    );
    check(
      "expiredAdoptFailure-restore-switch-origin-pid",
      eaRestored === true &&
        gExpiredAdoptFailure.session._switches[1] &&
        gExpiredAdoptFailure.session._switches[1].modelId === SPARK &&
        gExpiredAdoptFailure.session._switches[1].providerId === PID,
      JSON.stringify(gExpiredAdoptFailure.session._switches)
    );
  } finally {
    Date.now = realNowEa;
  }

  // ---- G1-b. expired deferred pending adopts at expiry and restores in the same success event ----
  // Deferred pending applies silently (live becomes the attributed fallback,
  // no model_change) and sits past the TTL. The next success must adopt the
  // expired pending via the live check and fall through to restore in that
  // same event: restore switchTo to the origin+PID, final status armed (not
  // SWAPPED, no queued line), decision restored — never a dropped pending
  // leaving the session on the fallback with status "armed".
  const gExpiredAdoptSuccess = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gExpiredAdoptSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "eas1", model: SPARK } });
  gExpiredAdoptSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "eas1", success: false, error: "boom-eas1" } });
  const easQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gExpiredAdoptSuccess.status())
  );
  const easSetupStatus = await gExpiredAdoptSuccess.status();
  check(
    "expiredAdoptSuccess-setup-swap-queued-line",
    easQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(easSetupStatus),
    easSetupStatus
  );
  check(
    "expiredAdoptSuccess-setup-one-switch-call",
    easQueued === true && gExpiredAdoptSuccess.session._switches.length === 1 && gExpiredAdoptSuccess.session._switches[0].modelId === DEEP,
    JSON.stringify(gExpiredAdoptSuccess.session._switches)
  );
  gExpiredAdoptSuccess.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gExpiredAdoptSuccess.session._mode = "applied";
  const realNowEas = Date.now;
  Date.now = () => realNowEas() + 16 * 60 * 1000;
  try {
    gExpiredAdoptSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "eas2", model: DEEP } });
    gExpiredAdoptSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "eas2", success: true, model: DEEP } });
    const easRestored = await waitFor(async () => {
      const s = await gExpiredAdoptSuccess.status();
      return (
        isArmed(s) &&
        !isSwapped(s) &&
        !/^- swap queued:/m.test(s) &&
        gExpiredAdoptSuccess.session._switches.length === 2 &&
        /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(s)
      );
    });
    const easStatus = await gExpiredAdoptSuccess.status();
    check(
      "expiredAdoptSuccess-restored-decision-line",
      easRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(easStatus),
      easStatus
    );
    check(
      "expiredAdoptSuccess-final-armed-not-swapped",
      easRestored === true && isArmed(easStatus) && !isSwapped(easStatus),
      easStatus
    );
    check(
      "expiredAdoptSuccess-no-queued-line",
      easRestored === true && !/^- swap queued:/m.test(easStatus),
      easStatus
    );
    check(
      "expiredAdoptSuccess-restore-switch-origin",
      easRestored === true && gExpiredAdoptSuccess.session._switches[1] && gExpiredAdoptSuccess.session._switches[1].modelId === SPARK,
      JSON.stringify(gExpiredAdoptSuccess.session._switches)
    );
    check(
      "expiredAdoptSuccess-restore-switch-provider-pid",
      easRestored === true && gExpiredAdoptSuccess.session._switches[1] && gExpiredAdoptSuccess.session._switches[1].providerId === PID,
      JSON.stringify(gExpiredAdoptSuccess.session._switches)
    );
    check(
      "expiredAdoptSuccess-no-fallback-switch-added",
      easRestored === true &&
        gExpiredAdoptSuccess.session._switches.length === 2 &&
        gExpiredAdoptSuccess.session._switches[0].modelId === DEEP,
      JSON.stringify(gExpiredAdoptSuccess.session._switches)
    );
  } finally {
    Date.now = realNowEas;
  }

  // ---- G1-c. expired pending with foreign fallback live still drops (failure) ----
  // Same expiry posture as G1-a/G1-b, but the live fallback is positively
  // foreign ("other-pid/deepseek-v4.1-flash" @ other-pid): expiry must NOT
  // adopt it. The pending drops with the existing expired-drop decision, no
  // SWAPPED, no queued line, and no new switch call. Marker settle (2w
  // pattern): the expired decision is captured before the marker overwrites
  // lastDecision, and the drop invariants are gated on the marker settle so
  // they pass/fail on the completed failure handling, not on the wording.
  const gExpiredForeignDrops = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gExpiredForeignDrops.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "efd1", model: SPARK } });
  gExpiredForeignDrops.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "efd1", success: false, error: "boom-efd1" } });
  const efdQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gExpiredForeignDrops.status())
  );
  const efdSetupStatus = await gExpiredForeignDrops.status();
  check(
    "expiredForeignDrops-setup-swap-queued-line",
    efdQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(efdSetupStatus),
    efdSetupStatus
  );
  check(
    "expiredForeignDrops-setup-one-switch-call",
    efdQueued === true && gExpiredForeignDrops.session._switches.length === 1 && gExpiredForeignDrops.session._switches[0].modelId === DEEP,
    JSON.stringify(gExpiredForeignDrops.session._switches)
  );
  gExpiredForeignDrops.session._live = { modelId: "other-pid/deepseek-v4.1-flash", providerId: "other-pid", reasoningEffort: "max" };
  const realNowEfd = Date.now;
  Date.now = () => realNowEfd() + 16 * 60 * 1000;
  try {
    gExpiredForeignDrops.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "efd2", model: "other-pid/deepseek-v4.1-flash" } });
    gExpiredForeignDrops.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "efd2", success: false, error: "boom-efd2" } });
    // Capture the expired decision before the marker below overwrites
    // lastDecision; the pin is asserted gated on the marker settle.
    const efdExpiredDecided = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gExpiredForeignDrops.status())
    );
    const efdExpiredStatus = await gExpiredForeignDrops.status();
    gExpiredForeignDrops.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-efd1", success: false, outcomeReason: "settle-marker-efd1" },
    });
    const efdMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-efd1\)$/m.test(await gExpiredForeignDrops.status())
    );
    const efdStatus = await gExpiredForeignDrops.status();
    check(
      "expiredForeignDrops-expired-decision-line",
      efdMarkerSettled === true &&
        efdExpiredDecided === true &&
        /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(efdExpiredStatus),
      efdExpiredStatus
    );
    check(
      "expiredForeignDrops-not-adopted-not-swapped",
      efdMarkerSettled === true && !isSwapped(efdStatus),
      efdStatus
    );
    check(
      "expiredForeignDrops-pending-dropped-no-queued-line",
      efdMarkerSettled === true && !/^- swap queued:/m.test(efdStatus),
      efdStatus
    );
    check(
      "expiredForeignDrops-no-switch-call",
      efdMarkerSettled === true && gExpiredForeignDrops.session._switches.length === 1 && gExpiredForeignDrops.session._switches[0].modelId === DEEP,
      JSON.stringify(gExpiredForeignDrops.session._switches)
    );
  } finally {
    Date.now = realNowEfd;
  }

  // ---- G1-d. expired pending with bare-unknown live adopts at expiry (failure) ----
  // Deferred pending applies silently as the BARE fallback short (no
  // providerId) and the sessions DB stub throws (attribution unknown, not
  // foreign). Past the TTL, the next failure must adopt: bare live with
  // DB attribution unknown is still "our fallback" (fail-safe split —
  // only positive foreign attribution blocks adoption), so SWAPPED from
  // the origin with the adopted decision and no new fallback switchTo.
  const gExpiredBareUnknownAdopts = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gExpiredBareUnknownAdopts.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ebu1", model: SPARK } });
  gExpiredBareUnknownAdopts.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ebu1", success: false, error: "boom-ebu1" } });
  const ebuQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gExpiredBareUnknownAdopts.status())
  );
  const ebuSetupStatus = await gExpiredBareUnknownAdopts.status();
  check(
    "expiredBareUnknownAdopts-setup-swap-queued-line",
    ebuQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ebuSetupStatus),
    ebuSetupStatus
  );
  check(
    "expiredBareUnknownAdopts-setup-one-switch-call",
    ebuQueued === true && gExpiredBareUnknownAdopts.session._switches.length === 1 && gExpiredBareUnknownAdopts.session._switches[0].modelId === DEEP,
    JSON.stringify(gExpiredBareUnknownAdopts.session._switches)
  );
  let ebuCalls = 0;
  gExpiredBareUnknownAdopts.extNs.setDbRowReader(() => {
    ebuCalls++;
    throw new Error("boom-db-ebu-unknown");
  });
  gExpiredBareUnknownAdopts.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  const realNowEbu = Date.now;
  Date.now = () => realNowEbu() + 16 * 60 * 1000;
  try {
    gExpiredBareUnknownAdopts.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ebu2", model: FALLBACK_SHORT } });
    gExpiredBareUnknownAdopts.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ebu2", success: false, error: "boom-ebu2" } });
    const ebuAdopted = await waitFor(async () =>
      /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(await gExpiredBareUnknownAdopts.status())
    );
    const ebuAdoptStatus = await gExpiredBareUnknownAdopts.status();
    check(
      "expiredBareUnknownAdopts-adopted-decision-line",
      ebuAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(ebuAdoptStatus),
      ebuAdoptStatus
    );
    check(
      "expiredBareUnknownAdopts-adopted-swapped-from-origin",
      ebuAdopted === true &&
        isSwapped(ebuAdoptStatus) &&
        /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(ebuAdoptStatus),
      ebuAdoptStatus
    );
    check(
      "expiredBareUnknownAdopts-adopted-no-queued-line",
      ebuAdopted === true && !/^- swap queued:/m.test(ebuAdoptStatus),
      ebuAdoptStatus
    );
    check(
      "expiredBareUnknownAdopts-no-new-fallback-switch",
      ebuAdopted === true && gExpiredBareUnknownAdopts.session._switches.length === 1 && gExpiredBareUnknownAdopts.session._switches[0].modelId === DEEP,
      JSON.stringify(gExpiredBareUnknownAdopts.session._switches)
    );
    check(
      "expiredBareUnknownAdopts-consulted-db",
      ebuCalls >= 1,
      `dbCalls=${ebuCalls}`
    );
  } finally {
    Date.now = realNowEbu;
  }
  gExpiredBareUnknownAdopts.extNs.setDbRowReader(null);

  // ---- GATE2-1 O1. orphan adopted on drain after success-path expiry drop; immediate restore ----
  // Deferred pending from SPARK, then a success on the ORIGIN past the
  // 15-minute pending TTL (live still SPARK/PID): the expired-drop decision
  // fires and no queued line remains, but the dropped pending is remembered
  // as an orphan (15-minute orphan TTL from the drop) with afterSuccess set
  // by that success. A later attributable model_change drain (live on the
  // qualified fallback) must adopt the orphan into swap and restore
  // IMMEDIATELY on the drain — no further compaction event (mirrors the
  // adopt+restore checks in bareUnknownDrainRestores). switches[0] is the
  // original DEEP deferred attempt; switches[1] is the immediate restore.
  const gOrphanSuccessPrune = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanSuccessPrune.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "odS1", model: SPARK } });
  gOrphanSuccessPrune.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "odS1", success: false, error: "boom-odS1" } });
  const odSQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanSuccessPrune.status())
  );
  const odSSetupStatus = await gOrphanSuccessPrune.status();
  check(
    "orphanDrainAfterSuccessPrune-setup-swap-queued-line",
    odSQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(odSSetupStatus),
    odSSetupStatus
  );
  check(
    "orphanDrainAfterSuccessPrune-setup-one-switch-call-deferred-fallback",
    odSQueued === true && gOrphanSuccessPrune.session._switches.length === 1 && gOrphanSuccessPrune.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanSuccessPrune.session._switches)
  );
  const realNowOdS = Date.now;
  Date.now = () => realNowOdS() + 16 * 60 * 1000;
  try {
    // +16min success still on the ORIGIN (live remains SPARK/PID): expiry drop.
    gOrphanSuccessPrune.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "odS2", model: SPARK } });
    gOrphanSuccessPrune.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "odS2", success: true, model: SPARK } });
    const odSExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanSuccessPrune.status())
    );
    const odSExpiredStatus = await gOrphanSuccessPrune.status();
    check(
      "orphanDrainAfterSuccessPrune-expired-drop-decision-line",
      odSExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(odSExpiredStatus),
      odSExpiredStatus
    );
    check(
      "orphanDrainAfterSuccessPrune-expired-drop-no-queued-line",
      odSExpired === true && !/^- swap queued:/m.test(odSExpiredStatus),
      odSExpiredStatus
    );
    // Drain arrives within the orphan TTL (clock still at drop +16min):
    // live is now the qualified fallback and the mode applies switches.
    // No further compaction event is emitted after this drain.
    gOrphanSuccessPrune.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanSuccessPrune.session._mode = "applied";
    gOrphanSuccessPrune.session.emit({
      type: "session.model_change",
      data: { newModel: DEEP, providerId: PID, previousModel: SPARK, previousProviderId: PID, source: "sdk" },
    });
    // switches===2 guards the post-drop armed transient: armed/not-swapped/
    // no-queued also holds right after the expiry drop (switches===1 there).
    const odSDrained = await waitFor(async () => {
      const s = await gOrphanSuccessPrune.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gOrphanSuccessPrune.session._switches.length === 2;
    });
    const odSFinalStatus = await gOrphanSuccessPrune.status();
    check(
      "orphanDrainAfterSuccessPrune-drained-restored-armed-not-swapped",
      odSDrained === true && isArmed(odSFinalStatus) && !isSwapped(odSFinalStatus),
      odSFinalStatus
    );
    check(
      "orphanDrainAfterSuccessPrune-drained-no-queued-line",
      odSDrained === true && !/^- swap queued:/m.test(odSFinalStatus),
      odSFinalStatus
    );
    check(
      "orphanDrainAfterSuccessPrune-drained-restored-decision-line",
      odSDrained === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(odSFinalStatus),
      odSFinalStatus
    );
    check(
      "orphanDrainAfterSuccessPrune-adopted-log-restoring-immediately",
      odSDrained === true && hasLog(gOrphanSuccessPrune.session, "restoring muse-spark-1.3-contributor immediately"),
      logsText(gOrphanSuccessPrune.session)
    );
    check(
      "orphanDrainAfterSuccessPrune-restore-two-switch-calls",
      odSDrained === true && gOrphanSuccessPrune.session._switches.length === 2,
      JSON.stringify(gOrphanSuccessPrune.session._switches)
    );
    check(
      "orphanDrainAfterSuccessPrune-first-switch-deferred-fallback",
      odSDrained === true && gOrphanSuccessPrune.session._switches[0] && gOrphanSuccessPrune.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanSuccessPrune.session._switches)
    );
    check(
      "orphanDrainAfterSuccessPrune-restore-switch-model-origin",
      odSDrained === true && gOrphanSuccessPrune.session._switches[1] && gOrphanSuccessPrune.session._switches[1].modelId === SPARK,
      JSON.stringify(gOrphanSuccessPrune.session._switches)
    );
    check(
      "orphanDrainAfterSuccessPrune-restore-switch-provider-pid",
      odSDrained === true && gOrphanSuccessPrune.session._switches[1] && gOrphanSuccessPrune.session._switches[1].providerId === PID,
      JSON.stringify(gOrphanSuccessPrune.session._switches)
    );
  } finally {
    Date.now = realNowOdS;
  }

  // ---- GATE2-1 O2. orphan adopted on drain after foreign-drop expiry; SWAPPED until success ----
  // Deferred pending from SPARK, then a +16min failure with a positively
  // foreign qualified fallback live: terminal expired drop. The orphan
  // (afterSuccess=false) must adopt on a later attributable model_change
  // drain into SWAPPED — with NO immediate restore on the drain — and a
  // subsequent success must then restore to SPARK/PID. The SWAPPED pin is
  // taken on the post-marker status (pre-marker status is captured only
  // for the adopted decision wording the marker overwrites).
  const gOrphanForeignDrop = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanForeignDrop.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "odF1", model: SPARK } });
  gOrphanForeignDrop.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "odF1", success: false, error: "boom-odF1" } });
  const odFQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanForeignDrop.status())
  );
  const odFSetupStatus = await gOrphanForeignDrop.status();
  check(
    "orphanDrainAfterForeignDrop-setup-swap-queued-line",
    odFQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(odFSetupStatus),
    odFSetupStatus
  );
  check(
    "orphanDrainAfterForeignDrop-setup-one-switch-call",
    odFQueued === true && gOrphanForeignDrop.session._switches.length === 1 && gOrphanForeignDrop.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanForeignDrop.session._switches)
  );
  gOrphanForeignDrop.session._live = { modelId: "other-pid/deepseek-v4.1-flash", providerId: "other-pid", reasoningEffort: "max" };
  const realNowOdF = Date.now;
  Date.now = () => realNowOdF() + 16 * 60 * 1000;
  try {
    gOrphanForeignDrop.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "odF2", model: "other-pid/deepseek-v4.1-flash" } });
    gOrphanForeignDrop.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "odF2", success: false, error: "boom-odF2" } });
    const odFExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanForeignDrop.status())
    );
    const odFExpiredStatus = await gOrphanForeignDrop.status();
    check(
      "orphanDrainAfterForeignDrop-expired-drop-decision-line",
      odFExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(odFExpiredStatus),
      odFExpiredStatus
    );
    check(
      "orphanDrainAfterForeignDrop-expired-drop-no-queued-line",
      odFExpired === true && !/^- swap queued:/m.test(odFExpiredStatus),
      odFExpiredStatus
    );
    // Drain within the orphan TTL: live now our qualified fallback.
    gOrphanForeignDrop.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanForeignDrop.session._mode = "applied";
    gOrphanForeignDrop.session.emit({
      type: "session.model_change",
      data: { newModel: DEEP, providerId: PID, previousModel: SPARK, source: "sdk" },
    });
    const odFAdopted = await waitFor(async () =>
      /^- last decision: \S+ swapped \(adopted expired queued fallback switch via model_change\)$/m.test(await gOrphanForeignDrop.status())
    );
    const odFDrainStatus = await gOrphanForeignDrop.status();
    gOrphanForeignDrop.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-odF1", success: false, outcomeReason: "settle-marker-odF1" },
    });
    const odFMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-odF1\)$/m.test(await gOrphanForeignDrop.status())
    );
    const odFPostDrainStatus = await gOrphanForeignDrop.status();
    check(
      "orphanDrainAfterForeignDrop-drained-adopted-decision-line",
      odFMarkerSettled === true &&
        odFAdopted === true &&
        /^- last decision: \S+ swapped \(adopted expired queued fallback switch via model_change\)$/m.test(odFDrainStatus),
      odFDrainStatus
    );
    check(
      "orphanDrainAfterForeignDrop-drained-swapped-present-after-drain",
      odFMarkerSettled === true &&
        isSwapped(odFPostDrainStatus) &&
        /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(odFPostDrainStatus),
      odFPostDrainStatus
    );
    check(
      "orphanDrainAfterForeignDrop-drained-no-immediate-restore-switch",
      odFMarkerSettled === true &&
        gOrphanForeignDrop.session._switches.length === 1 &&
        gOrphanForeignDrop.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanForeignDrop.session._switches)
    );
    check(
      "orphanDrainAfterForeignDrop-drained-no-queued-line",
      odFMarkerSettled === true && !/^- swap queued:/m.test(odFPostDrainStatus),
      odFPostDrainStatus
    );
    // Only now (after the drain settled SWAPPED) does a success restore.
    gOrphanForeignDrop.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "odF3", model: DEEP } });
    gOrphanForeignDrop.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "odF3", success: true, model: DEEP } });
    const odFRestored = await waitFor(async () => {
      const s = await gOrphanForeignDrop.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gOrphanForeignDrop.session._switches.length === 2;
    });
    const odFFinalStatus = await gOrphanForeignDrop.status();
    check(
      "orphanDrainAfterForeignDrop-restored-armed-not-swapped",
      odFRestored === true && isArmed(odFFinalStatus) && !isSwapped(odFFinalStatus),
      odFFinalStatus
    );
    check(
      "orphanDrainAfterForeignDrop-restored-decision-line",
      odFRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(odFFinalStatus),
      odFFinalStatus
    );
    check(
      "orphanDrainAfterForeignDrop-restore-two-switch-calls",
      odFRestored === true && gOrphanForeignDrop.session._switches.length === 2,
      JSON.stringify(gOrphanForeignDrop.session._switches)
    );
    check(
      "orphanDrainAfterForeignDrop-restore-switch-model-origin",
      odFRestored === true && gOrphanForeignDrop.session._switches[1] && gOrphanForeignDrop.session._switches[1].modelId === SPARK,
      JSON.stringify(gOrphanForeignDrop.session._switches)
    );
    check(
      "orphanDrainAfterForeignDrop-restore-switch-provider-pid",
      odFRestored === true && gOrphanForeignDrop.session._switches[1] && gOrphanForeignDrop.session._switches[1].providerId === PID,
      JSON.stringify(gOrphanForeignDrop.session._switches)
    );
  } finally {
    Date.now = realNowOdF;
  }

  // ---- GATE2-1 O3. expired orphan is NOT adopted (>15min after the drop) ----
  // Like O1 (success-path expiry drop on the origin), but the drain arrives
  // another +16min after the prune drop — past the 15-minute orphan TTL.
  // The drain must be ignored: no SWAPPED adoption, no restore switch.
  // Marker settle proves the drain handler ran before the pins.
  const gOrphanExpiredIgnored = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanExpiredIgnored.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "odE1", model: SPARK } });
  gOrphanExpiredIgnored.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "odE1", success: false, error: "boom-odE1" } });
  const odEQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanExpiredIgnored.status())
  );
  const odESetupStatus = await gOrphanExpiredIgnored.status();
  check(
    "orphanExpiredIgnored-setup-swap-queued-line",
    odEQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(odESetupStatus),
    odESetupStatus
  );
  check(
    "orphanExpiredIgnored-setup-one-switch-call",
    odEQueued === true && gOrphanExpiredIgnored.session._switches.length === 1 && gOrphanExpiredIgnored.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanExpiredIgnored.session._switches)
  );
  let odEOffsetMs = 16 * 60 * 1000;
  const realNowOdE = Date.now;
  Date.now = () => realNowOdE() + odEOffsetMs;
  try {
    gOrphanExpiredIgnored.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "odE2", model: SPARK } });
    gOrphanExpiredIgnored.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "odE2", success: true, model: SPARK } });
    const odEExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanExpiredIgnored.status())
    );
    const odEExpiredStatus = await gOrphanExpiredIgnored.status();
    check(
      "orphanExpiredIgnored-expired-drop-decision-line",
      odEExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(odEExpiredStatus),
      odEExpiredStatus
    );
    check(
      "orphanExpiredIgnored-expired-drop-no-queued-line",
      odEExpired === true && !/^- swap queued:/m.test(odEExpiredStatus),
      odEExpiredStatus
    );
    check(
      "orphanExpiredIgnored-expired-drop-expired-line-present",
      odEExpired === true && /^- expired queued switch:/m.test(odEExpiredStatus),
      odEExpiredStatus
    );
    // Advance another +16min: the drain now lands >15min after the drop.
    odEOffsetMs += 16 * 60 * 1000;
    gOrphanExpiredIgnored.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanExpiredIgnored.session._mode = "applied";
    gOrphanExpiredIgnored.session.emit({
      type: "session.model_change",
      data: { newModel: DEEP, providerId: PID, previousModel: SPARK, previousProviderId: PID, source: "sdk" },
    });
    gOrphanExpiredIgnored.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-odE1", success: false, outcomeReason: "settle-marker-odE1" },
    });
    const odEMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-odE1\)$/m.test(await gOrphanExpiredIgnored.status())
    );
    const odEPostStatus = await gOrphanExpiredIgnored.status();
    check(
      "orphanExpiredIgnored-not-adopted-not-swapped",
      odEMarkerSettled === true && !isSwapped(odEPostStatus),
      odEPostStatus
    );
    check(
      "orphanExpiredIgnored-no-restore-switch",
      odEMarkerSettled === true &&
        gOrphanExpiredIgnored.session._switches.length === 1 &&
        gOrphanExpiredIgnored.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanExpiredIgnored.session._switches)
    );
    check(
      "orphanExpiredIgnored-final-armed-no-queued-line",
      odEMarkerSettled === true && isArmed(odEPostStatus) && !/^- swap queued:/m.test(odEPostStatus),
      odEPostStatus
    );
    check(
      "orphanExpiredIgnored-final-expired-line-absent",
      odEMarkerSettled === true && !/^- expired queued switch:/m.test(odEPostStatus),
      odEPostStatus
    );
  } finally {
    Date.now = realNowOdE;
  }

  // ---- GATE2-2. absent-source bare model_change: foreign DB row drops, never adopts ----
  // Deferred pending; live is the BARE fallback short (no providerId), the
  // DB stub positively attributes that short to evil-pid, and the
  // model_change carries a bare newModel with NO source field. Without an
  // sdk source the bare candidate must pass the bare-attribution gate: a
  // foreign verdict drops the pending (stand-down, not attributable) and
  // must NOT adopt. (The sdk-sourced bare drain in bareUnknownDrainRestores
  // stays green — this gate is absent-source only.) The not-attributable
  // decision is captured before the settle marker overwrites it.
  const gEventBareGateForeign = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gEventBareGateForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ebgF1", model: SPARK } });
  gEventBareGateForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ebgF1", success: false, error: "boom-ebgF1" } });
  const ebgFQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gEventBareGateForeign.status())
  );
  const ebgFSetupStatus = await gEventBareGateForeign.status();
  check(
    "eventBareGate-foreign-setup-swap-queued-line",
    ebgFQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ebgFSetupStatus),
    ebgFSetupStatus
  );
  check(
    "eventBareGate-foreign-setup-one-switch-call",
    ebgFQueued === true && gEventBareGateForeign.session._switches.length === 1 && gEventBareGateForeign.session._switches[0].modelId === DEEP,
    JSON.stringify(gEventBareGateForeign.session._switches)
  );
  let ebgFCalls = 0;
  gEventBareGateForeign.extNs.setDbRowReader(() => {
    ebgFCalls++;
    return { model: FALLBACK_SHORT, provider_id: "evil-pid" };
  });
  gEventBareGateForeign.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gEventBareGateForeign.session.emit({
    type: "session.model_change",
    data: { newModel: FALLBACK_SHORT, previousModel: SPARK },
  });
  const ebgFFragWait = await waitFor(async () =>
    /^- last decision: \S+ stand-down \([^)]*not attributable to pending swap; pending dropped\)$/m.test(await gEventBareGateForeign.status())
  );
  const ebgFFragStatus = await gEventBareGateForeign.status();
  gEventBareGateForeign.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ebgF1", success: false, outcomeReason: "settle-marker-ebgF1" },
  });
  const ebgFMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ebgF1\)$/m.test(await gEventBareGateForeign.status())
  );
  const ebgFPostStatus = await gEventBareGateForeign.status();
  check(
    "eventBareGate-foreign-decision-not-attributable-pending-dropped",
    ebgFMarkerSettled === true &&
      ebgFFragWait === true &&
      /^- last decision: \S+ stand-down \([^)]*not attributable to pending swap; pending dropped\)$/m.test(ebgFFragStatus),
    ebgFFragStatus
  );
  check(
    "eventBareGate-foreign-not-adopted-not-swapped",
    ebgFMarkerSettled === true && !isSwapped(ebgFPostStatus),
    ebgFPostStatus
  );
  check(
    "eventBareGate-foreign-pending-dropped-no-queued-line",
    ebgFMarkerSettled === true && !/^- swap queued:/m.test(ebgFPostStatus),
    ebgFPostStatus
  );
  check(
    "eventBareGate-foreign-no-extra-switch",
    ebgFMarkerSettled === true && gEventBareGateForeign.session._switches.length === 1,
    JSON.stringify(gEventBareGateForeign.session._switches)
  );
  check(
    "eventBareGate-foreign-consulted-db",
    ebgFMarkerSettled === true && ebgFCalls >= 1,
    `dbCalls=${ebgFCalls}`
  );
  gEventBareGateForeign.extNs.setDbRowReader(null);

  // ---- GATE2-2. absent-source bare model_change: DB unreadable keeps pending ----
  // Same bare/no-source drain, but the DB stub throws (attribution
  // unknown): the gate must NOT adopt and must NOT drop — the queued line
  // stays so a later live-check/drain can still adopt. Marker settle
  // (chain serialization) proves the model_change handler ran first.
  const gEventBareGateUnknown = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gEventBareGateUnknown.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ebgU1", model: SPARK } });
  gEventBareGateUnknown.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ebgU1", success: false, error: "boom-ebgU1" } });
  const ebgUQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gEventBareGateUnknown.status())
  );
  const ebgUSetupStatus = await gEventBareGateUnknown.status();
  check(
    "eventBareGate-unknown-setup-swap-queued-line",
    ebgUQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ebgUSetupStatus),
    ebgUSetupStatus
  );
  check(
    "eventBareGate-unknown-setup-one-switch-call",
    ebgUQueued === true && gEventBareGateUnknown.session._switches.length === 1 && gEventBareGateUnknown.session._switches[0].modelId === DEEP,
    JSON.stringify(gEventBareGateUnknown.session._switches)
  );
  let ebgUCalls = 0;
  gEventBareGateUnknown.extNs.setDbRowReader(() => {
    ebgUCalls++;
    throw new Error("boom-db-ebgU-unknown");
  });
  gEventBareGateUnknown.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gEventBareGateUnknown.session.emit({
    type: "session.model_change",
    data: { newModel: FALLBACK_SHORT, previousModel: SPARK },
  });
  gEventBareGateUnknown.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ebgU1", success: false, outcomeReason: "settle-marker-ebgU1" },
  });
  const ebgUMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ebgU1\)$/m.test(await gEventBareGateUnknown.status())
  );
  const ebgUPostStatus = await gEventBareGateUnknown.status();
  check(
    "eventBareGate-unknown-not-adopted-not-swapped",
    ebgUMarkerSettled === true && !isSwapped(ebgUPostStatus),
    ebgUPostStatus
  );
  check(
    "eventBareGate-unknown-pending-kept-queued-line",
    ebgUMarkerSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ebgUPostStatus),
    ebgUPostStatus
  );
  check(
    "eventBareGate-unknown-no-extra-switch",
    ebgUMarkerSettled === true && gEventBareGateUnknown.session._switches.length === 1,
    JSON.stringify(gEventBareGateUnknown.session._switches)
  );
  check(
    "eventBareGate-unknown-consulted-db",
    ebgUMarkerSettled === true && ebgUCalls >= 1,
    `dbCalls=${ebgUCalls}`
  );
  gEventBareGateUnknown.extNs.setDbRowReader(null);

  // ---- GATE2-5. expired drop with unreadable live still logs the expiry ----
  // Deferred pending, then a +16min success while getCurrent fails
  // (harness _getCurrentThrows): the expired-drop decision fires, and a
  // "queued fallback switch expired" log must exist too (today only the
  // readable-live sub-branch logs). The expired decision is captured
  // before the settle marker overwrites it; the log pin is gated on the
  // marker settle so it cannot pass on a pre-handler transient.
  const gExpiryUnreadableLiveLog = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gExpiryUnreadableLiveLog.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "eul1", model: SPARK } });
  gExpiryUnreadableLiveLog.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "eul1", success: false, error: "boom-eul1" } });
  const eulQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gExpiryUnreadableLiveLog.status())
  );
  const eulSetupStatus = await gExpiryUnreadableLiveLog.status();
  check(
    "expiryUnreadableLiveLog-setup-swap-queued-line",
    eulQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(eulSetupStatus),
    eulSetupStatus
  );
  check(
    "expiryUnreadableLiveLog-setup-one-switch-call",
    eulQueued === true && gExpiryUnreadableLiveLog.session._switches.length === 1 && gExpiryUnreadableLiveLog.session._switches[0].modelId === DEEP,
    JSON.stringify(gExpiryUnreadableLiveLog.session._switches)
  );
  gExpiryUnreadableLiveLog.session._getCurrentThrows = true;
  const realNowEul = Date.now;
  Date.now = () => realNowEul() + 16 * 60 * 1000;
  try {
    gExpiryUnreadableLiveLog.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "eul2", model: SPARK } });
    gExpiryUnreadableLiveLog.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "eul2", success: true, model: SPARK } });
    const eulExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gExpiryUnreadableLiveLog.status())
    );
    const eulExpiredStatus = await gExpiryUnreadableLiveLog.status();
    gExpiryUnreadableLiveLog.session._getCurrentThrows = false;
    gExpiryUnreadableLiveLog.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-eul1", success: false, outcomeReason: "settle-marker-eul1" },
    });
    const eulMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-eul1\)$/m.test(await gExpiryUnreadableLiveLog.status())
    );
    const eulPostStatus = await gExpiryUnreadableLiveLog.status();
    check(
      "expiryUnreadableLiveLog-expired-decision-line",
      eulMarkerSettled === true &&
        eulExpired === true &&
        /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(eulExpiredStatus),
      eulExpiredStatus
    );
    check(
      "expiryUnreadableLiveLog-log-queued-fallback-switch-expired",
      eulMarkerSettled === true && hasLog(gExpiryUnreadableLiveLog.session, "queued fallback switch expired"),
      logsText(gExpiryUnreadableLiveLog.session)
    );
    check(
      "expiryUnreadableLiveLog-no-queued-line",
      eulMarkerSettled === true && !/^- swap queued:/m.test(eulPostStatus),
      eulPostStatus
    );
    check(
      "expiryUnreadableLiveLog-not-swapped",
      eulMarkerSettled === true && !isSwapped(eulPostStatus),
      eulPostStatus
    );
    check(
      "expiryUnreadableLiveLog-one-switch-call",
      eulMarkerSettled === true && gExpiryUnreadableLiveLog.session._switches.length === 1,
      JSON.stringify(gExpiryUnreadableLiveLog.session._switches)
    );
  } finally {
    Date.now = realNowEul;
    gExpiryUnreadableLiveLog.session._getCurrentThrows = false;
  }

  // ---- GATE2-4. cross-provider fallback env: already-on-it is a no-op ----
  // Per-guard env COMPACTION_GUARD_FALLBACK_MODEL="other-pid/custom-model"
  // (harness createGuard env pinning, as in foreignFallback): the fallback
  // model itself lives on other-pid while PROVIDER_ID stays the default.
  // A failure while live is exactly that fallback must be the no-op
  // "already on the fallback" — comparing the live provider against the
  // managed provider instead of the fallback's own provider wrongly yields
  // "fallback-short model belongs to another provider". No switch call.
  const gCrossProviderFallback = await createGuard({
    env: { COMPACTION_GUARD_FALLBACK_MODEL: "other-pid/custom-model" },
    live: { modelId: "other-pid/custom-model", providerId: "other-pid", reasoningEffort: "max" },
  });
  const cpfSetupStatus = await gCrossProviderFallback.status();
  check(
    "crossProviderFallbackWording-setup-fallback-model-line",
    cpfSetupStatus.includes("- fallback model: other-pid/custom-model"),
    cpfSetupStatus
  );
  gCrossProviderFallback.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "cpf1", model: "other-pid/custom-model" } });
  gCrossProviderFallback.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "cpf1", success: false, error: "boom-cpf1" } });
  // Settle on either decision wording (the handler records exactly one);
  // the checks below then pin the no-op wording and its negation.
  const cpfSettled = await waitFor(async () => {
    const s = await gCrossProviderFallback.status();
    return /no-op \(already on the fallback\)/.test(s) || /belongs to another provider/.test(s);
  });
  const cpfStatus = await gCrossProviderFallback.status();
  check(
    "crossProviderFallbackWording-decision-noop-already-on-fallback",
    cpfSettled === true && /^- last decision: \S+ no-op \(already on the fallback\)$/m.test(cpfStatus),
    cpfStatus
  );
  check(
    "crossProviderFallbackWording-decision-not-belongs-to-another-provider",
    cpfSettled === true && !/belongs to another provider/.test(cpfStatus),
    cpfStatus
  );
  check(
    "crossProviderFallbackWording-no-switch-call",
    cpfSettled === true && gCrossProviderFallback.session._switches.length === 0,
    JSON.stringify(gCrossProviderFallback.session._switches)
  );

  // ---- Round5 B1. orphan+intervening: expiry drop stashes intervening model ----
  // Deferred pending from SPARK; an intervening model_command drains first
  // (MIMO, pending kept with interveningModel=MIMO); a +16min SUCCESS while
  // live is still MIMO takes the expiry drop, which must stash the orphan
  // INCLUDING the intervening restore target. The later sdk drain
  // (previousModel=MIMO) must adopt the orphan and, afterSuccess, restore
  // immediately to MIMO/PID — not drop as a previous-model mismatch against
  // the origin, and not restore SPARK. The expired-queued status line is
  // present while the orphan is stashed and absent after the restore.
  const gOrphanInterveningAdopts = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanInterveningAdopts.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "oia1", model: SPARK } });
  gOrphanInterveningAdopts.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "oia1", success: false, error: "boom-oia1" } });
  const oiaQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanInterveningAdopts.status())
  );
  const oiaSetupStatus = await gOrphanInterveningAdopts.status();
  check(
    "orphanInterveningAdopts-setup-swap-queued-line",
    oiaQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(oiaSetupStatus),
    oiaSetupStatus
  );
  check(
    "orphanInterveningAdopts-setup-one-switch-call",
    oiaQueued === true && gOrphanInterveningAdopts.session._switches.length === 1 && gOrphanInterveningAdopts.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanInterveningAdopts.session._switches)
  );
  // Intervening queued-ahead change drains first (model_command, MIMO).
  gOrphanInterveningAdopts.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gOrphanInterveningAdopts.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, providerId: PID, previousModel: SPARK, previousProviderId: PID, source: "model_command" },
  });
  gOrphanInterveningAdopts.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-oia-keep", success: false, outcomeReason: "settle-marker-oia-keep" },
  });
  const oiaInterveningSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-oia-keep\)$/m.test(await gOrphanInterveningAdopts.status())
  );
  const oiaKeptStatus = await gOrphanInterveningAdopts.status();
  check(
    "orphanInterveningAdopts-intervening-still-queued",
    oiaInterveningSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(oiaKeptStatus) &&
      !isSwapped(oiaKeptStatus),
    oiaKeptStatus
  );
  check(
    "orphanInterveningAdopts-intervening-one-switch-call",
    oiaInterveningSettled === true && gOrphanInterveningAdopts.session._switches.length === 1,
    JSON.stringify(gOrphanInterveningAdopts.session._switches)
  );
  check(
    "orphanInterveningAdopts-intervening-no-expired-line",
    oiaInterveningSettled === true && !/^- expired queued switch:/m.test(oiaKeptStatus),
    oiaKeptStatus
  );
  const realNowOia = Date.now;
  Date.now = () => realNowOia() + 16 * 60 * 1000;
  try {
    // +16min SUCCESS still on the intervening MIMO (live remains MIMO):
    // expiry drop stashes the orphan including the intervening model.
    gOrphanInterveningAdopts.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "oia2", model: MIMO } });
    gOrphanInterveningAdopts.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "oia2", success: true, model: MIMO } });
    const oiaExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanInterveningAdopts.status())
    );
    const oiaExpiredStatus = await gOrphanInterveningAdopts.status();
    check(
      "orphanInterveningAdopts-expired-drop-decision-line",
      oiaExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(oiaExpiredStatus),
      oiaExpiredStatus
    );
    check(
      "orphanInterveningAdopts-expired-drop-no-queued-line",
      oiaExpired === true && !/^- swap queued:/m.test(oiaExpiredStatus),
      oiaExpiredStatus
    );
    check(
      "orphanInterveningAdopts-expired-drop-expired-line-present",
      oiaExpired === true && /^- expired queued switch:/m.test(oiaExpiredStatus),
      oiaExpiredStatus
    );
    // Drain within the orphan TTL: live now our qualified fallback, and the
    // drain's previousModel is the intervening MIMO (sdk, providerId PID).
    gOrphanInterveningAdopts.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanInterveningAdopts.session._mode = "applied";
    gOrphanInterveningAdopts.session.emit({
      type: "session.model_change",
      data: { newModel: DEEP, providerId: PID, previousModel: MIMO, previousProviderId: PID, source: "sdk" },
    });
    const oiaDrained = await waitFor(async () => {
      const s = await gOrphanInterveningAdopts.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gOrphanInterveningAdopts.session._switches.length === 2;
    });
    const oiaFinalStatus = await gOrphanInterveningAdopts.status();
    check(
      "orphanInterveningAdopts-drained-restored-armed-not-swapped",
      oiaDrained === true && isArmed(oiaFinalStatus) && !isSwapped(oiaFinalStatus),
      oiaFinalStatus
    );
    check(
      "orphanInterveningAdopts-drained-restored-decision-mimo",
      oiaDrained === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(oiaFinalStatus),
      oiaFinalStatus
    );
    check(
      "orphanInterveningAdopts-adopted-log-restoring-mimo-immediately",
      oiaDrained === true && hasLog(gOrphanInterveningAdopts.session, "restoring mimo-v2.6-pro immediately"),
      logsText(gOrphanInterveningAdopts.session)
    );
    check(
      "orphanInterveningAdopts-drained-no-queued-line",
      oiaDrained === true && !/^- swap queued:/m.test(oiaFinalStatus),
      oiaFinalStatus
    );
    check(
      "orphanInterveningAdopts-drained-expired-line-absent",
      oiaDrained === true && !/^- expired queued switch:/m.test(oiaFinalStatus),
      oiaFinalStatus
    );
    check(
      "orphanInterveningAdopts-restore-two-switch-calls",
      oiaDrained === true && gOrphanInterveningAdopts.session._switches.length === 2,
      JSON.stringify(gOrphanInterveningAdopts.session._switches)
    );
    check(
      "orphanInterveningAdopts-first-switch-deferred-fallback",
      oiaDrained === true && gOrphanInterveningAdopts.session._switches[0] && gOrphanInterveningAdopts.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanInterveningAdopts.session._switches)
    );
    check(
      "orphanInterveningAdopts-restore-switch-model-mimo",
      oiaDrained === true && gOrphanInterveningAdopts.session._switches[1] && gOrphanInterveningAdopts.session._switches[1].modelId === MIMO,
      JSON.stringify(gOrphanInterveningAdopts.session._switches)
    );
    check(
      "orphanInterveningAdopts-restore-switch-provider-pid",
      oiaDrained === true && gOrphanInterveningAdopts.session._switches[1] && gOrphanInterveningAdopts.session._switches[1].providerId === PID,
      JSON.stringify(gOrphanInterveningAdopts.session._switches)
    );
  } finally {
    Date.now = realNowOia;
  }

  // ---- Round5 B2-success. orphan live-check backup on success: adopt+restore same event ----
  // Deferred pending from SPARK; a +16min success on the ORIGIN (live still
  // SPARK/PID) takes the expiry drop and stashes the orphan. The queued
  // fallback switch then drains UNOBSERVED (live silently becomes
  // DEEP/PID, NO model_change). A following SUCCESS must adopt the orphan
  // via the live model check and restore in the SAME event: switches[1] is
  // the restore to SPARK/PID, no drain event needed.
  const gOrphanLiveCheckSuccess = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanLiveCheckSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ols1", model: SPARK } });
  gOrphanLiveCheckSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ols1", success: false, error: "boom-ols1" } });
  const olsQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanLiveCheckSuccess.status())
  );
  const olsSetupStatus = await gOrphanLiveCheckSuccess.status();
  check(
    "orphanLiveCheckSuccess-setup-swap-queued-line",
    olsQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(olsSetupStatus),
    olsSetupStatus
  );
  check(
    "orphanLiveCheckSuccess-setup-one-switch-call",
    olsQueued === true && gOrphanLiveCheckSuccess.session._switches.length === 1 && gOrphanLiveCheckSuccess.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanLiveCheckSuccess.session._switches)
  );
  const realNowOls = Date.now;
  Date.now = () => realNowOls() + 16 * 60 * 1000;
  try {
    // +16min success still on the ORIGIN (live remains SPARK/PID): expiry drop -> orphan.
    gOrphanLiveCheckSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ols2", model: SPARK } });
    gOrphanLiveCheckSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ols2", success: true, model: SPARK } });
    const olsExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanLiveCheckSuccess.status())
    );
    const olsExpiredStatus = await gOrphanLiveCheckSuccess.status();
    check(
      "orphanLiveCheckSuccess-expired-drop-decision-line",
      olsExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(olsExpiredStatus),
      olsExpiredStatus
    );
    check(
      "orphanLiveCheckSuccess-expired-drop-no-queued-line",
      olsExpired === true && !/^- swap queued:/m.test(olsExpiredStatus),
      olsExpiredStatus
    );
    check(
      "orphanLiveCheckSuccess-expired-drop-expired-line-present",
      olsExpired === true && /^- expired queued switch:/m.test(olsExpiredStatus),
      olsExpiredStatus
    );
    // The queued switch drains silently (NO model_change): live is now the
    // qualified fallback and a success must adopt+restore in this event.
    gOrphanLiveCheckSuccess.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanLiveCheckSuccess.session._mode = "applied";
    gOrphanLiveCheckSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ols3", model: DEEP } });
    gOrphanLiveCheckSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ols3", success: true, model: DEEP } });
    const olsRestored = await waitFor(async () => {
      const s = await gOrphanLiveCheckSuccess.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gOrphanLiveCheckSuccess.session._switches.length === 2;
    });
    const olsFinalStatus = await gOrphanLiveCheckSuccess.status();
    check(
      "orphanLiveCheckSuccess-restored-armed-not-swapped",
      olsRestored === true && isArmed(olsFinalStatus) && !isSwapped(olsFinalStatus),
      olsFinalStatus
    );
    check(
      "orphanLiveCheckSuccess-restored-decision-line",
      olsRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(olsFinalStatus),
      olsFinalStatus
    );
    check(
      "orphanLiveCheckSuccess-restored-no-queued-line",
      olsRestored === true && !/^- swap queued:/m.test(olsFinalStatus),
      olsFinalStatus
    );
    check(
      "orphanLiveCheckSuccess-restored-expired-line-absent",
      olsRestored === true && !/^- expired queued switch:/m.test(olsFinalStatus),
      olsFinalStatus
    );
    check(
      "orphanLiveCheckSuccess-restore-two-switch-calls",
      olsRestored === true && gOrphanLiveCheckSuccess.session._switches.length === 2,
      JSON.stringify(gOrphanLiveCheckSuccess.session._switches)
    );
    check(
      "orphanLiveCheckSuccess-first-switch-deferred-fallback",
      olsRestored === true && gOrphanLiveCheckSuccess.session._switches[0] && gOrphanLiveCheckSuccess.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanLiveCheckSuccess.session._switches)
    );
    check(
      "orphanLiveCheckSuccess-restore-switch-model-origin",
      olsRestored === true && gOrphanLiveCheckSuccess.session._switches[1] && gOrphanLiveCheckSuccess.session._switches[1].modelId === SPARK,
      JSON.stringify(gOrphanLiveCheckSuccess.session._switches)
    );
    check(
      "orphanLiveCheckSuccess-restore-switch-provider-pid",
      olsRestored === true && gOrphanLiveCheckSuccess.session._switches[1] && gOrphanLiveCheckSuccess.session._switches[1].providerId === PID,
      JSON.stringify(gOrphanLiveCheckSuccess.session._switches)
    );
  } finally {
    Date.now = realNowOls;
  }

  // ---- Round5 B2-failure. orphan live-check backup on failure: adopt SWAPPED, restore on later success ----
  // Same orphan creation as B2-success, but the next event after the silent
  // drain is a FAILURE: the orphan must adopt via the live model check
  // (SWAPPED, expired-queued wording, NO new switch call) and stay swapped
  // until a following success restores SPARK/PID.
  const gOrphanLiveCheckFailure = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olf1", model: SPARK } });
  gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olf1", success: false, error: "boom-olf1" } });
  const olfQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanLiveCheckFailure.status())
  );
  const olfSetupStatus = await gOrphanLiveCheckFailure.status();
  check(
    "orphanLiveCheckFailure-setup-swap-queued-line",
    olfQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(olfSetupStatus),
    olfSetupStatus
  );
  check(
    "orphanLiveCheckFailure-setup-one-switch-call",
    olfQueued === true && gOrphanLiveCheckFailure.session._switches.length === 1 && gOrphanLiveCheckFailure.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanLiveCheckFailure.session._switches)
  );
  const realNowOlf = Date.now;
  Date.now = () => realNowOlf() + 16 * 60 * 1000;
  try {
    // +16min success still on the ORIGIN (live remains SPARK/PID): expiry drop -> orphan.
    gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olf2", model: SPARK } });
    gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olf2", success: true, model: SPARK } });
    const olfExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanLiveCheckFailure.status())
    );
    const olfExpiredStatus = await gOrphanLiveCheckFailure.status();
    check(
      "orphanLiveCheckFailure-expired-drop-decision-line",
      olfExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(olfExpiredStatus),
      olfExpiredStatus
    );
    check(
      "orphanLiveCheckFailure-expired-drop-expired-line-present",
      olfExpired === true && /^- expired queued switch:/m.test(olfExpiredStatus),
      olfExpiredStatus
    );
    // Silent drain (NO model_change), then a FAILURE on the fallback.
    gOrphanLiveCheckFailure.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olf3", model: DEEP } });
    gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olf3", success: false, error: "boom-olf3" } });
    const olfAdopted = await waitFor(async () =>
      /^- last decision: \S+ swapped \(adopted expired queued fallback switch via live model check\)$/m.test(await gOrphanLiveCheckFailure.status())
    );
    const olfAdoptStatus = await gOrphanLiveCheckFailure.status();
    check(
      "orphanLiveCheckFailure-adopted-decision-line",
      olfAdopted === true && /^- last decision: \S+ swapped \(adopted expired queued fallback switch via live model check\)$/m.test(olfAdoptStatus),
      olfAdoptStatus
    );
    check(
      "orphanLiveCheckFailure-adopted-swapped-from-origin",
      olfAdopted === true &&
        isSwapped(olfAdoptStatus) &&
        /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(olfAdoptStatus),
      olfAdoptStatus
    );
    check(
      "orphanLiveCheckFailure-adopted-no-new-switch-call",
      olfAdopted === true &&
        gOrphanLiveCheckFailure.session._switches.length === 1 &&
        gOrphanLiveCheckFailure.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanLiveCheckFailure.session._switches)
    );
    check(
      "orphanLiveCheckFailure-adopted-no-queued-line",
      olfAdopted === true && !/^- swap queued:/m.test(olfAdoptStatus),
      olfAdoptStatus
    );
    check(
      "orphanLiveCheckFailure-adopted-expired-line-absent",
      olfAdopted === true && !/^- expired queued switch:/m.test(olfAdoptStatus),
      olfAdoptStatus
    );
    // A following success restores to SPARK/PID.
    gOrphanLiveCheckFailure.session._mode = "applied";
    gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olf4", model: DEEP } });
    gOrphanLiveCheckFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olf4", success: true, model: DEEP } });
    const olfRestored = await waitFor(async () => {
      const s = await gOrphanLiveCheckFailure.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gOrphanLiveCheckFailure.session._switches.length === 2;
    });
    const olfFinalStatus = await gOrphanLiveCheckFailure.status();
    check(
      "orphanLiveCheckFailure-restored-armed-not-swapped",
      olfRestored === true && isArmed(olfFinalStatus) && !isSwapped(olfFinalStatus),
      olfFinalStatus
    );
    check(
      "orphanLiveCheckFailure-restored-decision-line",
      olfRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(olfFinalStatus),
      olfFinalStatus
    );
    check(
      "orphanLiveCheckFailure-restore-two-switch-calls",
      olfRestored === true && gOrphanLiveCheckFailure.session._switches.length === 2,
      JSON.stringify(gOrphanLiveCheckFailure.session._switches)
    );
    check(
      "orphanLiveCheckFailure-restore-switch-model-origin",
      olfRestored === true && gOrphanLiveCheckFailure.session._switches[1] && gOrphanLiveCheckFailure.session._switches[1].modelId === SPARK,
      JSON.stringify(gOrphanLiveCheckFailure.session._switches)
    );
    check(
      "orphanLiveCheckFailure-restore-switch-provider-pid",
      olfRestored === true && gOrphanLiveCheckFailure.session._switches[1] && gOrphanLiveCheckFailure.session._switches[1].providerId === PID,
      JSON.stringify(gOrphanLiveCheckFailure.session._switches)
    );
  } finally {
    Date.now = realNowOlf;
  }

  // ---- Round5 B2-bare-unknown. orphan live-check with bare live + unreadable DB keeps orphan ----
  // Orphan created as in B2-success; the silent drain leaves a BARE fallback
  // live (no providerId) and the DB stub throws (attribution unknown). A
  // success must NOT adopt (no restore switch yet) and must KEEP the orphan
  // (expired-queued status line present). Once the DB stub positively
  // attributes the bare live to our fallback, a further success must
  // adopt+restore in that event.
  const gOrphanLiveCheckBareUnknown = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olb1", model: SPARK } });
  gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olb1", success: false, error: "boom-olb1" } });
  const olbQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanLiveCheckBareUnknown.status())
  );
  const olbSetupStatus = await gOrphanLiveCheckBareUnknown.status();
  check(
    "orphanLiveCheckBareUnknown-setup-swap-queued-line",
    olbQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(olbSetupStatus),
    olbSetupStatus
  );
  check(
    "orphanLiveCheckBareUnknown-setup-one-switch-call",
    olbQueued === true && gOrphanLiveCheckBareUnknown.session._switches.length === 1 && gOrphanLiveCheckBareUnknown.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanLiveCheckBareUnknown.session._switches)
  );
  const realNowOlb = Date.now;
  Date.now = () => realNowOlb() + 16 * 60 * 1000;
  try {
    // +16min success still on the ORIGIN (live remains SPARK/PID): expiry drop -> orphan.
    gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olb2", model: SPARK } });
    gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olb2", success: true, model: SPARK } });
    const olbExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanLiveCheckBareUnknown.status())
    );
    const olbExpiredStatus = await gOrphanLiveCheckBareUnknown.status();
    check(
      "orphanLiveCheckBareUnknown-expired-drop-decision-line",
      olbExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(olbExpiredStatus),
      olbExpiredStatus
    );
    check(
      "orphanLiveCheckBareUnknown-expired-drop-expired-line-present",
      olbExpired === true && /^- expired queued switch:/m.test(olbExpiredStatus),
      olbExpiredStatus
    );
    // Silent drain to the BARE fallback; DB unreadable (unknown attribution).
    let olbDbThrows = true;
    let olbCalls = 0;
    gOrphanLiveCheckBareUnknown.extNs.setDbRowReader(() => {
      olbCalls++;
      if (olbDbThrows) throw new Error("boom-db-olb-unknown");
      return { model: FALLBACK_SHORT, provider_id: PID };
    });
    gOrphanLiveCheckBareUnknown.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
    gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olb3", model: FALLBACK_SHORT } });
    gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olb3", success: true, model: FALLBACK_SHORT } });
    gOrphanLiveCheckBareUnknown.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-olb1", success: false, outcomeReason: "settle-marker-olb1" },
    });
    const olbMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-olb1\)$/m.test(await gOrphanLiveCheckBareUnknown.status())
    );
    const olbPhase1Status = await gOrphanLiveCheckBareUnknown.status();
    const olbCallsPhase1 = olbCalls;
    check(
      "orphanLiveCheckBareUnknown-phase1-not-adopted-not-swapped",
      olbMarkerSettled === true && isArmed(olbPhase1Status) && !isSwapped(olbPhase1Status),
      olbPhase1Status
    );
    check(
      "orphanLiveCheckBareUnknown-phase1-no-restore-switch",
      olbMarkerSettled === true &&
        gOrphanLiveCheckBareUnknown.session._switches.length === 1 &&
        gOrphanLiveCheckBareUnknown.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanLiveCheckBareUnknown.session._switches)
    );
    check(
      "orphanLiveCheckBareUnknown-phase1-orphan-kept-expired-line-present",
      olbMarkerSettled === true && /^- expired queued switch:/m.test(olbPhase1Status),
      olbPhase1Status
    );
    check(
      "orphanLiveCheckBareUnknown-phase1-no-queued-line",
      olbMarkerSettled === true && !/^- swap queued:/m.test(olbPhase1Status),
      olbPhase1Status
    );
    check(
      "orphanLiveCheckBareUnknown-phase1-consulted-db",
      olbMarkerSettled === true && olbCallsPhase1 >= 1,
      `dbCalls=${olbCallsPhase1}`
    );
    // DB now positively attributes the bare live: a further success adopts+restores.
    olbDbThrows = false;
    gOrphanLiveCheckBareUnknown.session._mode = "applied";
    gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "olb4", model: FALLBACK_SHORT } });
    gOrphanLiveCheckBareUnknown.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "olb4", success: true, model: FALLBACK_SHORT } });
    const olbRestored = await waitFor(async () => {
      const s = await gOrphanLiveCheckBareUnknown.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gOrphanLiveCheckBareUnknown.session._switches.length === 2;
    });
    const olbFinalStatus = await gOrphanLiveCheckBareUnknown.status();
    check(
      "orphanLiveCheckBareUnknown-restored-armed-not-swapped",
      olbRestored === true && isArmed(olbFinalStatus) && !isSwapped(olbFinalStatus),
      olbFinalStatus
    );
    check(
      "orphanLiveCheckBareUnknown-restored-decision-line",
      olbRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(olbFinalStatus),
      olbFinalStatus
    );
    check(
      "orphanLiveCheckBareUnknown-restored-expired-line-absent",
      olbRestored === true && !/^- expired queued switch:/m.test(olbFinalStatus),
      olbFinalStatus
    );
    check(
      "orphanLiveCheckBareUnknown-restore-two-switch-calls",
      olbRestored === true && gOrphanLiveCheckBareUnknown.session._switches.length === 2,
      JSON.stringify(gOrphanLiveCheckBareUnknown.session._switches)
    );
    check(
      "orphanLiveCheckBareUnknown-restore-switch-model-origin",
      olbRestored === true && gOrphanLiveCheckBareUnknown.session._switches[1] && gOrphanLiveCheckBareUnknown.session._switches[1].modelId === SPARK,
      JSON.stringify(gOrphanLiveCheckBareUnknown.session._switches)
    );
    check(
      "orphanLiveCheckBareUnknown-restore-switch-provider-pid",
      olbRestored === true && gOrphanLiveCheckBareUnknown.session._switches[1] && gOrphanLiveCheckBareUnknown.session._switches[1].providerId === PID,
      JSON.stringify(gOrphanLiveCheckBareUnknown.session._switches)
    );
    check(
      "orphanLiveCheckBareUnknown-consulted-db-again",
      olbRestored === true && olbCalls > olbCallsPhase1,
      `dbCallsPhase1=${olbCallsPhase1} dbCalls=${olbCalls}`
    );
  } finally {
    Date.now = realNowOlb;
  }
  gOrphanLiveCheckBareUnknown.extNs.setDbRowReader(null);

  // ---- Round5 B3. live-check intervening override: success restores the intervening model ----
  // Deferred pending from SPARK; an intervening picker change drains first
  // (MIMO via model_picker, pending kept with interveningModel=MIMO); the
  // queued fallback switch then drains UNOBSERVED within the TTL (live
  // silently DEEP/PID, NO drain event). A SUCCESS must adopt via the live
  // model check and restore in the same event to the INTERVENING model
  // MIMO/PID — not back to the pre-failure origin SPARK. The adopted
  // decision is overwritten by the restored decision in the same event, so
  // the decisive layer signals are the restored decision and the restore
  // switch args (sibling capture pattern in interveningPickerRestores).
  const gLiveCheckInterveningRestores = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gLiveCheckInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "lir1", model: SPARK } });
  gLiveCheckInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "lir1", success: false, error: "boom-lir1" } });
  const lirQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gLiveCheckInterveningRestores.status())
  );
  const lirSetupStatus = await gLiveCheckInterveningRestores.status();
  check(
    "liveCheckInterveningRestores-setup-swap-queued-line",
    lirQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(lirSetupStatus),
    lirSetupStatus
  );
  check(
    "liveCheckInterveningRestores-setup-one-switch-call",
    lirQueued === true && gLiveCheckInterveningRestores.session._switches.length === 1 && gLiveCheckInterveningRestores.session._switches[0].modelId === DEEP,
    JSON.stringify(gLiveCheckInterveningRestores.session._switches)
  );
  // Intervening change drains first: the user picked MIMO in the picker.
  gLiveCheckInterveningRestores.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gLiveCheckInterveningRestores.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, providerId: PID, previousModel: SPARK, previousProviderId: PID, source: "model_picker" },
  });
  gLiveCheckInterveningRestores.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-lir-keep", success: false, outcomeReason: "settle-marker-lir-keep" },
  });
  const lirInterveningSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-lir-keep\)$/m.test(await gLiveCheckInterveningRestores.status())
  );
  const lirKeptStatus = await gLiveCheckInterveningRestores.status();
  check(
    "liveCheckInterveningRestores-intervening-still-queued",
    lirInterveningSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(lirKeptStatus) &&
      !isSwapped(lirKeptStatus),
    lirKeptStatus
  );
  check(
    "liveCheckInterveningRestores-intervening-one-switch-call",
    lirInterveningSettled === true && gLiveCheckInterveningRestores.session._switches.length === 1,
    JSON.stringify(gLiveCheckInterveningRestores.session._switches)
  );
  check(
    "liveCheckInterveningRestores-intervening-no-expired-line",
    lirInterveningSettled === true && !/^- expired queued switch:/m.test(lirKeptStatus),
    lirKeptStatus
  );
  // Silent drain within the TTL (NO model_change), then SUCCESS.
  gLiveCheckInterveningRestores.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gLiveCheckInterveningRestores.session._mode = "applied";
  gLiveCheckInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "lir2", model: DEEP } });
  gLiveCheckInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "lir2", success: true, model: DEEP } });
  const lirRestored = await waitFor(async () => {
    const s = await gLiveCheckInterveningRestores.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gLiveCheckInterveningRestores.session._switches.length === 2;
  });
  const lirFinalStatus = await gLiveCheckInterveningRestores.status();
  check(
    "liveCheckInterveningRestores-restored-armed-not-swapped",
    lirRestored === true && isArmed(lirFinalStatus) && !isSwapped(lirFinalStatus),
    lirFinalStatus
  );
  check(
    "liveCheckInterveningRestores-restored-decision-mimo",
    lirRestored === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(lirFinalStatus),
    lirFinalStatus
  );
  check(
    "liveCheckInterveningRestores-restore-two-switch-calls",
    lirRestored === true && gLiveCheckInterveningRestores.session._switches.length === 2,
    JSON.stringify(gLiveCheckInterveningRestores.session._switches)
  );
  check(
    "liveCheckInterveningRestores-first-switch-deferred-fallback",
    lirRestored === true && gLiveCheckInterveningRestores.session._switches[0] && gLiveCheckInterveningRestores.session._switches[0].modelId === DEEP,
    JSON.stringify(gLiveCheckInterveningRestores.session._switches)
  );
  check(
    "liveCheckInterveningRestores-restore-switch-model-mimo",
    lirRestored === true && gLiveCheckInterveningRestores.session._switches[1] && gLiveCheckInterveningRestores.session._switches[1].modelId === MIMO,
    JSON.stringify(gLiveCheckInterveningRestores.session._switches)
  );
  check(
    "liveCheckInterveningRestores-restore-switch-provider-pid",
    lirRestored === true && gLiveCheckInterveningRestores.session._switches[1] && gLiveCheckInterveningRestores.session._switches[1].providerId === PID,
    JSON.stringify(gLiveCheckInterveningRestores.session._switches)
  );
  check(
    "liveCheckInterveningRestores-restored-no-queued-line",
    lirRestored === true && !/^- swap queued:/m.test(lirFinalStatus),
    lirFinalStatus
  );
  check(
    "liveCheckInterveningRestores-restored-no-expired-line",
    lirRestored === true && !/^- expired queued switch:/m.test(lirFinalStatus),
    lirFinalStatus
  );

  // ---- Round5 S2. intervening provider capture from qualified newModel prefix ----
  // Deferred pending from SPARK(PID); the intervening model_change carries a
  // QUALIFIED newModel with NO providerId field (other-pid/mimo-v2.6-pro).
  // The drain (sdk, previousModel = that qualified intervening model, NO
  // previousProviderId) adopts via the intervening model, and the restore
  // switch must carry BOTH the qualified modelId AND providerId "other-pid"
  // captured by provider-prefix extraction — not a null/undefined provider.
  const gInterveningProviderCapture = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gInterveningProviderCapture.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ipc1", model: SPARK } });
  gInterveningProviderCapture.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ipc1", success: false, error: "boom-ipc1" } });
  const ipcQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gInterveningProviderCapture.status())
  );
  const ipcSetupStatus = await gInterveningProviderCapture.status();
  check(
    "interveningProviderCapture-setup-swap-queued-line",
    ipcQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ipcSetupStatus),
    ipcSetupStatus
  );
  check(
    "interveningProviderCapture-setup-one-switch-call",
    ipcQueued === true && gInterveningProviderCapture.session._switches.length === 1 && gInterveningProviderCapture.session._switches[0].modelId === DEEP,
    JSON.stringify(gInterveningProviderCapture.session._switches)
  );
  // Intervening change: qualified newModel, deliberately NO providerId field.
  gInterveningProviderCapture.session._live = { modelId: "other-pid/mimo-v2.6-pro", providerId: "other-pid", reasoningEffort: "max" };
  gInterveningProviderCapture.session.emit({
    type: "session.model_change",
    data: { newModel: "other-pid/mimo-v2.6-pro", previousModel: SPARK, source: "model_command" },
  });
  gInterveningProviderCapture.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ipc-keep", success: false, outcomeReason: "settle-marker-ipc-keep" },
  });
  const ipcInterveningSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ipc-keep\)$/m.test(await gInterveningProviderCapture.status())
  );
  const ipcKeptStatus = await gInterveningProviderCapture.status();
  check(
    "interveningProviderCapture-intervening-still-queued",
    ipcInterveningSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ipcKeptStatus) &&
      !isSwapped(ipcKeptStatus),
    ipcKeptStatus
  );
  check(
    "interveningProviderCapture-intervening-one-switch-call",
    ipcInterveningSettled === true && gInterveningProviderCapture.session._switches.length === 1,
    JSON.stringify(gInterveningProviderCapture.session._switches)
  );
  // Our deferred fallback switch drains: previousModel is the qualified
  // intervening model, deliberately NO previousProviderId field.
  gInterveningProviderCapture.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gInterveningProviderCapture.session._mode = "applied";
  gInterveningProviderCapture.session.emit({
    type: "session.model_change",
    data: { newModel: DEEP, providerId: PID, previousModel: "other-pid/mimo-v2.6-pro", source: "sdk" },
  });
  const ipcAdopted = await waitFor(async () =>
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(await gInterveningProviderCapture.status())
  );
  const ipcAdoptStatus = await gInterveningProviderCapture.status();
  check(
    "interveningProviderCapture-adopted-decision-line",
    ipcAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(ipcAdoptStatus),
    ipcAdoptStatus
  );
  check(
    "interveningProviderCapture-adopted-swapped",
    ipcAdopted === true && isSwapped(ipcAdoptStatus) && !/^- swap queued:/m.test(ipcAdoptStatus),
    ipcAdoptStatus
  );
  gInterveningProviderCapture.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ipc2", model: DEEP } });
  gInterveningProviderCapture.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ipc2", success: true, model: DEEP } });
  const ipcRestored = await waitFor(async () => {
    const s = await gInterveningProviderCapture.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gInterveningProviderCapture.session._switches.length === 2;
  });
  const ipcFinalStatus = await gInterveningProviderCapture.status();
  check(
    "interveningProviderCapture-restored-armed-not-swapped",
    ipcRestored === true && isArmed(ipcFinalStatus) && !isSwapped(ipcFinalStatus),
    ipcFinalStatus
  );
  check(
    "interveningProviderCapture-restored-decision-mimo",
    ipcRestored === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(ipcFinalStatus),
    ipcFinalStatus
  );
  check(
    "interveningProviderCapture-restore-two-switch-calls",
    ipcRestored === true && gInterveningProviderCapture.session._switches.length === 2,
    JSON.stringify(gInterveningProviderCapture.session._switches)
  );
  check(
    "interveningProviderCapture-restore-switch-model-other-pid-mimo",
    ipcRestored === true && gInterveningProviderCapture.session._switches[1] && gInterveningProviderCapture.session._switches[1].modelId === "other-pid/mimo-v2.6-pro",
    JSON.stringify(gInterveningProviderCapture.session._switches)
  );
  check(
    "interveningProviderCapture-restore-switch-provider-other-pid",
    ipcRestored === true && gInterveningProviderCapture.session._switches[1] && gInterveningProviderCapture.session._switches[1].providerId === "other-pid",
    JSON.stringify(gInterveningProviderCapture.session._switches)
  );
  check(
    "interveningProviderCapture-restored-no-expired-line",
    ipcRestored === true && !/^- expired queued switch:/m.test(ipcFinalStatus),
    ipcFinalStatus
  );

  // ---- Round5 S3a. orphan bare gate: absent-source bare drain, foreign DB row drops orphan ----
  // Orphan created via the B2-success posture (success-on-origin expiry
  // drop). The drain model_change is BARE with NO source field, live is the
  // bare fallback short, and the DB stub positively attributes that short
  // to evil-pid: the orphan bare gate must NOT adopt, must consult the DB,
  // and must DROP the orphan ("orphan dropped"). The expired-queued line is
  // present while stashed and absent after the drop.
  const gOrphanBareGateForeign = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanBareGateForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "obg1", model: SPARK } });
  gOrphanBareGateForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "obg1", success: false, error: "boom-obg1" } });
  const obgFQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanBareGateForeign.status())
  );
  const obgFSetupStatus = await gOrphanBareGateForeign.status();
  check(
    "orphanBareGateForeign-setup-swap-queued-line",
    obgFQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(obgFSetupStatus),
    obgFSetupStatus
  );
  check(
    "orphanBareGateForeign-setup-one-switch-call",
    obgFQueued === true && gOrphanBareGateForeign.session._switches.length === 1 && gOrphanBareGateForeign.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanBareGateForeign.session._switches)
  );
  const realNowObgF = Date.now;
  Date.now = () => realNowObgF() + 16 * 60 * 1000;
  try {
    // +16min success still on the ORIGIN (live remains SPARK/PID): expiry drop -> orphan.
    gOrphanBareGateForeign.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "obg2", model: SPARK } });
    gOrphanBareGateForeign.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "obg2", success: true, model: SPARK } });
    const obgFExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanBareGateForeign.status())
    );
    const obgFExpiredStatus = await gOrphanBareGateForeign.status();
    check(
      "orphanBareGateForeign-expired-drop-decision-line",
      obgFExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(obgFExpiredStatus),
      obgFExpiredStatus
    );
    check(
      "orphanBareGateForeign-expired-drop-expired-line-present",
      obgFExpired === true && /^- expired queued switch:/m.test(obgFExpiredStatus),
      obgFExpiredStatus
    );
    let obgFCalls = 0;
    gOrphanBareGateForeign.extNs.setDbRowReader(() => {
      obgFCalls++;
      return { model: FALLBACK_SHORT, provider_id: "evil-pid" };
    });
    gOrphanBareGateForeign.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
    gOrphanBareGateForeign.session._mode = "applied";
    gOrphanBareGateForeign.session.emit({
      type: "session.model_change",
      data: { newModel: FALLBACK_SHORT, previousModel: SPARK },
    });
    const obgFFragWait = await waitFor(async () =>
      /^- last decision: \S+ stand-down \([^)]*orphan dropped\)$/m.test(await gOrphanBareGateForeign.status())
    );
    const obgFFragStatus = await gOrphanBareGateForeign.status();
    gOrphanBareGateForeign.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-obgF1", success: false, outcomeReason: "settle-marker-obgF1" },
    });
    const obgFMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-obgF1\)$/m.test(await gOrphanBareGateForeign.status())
    );
    const obgFPostStatus = await gOrphanBareGateForeign.status();
    check(
      "orphanBareGateForeign-decision-orphan-dropped",
      obgFMarkerSettled === true &&
        obgFFragWait === true &&
        /^- last decision: \S+ stand-down \([^)]*orphan dropped\)$/m.test(obgFFragStatus),
      obgFFragStatus
    );
    check(
      "orphanBareGateForeign-not-adopted-not-swapped",
      obgFMarkerSettled === true && !isSwapped(obgFPostStatus),
      obgFPostStatus
    );
    check(
      "orphanBareGateForeign-no-restore-switch",
      obgFMarkerSettled === true &&
        gOrphanBareGateForeign.session._switches.length === 1 &&
        gOrphanBareGateForeign.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanBareGateForeign.session._switches)
    );
    check(
      "orphanBareGateForeign-expired-line-absent-after-drop",
      obgFMarkerSettled === true && !/^- expired queued switch:/m.test(obgFPostStatus),
      obgFPostStatus
    );
    check(
      "orphanBareGateForeign-no-queued-line",
      obgFMarkerSettled === true && !/^- swap queued:/m.test(obgFPostStatus),
      obgFPostStatus
    );
    check(
      "orphanBareGateForeign-consulted-db",
      obgFMarkerSettled === true && obgFCalls >= 1,
      `dbCalls=${obgFCalls}`
    );
  } finally {
    Date.now = realNowObgF;
  }
  gOrphanBareGateForeign.extNs.setDbRowReader(null);

  // ---- Round5 S3b. absent-source bare model_change: ours DB row adopts pending ----
  // Deferred pending (NOT orphan) from SPARK; live is the BARE fallback
  // short, the DB stub positively attributes that short to our provider,
  // and the model_change carries a bare newModel with NO source field and a
  // qualified previousModel. The absent-source bare gate must adopt via
  // model_change (SWAPPED) on that positive attribution and consult the DB.
  const gEventBareGateOurs = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gEventBareGateOurs.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ebgO1", model: SPARK } });
  gEventBareGateOurs.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ebgO1", success: false, error: "boom-ebgO1" } });
  const ebgOQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gEventBareGateOurs.status())
  );
  const ebgOSetupStatus = await gEventBareGateOurs.status();
  check(
    "eventBareGateOurs-setup-swap-queued-line",
    ebgOQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ebgOSetupStatus),
    ebgOSetupStatus
  );
  check(
    "eventBareGateOurs-setup-one-switch-call",
    ebgOQueued === true && gEventBareGateOurs.session._switches.length === 1 && gEventBareGateOurs.session._switches[0].modelId === DEEP,
    JSON.stringify(gEventBareGateOurs.session._switches)
  );
  let ebgOCalls = 0;
  gEventBareGateOurs.extNs.setDbRowReader(() => {
    ebgOCalls++;
    return { model: FALLBACK_SHORT, provider_id: PID };
  });
  gEventBareGateOurs.session._live = { modelId: FALLBACK_SHORT, reasoningEffort: "max" };
  gEventBareGateOurs.session.emit({
    type: "session.model_change",
    data: { newModel: FALLBACK_SHORT, previousModel: SPARK },
  });
  const ebgOAdopted = await waitFor(async () =>
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(await gEventBareGateOurs.status())
  );
  const ebgOAdoptStatus = await gEventBareGateOurs.status();
  gEventBareGateOurs.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ebgO1", success: false, outcomeReason: "settle-marker-ebgO1" },
  });
  const ebgOMarkerSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ebgO1\)$/m.test(await gEventBareGateOurs.status())
  );
  const ebgOPostStatus = await gEventBareGateOurs.status();
  check(
    "eventBareGateOurs-adopted-decision-line",
    ebgOMarkerSettled === true &&
      ebgOAdopted === true &&
      /^- last decision: \S+ swapped \(adopted deferred fallback switch via model_change\)$/m.test(ebgOAdoptStatus),
    ebgOAdoptStatus
  );
  check(
    "eventBareGateOurs-adopted-swapped-present",
    ebgOMarkerSettled === true && isSwapped(ebgOPostStatus),
    ebgOPostStatus
  );
  check(
    "eventBareGateOurs-adopted-no-queued-line",
    ebgOMarkerSettled === true && !/^- swap queued:/m.test(ebgOPostStatus),
    ebgOPostStatus
  );
  check(
    "eventBareGateOurs-adopted-no-new-switch",
    ebgOMarkerSettled === true &&
      gEventBareGateOurs.session._switches.length === 1 &&
      gEventBareGateOurs.session._switches[0].modelId === DEEP,
    JSON.stringify(gEventBareGateOurs.session._switches)
  );
  check(
    "eventBareGateOurs-consulted-db",
    ebgOMarkerSettled === true && ebgOCalls >= 1,
    `dbCalls=${ebgOCalls}`
  );
  check(
    "eventBareGateOurs-adopted-no-expired-line",
    ebgOMarkerSettled === true && !/^- expired queued switch:/m.test(ebgOPostStatus),
    ebgOPostStatus
  );
  gEventBareGateOurs.extNs.setDbRowReader(null);

  // ---- Round6 T1. orphan live-check past orphan TTL on FAILURE: dropped, not adopted ----
  // Orphan created via the B2 posture (deferred pending from SPARK, then a
  // +16min success on the origin stashes the orphan; mirror
  // orphanLiveCheckSuccess). The mocked clock then advances a further
  // +16min (cumulative +32min offset, so the orphan is past its own TTL)
  // and the queued switch is found silently drained to DEEP/PID. A FAILURE
  // must NOT adopt the expired orphan: no SWAPPED, no new switch call, the
  // expired-queued line clears, and the decision is the expired-orphan
  // stand-down. The decision status is captured before the settle marker
  // (expiredForeignDrops pattern) so the marker's ignored decision cannot
  // mask it; the drop invariants are gated on the marker settle only, so
  // they pass/fail on the drop itself, not on the decision wording.
  const gOrphanLiveCheckTtlFailure = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanLiveCheckTtlFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "otf1", model: SPARK } });
  gOrphanLiveCheckTtlFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "otf1", success: false, error: "boom-otf1" } });
  const otfQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanLiveCheckTtlFailure.status())
  );
  const otfSetupStatus = await gOrphanLiveCheckTtlFailure.status();
  check(
    "orphanLiveCheckTtlFailure-setup-swap-queued-line",
    otfQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(otfSetupStatus),
    otfSetupStatus
  );
  check(
    "orphanLiveCheckTtlFailure-setup-one-switch-call",
    otfQueued === true && gOrphanLiveCheckTtlFailure.session._switches.length === 1 && gOrphanLiveCheckTtlFailure.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanLiveCheckTtlFailure.session._switches)
  );
  const realNowOtf = Date.now;
  Date.now = () => realNowOtf() + 16 * 60 * 1000;
  try {
    // +16min success still on the ORIGIN (live remains SPARK/PID): expiry drop -> orphan.
    gOrphanLiveCheckTtlFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "otf2", model: SPARK } });
    gOrphanLiveCheckTtlFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "otf2", success: true, model: SPARK } });
    const otfExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanLiveCheckTtlFailure.status())
    );
    const otfExpiredStatus = await gOrphanLiveCheckTtlFailure.status();
    check(
      "orphanLiveCheckTtlFailure-expired-drop-decision-line",
      otfExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(otfExpiredStatus),
      otfExpiredStatus
    );
    check(
      "orphanLiveCheckTtlFailure-expired-drop-no-queued-line",
      otfExpired === true && !/^- swap queued:/m.test(otfExpiredStatus),
      otfExpiredStatus
    );
    check(
      "orphanLiveCheckTtlFailure-expired-drop-expired-line-present",
      otfExpired === true && /^- expired queued switch:/m.test(otfExpiredStatus),
      otfExpiredStatus
    );
    // A further +16min (cumulative +32min mocked offset): the orphan is now
    // past its TTL. The queued switch drains silently (NO model_change),
    // then a FAILURE on the fallback must drop the expired orphan.
    Date.now = () => realNowOtf() + 32 * 60 * 1000;
    gOrphanLiveCheckTtlFailure.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanLiveCheckTtlFailure.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "otf3", model: DEEP } });
    gOrphanLiveCheckTtlFailure.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "otf3", success: false, error: "boom-otf3" } });
    const otfDropped = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(expired queued switch dropped; orphan dropped\)$/m.test(await gOrphanLiveCheckTtlFailure.status())
    );
    const otfDroppedStatus = await gOrphanLiveCheckTtlFailure.status();
    gOrphanLiveCheckTtlFailure.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-otf1", success: false, outcomeReason: "settle-marker-otf1" },
    });
    const otfMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-otf1\)$/m.test(await gOrphanLiveCheckTtlFailure.status())
    );
    const otfStatus = await gOrphanLiveCheckTtlFailure.status();
    check(
      "orphanLiveCheckTtlFailure-expired-orphan-decision-line",
      otfMarkerSettled === true &&
        otfDropped === true &&
        /^- last decision: \S+ stand-down \(expired queued switch dropped; orphan dropped\)$/m.test(otfDroppedStatus),
      otfDroppedStatus
    );
    check(
      "orphanLiveCheckTtlFailure-not-adopted-not-swapped",
      otfMarkerSettled === true && isArmed(otfStatus) && !isSwapped(otfStatus),
      otfStatus
    );
    check(
      "orphanLiveCheckTtlFailure-no-new-switch-call",
      otfMarkerSettled === true &&
        gOrphanLiveCheckTtlFailure.session._switches.length === 1 &&
        gOrphanLiveCheckTtlFailure.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanLiveCheckTtlFailure.session._switches)
    );
    check(
      "orphanLiveCheckTtlFailure-expired-line-absent",
      otfMarkerSettled === true && !/^- expired queued switch:/m.test(otfStatus),
      otfStatus
    );
    check(
      "orphanLiveCheckTtlFailure-no-queued-line",
      otfMarkerSettled === true && !/^- swap queued:/m.test(otfStatus),
      otfStatus
    );
  } finally {
    Date.now = realNowOtf;
  }

  // ---- Round6 T2. orphan live-check past orphan TTL on SUCCESS: cleared silently no more ----
  // Same orphan creation as T1 (B2 posture, +16min success on the origin).
  // A further +16min (cumulative +32min) puts the orphan past its TTL; the
  // queued switch is found silently drained to DEEP/PID and a SUCCESS must
  // clear the orphan without adopting it: no restore switch (the switch
  // count stays at the one deferred fallback call), the expired-queued
  // line clears, and the clear now records the expired-orphan stand-down
  // decision instead of going silent. Decision captured before the settle
  // marker, invariants gated on the marker settle (T1 pattern).
  const gOrphanLiveCheckTtlSuccess = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanLiveCheckTtlSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ots1", model: SPARK } });
  gOrphanLiveCheckTtlSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ots1", success: false, error: "boom-ots1" } });
  const otsQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanLiveCheckTtlSuccess.status())
  );
  const otsSetupStatus = await gOrphanLiveCheckTtlSuccess.status();
  check(
    "orphanLiveCheckTtlSuccess-setup-swap-queued-line",
    otsQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(otsSetupStatus),
    otsSetupStatus
  );
  check(
    "orphanLiveCheckTtlSuccess-setup-one-switch-call",
    otsQueued === true && gOrphanLiveCheckTtlSuccess.session._switches.length === 1 && gOrphanLiveCheckTtlSuccess.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanLiveCheckTtlSuccess.session._switches)
  );
  const realNowOts = Date.now;
  Date.now = () => realNowOts() + 16 * 60 * 1000;
  try {
    // +16min success still on the ORIGIN (live remains SPARK/PID): expiry drop -> orphan.
    gOrphanLiveCheckTtlSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ots2", model: SPARK } });
    gOrphanLiveCheckTtlSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ots2", success: true, model: SPARK } });
    const otsExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanLiveCheckTtlSuccess.status())
    );
    const otsExpiredStatus = await gOrphanLiveCheckTtlSuccess.status();
    check(
      "orphanLiveCheckTtlSuccess-expired-drop-decision-line",
      otsExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(otsExpiredStatus),
      otsExpiredStatus
    );
    check(
      "orphanLiveCheckTtlSuccess-expired-drop-no-queued-line",
      otsExpired === true && !/^- swap queued:/m.test(otsExpiredStatus),
      otsExpiredStatus
    );
    check(
      "orphanLiveCheckTtlSuccess-expired-drop-expired-line-present",
      otsExpired === true && /^- expired queued switch:/m.test(otsExpiredStatus),
      otsExpiredStatus
    );
    // A further +16min (cumulative +32min): orphan past its TTL. Silent
    // drain to DEEP/PID (NO model_change), then SUCCESS.
    Date.now = () => realNowOts() + 32 * 60 * 1000;
    gOrphanLiveCheckTtlSuccess.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanLiveCheckTtlSuccess.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ots3", model: DEEP } });
    gOrphanLiveCheckTtlSuccess.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ots3", success: true, model: DEEP } });
    const otsCleared = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(expired queued switch dropped; orphan dropped\)$/m.test(await gOrphanLiveCheckTtlSuccess.status())
    );
    const otsClearedStatus = await gOrphanLiveCheckTtlSuccess.status();
    gOrphanLiveCheckTtlSuccess.session.emit({
      type: "session.compaction_complete",
      data: { compactionAttemptId: "marker-ots1", success: false, outcomeReason: "settle-marker-ots1" },
    });
    const otsMarkerSettled = await waitFor(async () =>
      /^- last decision: \S+ ignored \(settle-marker-ots1\)$/m.test(await gOrphanLiveCheckTtlSuccess.status())
    );
    const otsStatus = await gOrphanLiveCheckTtlSuccess.status();
    check(
      "orphanLiveCheckTtlSuccess-expired-orphan-decision-line",
      otsMarkerSettled === true &&
        otsCleared === true &&
        /^- last decision: \S+ stand-down \(expired queued switch dropped; orphan dropped\)$/m.test(otsClearedStatus),
      otsClearedStatus
    );
    check(
      "orphanLiveCheckTtlSuccess-not-adopted-not-swapped",
      otsMarkerSettled === true && isArmed(otsStatus) && !isSwapped(otsStatus),
      otsStatus
    );
    check(
      "orphanLiveCheckTtlSuccess-no-restore-switch",
      otsMarkerSettled === true &&
        gOrphanLiveCheckTtlSuccess.session._switches.length === 1 &&
        gOrphanLiveCheckTtlSuccess.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanLiveCheckTtlSuccess.session._switches)
    );
    check(
      "orphanLiveCheckTtlSuccess-expired-line-absent",
      otsMarkerSettled === true && !/^- expired queued switch:/m.test(otsStatus),
      otsStatus
    );
    check(
      "orphanLiveCheckTtlSuccess-no-queued-line",
      otsMarkerSettled === true && !/^- swap queued:/m.test(otsStatus),
      otsStatus
    );
  } finally {
    Date.now = realNowOts;
  }

  // ---- Round6 T3. aged foreign drop on failure stashes the orphan ----
  // Deferred pending from SPARK; at +16min a FAILURE arrives while live is
  // the bare fallback short on a FOREIGN provider (evil-pid): the
  // attributable-drop branch (pending expired) must stash the orphan even
  // though the live fallback is not ours, keeping the existing
  // attributable-dropped decision wording. The expired-queued line must be
  // present while stashed. When our own switch is later found silently
  // drained to DEEP/PID, a SUCCESS must adopt the orphan via the live
  // model check and restore SPARK/PID in that event.
  const gAgedForeignDropStashesOrphan = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gAgedForeignDropStashesOrphan.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "afd1", model: SPARK } });
  gAgedForeignDropStashesOrphan.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "afd1", success: false, error: "boom-afd1" } });
  const afdQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gAgedForeignDropStashesOrphan.status())
  );
  const afdSetupStatus = await gAgedForeignDropStashesOrphan.status();
  check(
    "agedForeignDropStashesOrphan-setup-swap-queued-line",
    afdQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(afdSetupStatus),
    afdSetupStatus
  );
  check(
    "agedForeignDropStashesOrphan-setup-one-switch-call",
    afdQueued === true && gAgedForeignDropStashesOrphan.session._switches.length === 1 && gAgedForeignDropStashesOrphan.session._switches[0].modelId === DEEP,
    JSON.stringify(gAgedForeignDropStashesOrphan.session._switches)
  );
  gAgedForeignDropStashesOrphan.session._live = { modelId: FALLBACK_SHORT, providerId: "evil-pid", reasoningEffort: "max" };
  const realNowAfd = Date.now;
  Date.now = () => realNowAfd() + 16 * 60 * 1000;
  try {
    // +16min FAILURE on the foreign same-short live: attributable drop of
    // the expired pending, which must stash the orphan.
    gAgedForeignDropStashesOrphan.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "afd2", model: FALLBACK_SHORT } });
    gAgedForeignDropStashesOrphan.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "afd2", success: false, error: "boom-afd2" } });
    const afdDropped = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(live fallback model not attributable to pending swap; pending dropped\)$/m.test(await gAgedForeignDropStashesOrphan.status())
    );
    const afdDropStatus = await gAgedForeignDropStashesOrphan.status();
    check(
      "agedForeignDropStashesOrphan-attributable-drop-decision-line",
      afdDropped === true && /^- last decision: \S+ stand-down \(live fallback model not attributable to pending swap; pending dropped\)$/m.test(afdDropStatus),
      afdDropStatus
    );
    check(
      "agedForeignDropStashesOrphan-expired-line-present",
      afdDropped === true && /^- expired queued switch:/m.test(afdDropStatus),
      afdDropStatus
    );
    check(
      "agedForeignDropStashesOrphan-not-swapped",
      afdDropped === true && isArmed(afdDropStatus) && !isSwapped(afdDropStatus) && !/^- swap queued:/m.test(afdDropStatus),
      afdDropStatus
    );
    check(
      "agedForeignDropStashesOrphan-one-switch-call",
      afdDropped === true && gAgedForeignDropStashesOrphan.session._switches.length === 1 && gAgedForeignDropStashesOrphan.session._switches[0].modelId === DEEP,
      JSON.stringify(gAgedForeignDropStashesOrphan.session._switches)
    );
    // Our queued switch is later found silently drained to DEEP/PID: a
    // SUCCESS must adopt the orphan via the live check and restore origin.
    gAgedForeignDropStashesOrphan.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gAgedForeignDropStashesOrphan.session._mode = "applied";
    gAgedForeignDropStashesOrphan.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "afd3", model: DEEP } });
    gAgedForeignDropStashesOrphan.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "afd3", success: true, model: DEEP } });
    const afdRestored = await waitFor(async () => {
      const s = await gAgedForeignDropStashesOrphan.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gAgedForeignDropStashesOrphan.session._switches.length === 2;
    });
    const afdFinalStatus = await gAgedForeignDropStashesOrphan.status();
    check(
      "agedForeignDropStashesOrphan-restored-armed-not-swapped",
      afdRestored === true && isArmed(afdFinalStatus) && !isSwapped(afdFinalStatus),
      afdFinalStatus
    );
    check(
      "agedForeignDropStashesOrphan-restored-decision-line",
      afdRestored === true && /^- last decision: \S+ restored \(muse-spark-1\.3-contributor\)$/m.test(afdFinalStatus),
      afdFinalStatus
    );
    check(
      "agedForeignDropStashesOrphan-restored-expired-line-absent",
      afdRestored === true && !/^- expired queued switch:/m.test(afdFinalStatus),
      afdFinalStatus
    );
    check(
      "agedForeignDropStashesOrphan-restore-two-switch-calls",
      afdRestored === true && gAgedForeignDropStashesOrphan.session._switches.length === 2,
      JSON.stringify(gAgedForeignDropStashesOrphan.session._switches)
    );
    check(
      "agedForeignDropStashesOrphan-restore-switch-model-origin",
      afdRestored === true && gAgedForeignDropStashesOrphan.session._switches[1] && gAgedForeignDropStashesOrphan.session._switches[1].modelId === SPARK,
      JSON.stringify(gAgedForeignDropStashesOrphan.session._switches)
    );
    check(
      "agedForeignDropStashesOrphan-restore-switch-provider-pid",
      afdRestored === true && gAgedForeignDropStashesOrphan.session._switches[1] && gAgedForeignDropStashesOrphan.session._switches[1].providerId === PID,
      JSON.stringify(gAgedForeignDropStashesOrphan.session._switches)
    );
  } finally {
    Date.now = realNowAfd;
  }

  // ---- Round6 T5. failure live-check with intervening picker override ----
  // Deferred pending from SPARK; an intervening model_picker change drains
  // first (MIMO, pending kept with interveningModel=MIMO; mirror
  // liveCheckInterveningRestores but on the FAILURE path). The queued
  // fallback switch then drains UNOBSERVED within the TTL (live silently
  // DEEP/PID, NO drain event): a FAILURE must adopt via the live model
  // check with the intervening override — SWAPPED reads moved from the
  // qualified MIMO, no new switch call — and a following SUCCESS must
  // restore MIMO/PID, not the pre-failure origin SPARK.
  const gFailureLiveCheckInterveningRestores = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gFailureLiveCheckInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "flr1", model: SPARK } });
  gFailureLiveCheckInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "flr1", success: false, error: "boom-flr1" } });
  const flrQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gFailureLiveCheckInterveningRestores.status())
  );
  const flrSetupStatus = await gFailureLiveCheckInterveningRestores.status();
  check(
    "failureLiveCheckInterveningRestores-setup-swap-queued-line",
    flrQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(flrSetupStatus),
    flrSetupStatus
  );
  check(
    "failureLiveCheckInterveningRestores-setup-one-switch-call",
    flrQueued === true && gFailureLiveCheckInterveningRestores.session._switches.length === 1 && gFailureLiveCheckInterveningRestores.session._switches[0].modelId === DEEP,
    JSON.stringify(gFailureLiveCheckInterveningRestores.session._switches)
  );
  // Intervening change drains first: the user picked MIMO in the picker.
  gFailureLiveCheckInterveningRestores.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gFailureLiveCheckInterveningRestores.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, providerId: PID, previousModel: SPARK, previousProviderId: PID, source: "model_picker" },
  });
  gFailureLiveCheckInterveningRestores.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-flr-keep", success: false, outcomeReason: "settle-marker-flr-keep" },
  });
  const flrInterveningSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-flr-keep\)$/m.test(await gFailureLiveCheckInterveningRestores.status())
  );
  const flrKeptStatus = await gFailureLiveCheckInterveningRestores.status();
  check(
    "failureLiveCheckInterveningRestores-intervening-still-queued",
    flrInterveningSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(flrKeptStatus) &&
      !isSwapped(flrKeptStatus),
    flrKeptStatus
  );
  check(
    "failureLiveCheckInterveningRestores-intervening-one-switch-call",
    flrInterveningSettled === true && gFailureLiveCheckInterveningRestores.session._switches.length === 1,
    JSON.stringify(gFailureLiveCheckInterveningRestores.session._switches)
  );
  check(
    "failureLiveCheckInterveningRestores-intervening-no-expired-line",
    flrInterveningSettled === true && !/^- expired queued switch:/m.test(flrKeptStatus),
    flrKeptStatus
  );
  // Silent drain within the TTL (NO model_change), then FAILURE.
  gFailureLiveCheckInterveningRestores.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
  gFailureLiveCheckInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "flr2", model: DEEP } });
  gFailureLiveCheckInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "flr2", success: false, error: "boom-flr2" } });
  const flrAdopted = await waitFor(async () =>
    /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(await gFailureLiveCheckInterveningRestores.status())
  );
  const flrAdoptStatus = await gFailureLiveCheckInterveningRestores.status();
  check(
    "failureLiveCheckInterveningRestores-adopted-decision-line",
    flrAdopted === true && /^- last decision: \S+ swapped \(adopted deferred fallback switch via live model check\)$/m.test(flrAdoptStatus),
    flrAdoptStatus
  );
  check(
    "failureLiveCheckInterveningRestores-adopted-swapped-from-mimo",
    flrAdopted === true &&
      isSwapped(flrAdoptStatus) &&
      /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/mimo-v2\.6-pro to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(flrAdoptStatus),
    flrAdoptStatus
  );
  check(
    "failureLiveCheckInterveningRestores-adopted-no-new-switch-call",
    flrAdopted === true &&
      gFailureLiveCheckInterveningRestores.session._switches.length === 1 &&
      gFailureLiveCheckInterveningRestores.session._switches[0].modelId === DEEP,
    JSON.stringify(gFailureLiveCheckInterveningRestores.session._switches)
  );
  check(
    "failureLiveCheckInterveningRestores-adopted-no-queued-line",
    flrAdopted === true && !/^- swap queued:/m.test(flrAdoptStatus),
    flrAdoptStatus
  );
  check(
    "failureLiveCheckInterveningRestores-adopted-no-expired-line",
    flrAdopted === true && !/^- expired queued switch:/m.test(flrAdoptStatus),
    flrAdoptStatus
  );
  // A following success restores the INTERVENING model MIMO/PID.
  gFailureLiveCheckInterveningRestores.session._mode = "applied";
  gFailureLiveCheckInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "flr3", model: DEEP } });
  gFailureLiveCheckInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "flr3", success: true, model: DEEP } });
  const flrRestored = await waitFor(async () => {
    const s = await gFailureLiveCheckInterveningRestores.status();
    return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gFailureLiveCheckInterveningRestores.session._switches.length === 2;
  });
  const flrFinalStatus = await gFailureLiveCheckInterveningRestores.status();
  check(
    "failureLiveCheckInterveningRestores-restored-armed-not-swapped",
    flrRestored === true && isArmed(flrFinalStatus) && !isSwapped(flrFinalStatus),
    flrFinalStatus
  );
  check(
    "failureLiveCheckInterveningRestores-restored-decision-mimo",
    flrRestored === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(flrFinalStatus),
    flrFinalStatus
  );
  check(
    "failureLiveCheckInterveningRestores-restore-two-switch-calls",
    flrRestored === true && gFailureLiveCheckInterveningRestores.session._switches.length === 2,
    JSON.stringify(gFailureLiveCheckInterveningRestores.session._switches)
  );
  check(
    "failureLiveCheckInterveningRestores-restore-switch-model-mimo",
    flrRestored === true && gFailureLiveCheckInterveningRestores.session._switches[1] && gFailureLiveCheckInterveningRestores.session._switches[1].modelId === MIMO,
    JSON.stringify(gFailureLiveCheckInterveningRestores.session._switches)
  );
  check(
    "failureLiveCheckInterveningRestores-restore-switch-provider-pid",
    flrRestored === true && gFailureLiveCheckInterveningRestores.session._switches[1] && gFailureLiveCheckInterveningRestores.session._switches[1].providerId === PID,
    JSON.stringify(gFailureLiveCheckInterveningRestores.session._switches)
  );
  check(
    "failureLiveCheckInterveningRestores-restored-no-expired-line",
    flrRestored === true && !/^- expired queued switch:/m.test(flrFinalStatus),
    flrFinalStatus
  );

  // ---- Round6 T6. orphan failure live-check with intervening override ----
  // Deferred pending from SPARK; an intervening model_command drains first
  // (MIMO, pending kept with interveningModel=MIMO); a +16min SUCCESS while
  // live is still MIMO takes the expiry drop, stashing the orphan INCLUDING
  // the intervening model (mirror orphanInterveningAdopts, but with NO
  // drain event afterwards). The queued fallback switch is then found
  // silently drained to DEEP/PID and a FAILURE must adopt the orphan via
  // the live model check with the intervening override — SWAPPED reads
  // moved from MIMO, adopted-expired decision, no new switch call — and a
  // following SUCCESS must restore MIMO/PID.
  const gOrphanFailureInterveningRestores = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ofi1", model: SPARK } });
  gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ofi1", success: false, error: "boom-ofi1" } });
  const ofiQueued = await waitFor(async () =>
    /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(await gOrphanFailureInterveningRestores.status())
  );
  const ofiSetupStatus = await gOrphanFailureInterveningRestores.status();
  check(
    "orphanFailureInterveningRestores-setup-swap-queued-line",
    ofiQueued === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ofiSetupStatus),
    ofiSetupStatus
  );
  check(
    "orphanFailureInterveningRestores-setup-one-switch-call",
    ofiQueued === true && gOrphanFailureInterveningRestores.session._switches.length === 1 && gOrphanFailureInterveningRestores.session._switches[0].modelId === DEEP,
    JSON.stringify(gOrphanFailureInterveningRestores.session._switches)
  );
  // Intervening queued-ahead change drains first (model_command, MIMO).
  gOrphanFailureInterveningRestores.session._live = { modelId: MIMO, providerId: PID, reasoningEffort: "max" };
  gOrphanFailureInterveningRestores.session.emit({
    type: "session.model_change",
    data: { newModel: MIMO, providerId: PID, previousModel: SPARK, previousProviderId: PID, source: "model_command" },
  });
  gOrphanFailureInterveningRestores.session.emit({
    type: "session.compaction_complete",
    data: { compactionAttemptId: "marker-ofi-keep", success: false, outcomeReason: "settle-marker-ofi-keep" },
  });
  const ofiInterveningSettled = await waitFor(async () =>
    /^- last decision: \S+ ignored \(settle-marker-ofi-keep\)$/m.test(await gOrphanFailureInterveningRestores.status())
  );
  const ofiKeptStatus = await gOrphanFailureInterveningRestores.status();
  check(
    "orphanFailureInterveningRestores-intervening-still-queued",
    ofiInterveningSettled === true &&
      /^- swap queued: deepseek-v4\.1-flash switch deferred; adopts when it drains \(from c54b9653-0828-4c58-9a6f-bc67320cfea8\/muse-spark-1\.3-contributor\)$/m.test(ofiKeptStatus) &&
      !isSwapped(ofiKeptStatus),
    ofiKeptStatus
  );
  check(
    "orphanFailureInterveningRestores-intervening-one-switch-call",
    ofiInterveningSettled === true && gOrphanFailureInterveningRestores.session._switches.length === 1,
    JSON.stringify(gOrphanFailureInterveningRestores.session._switches)
  );
  check(
    "orphanFailureInterveningRestores-intervening-no-expired-line",
    ofiInterveningSettled === true && !/^- expired queued switch:/m.test(ofiKeptStatus),
    ofiKeptStatus
  );
  const realNowOfi = Date.now;
  Date.now = () => realNowOfi() + 16 * 60 * 1000;
  try {
    // +16min SUCCESS still on the intervening MIMO (live remains MIMO):
    // expiry drop stashes the orphan including the intervening model.
    gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ofi2", model: MIMO } });
    gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ofi2", success: true, model: MIMO } });
    const ofiExpired = await waitFor(async () =>
      /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(await gOrphanFailureInterveningRestores.status())
    );
    const ofiExpiredStatus = await gOrphanFailureInterveningRestores.status();
    check(
      "orphanFailureInterveningRestores-expired-drop-decision-line",
      ofiExpired === true && /^- last decision: \S+ stand-down \(pending fallback switch expired; pending dropped\)$/m.test(ofiExpiredStatus),
      ofiExpiredStatus
    );
    check(
      "orphanFailureInterveningRestores-expired-drop-no-queued-line",
      ofiExpired === true && !/^- swap queued:/m.test(ofiExpiredStatus),
      ofiExpiredStatus
    );
    check(
      "orphanFailureInterveningRestores-expired-drop-expired-line-present",
      ofiExpired === true && /^- expired queued switch:/m.test(ofiExpiredStatus),
      ofiExpiredStatus
    );
    // Silent drain (NO model_change) within the orphan TTL, then FAILURE:
    // the orphan must adopt via the live check with the intervening override.
    gOrphanFailureInterveningRestores.session._live = { modelId: DEEP, providerId: PID, reasoningEffort: "max" };
    gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ofi3", model: DEEP } });
    gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ofi3", success: false, error: "boom-ofi3" } });
    const ofiAdopted = await waitFor(async () =>
      /^- last decision: \S+ swapped \(adopted expired queued fallback switch via live model check\)$/m.test(await gOrphanFailureInterveningRestores.status())
    );
    const ofiAdoptStatus = await gOrphanFailureInterveningRestores.status();
    check(
      "orphanFailureInterveningRestores-adopted-expired-decision-line",
      ofiAdopted === true && /^- last decision: \S+ swapped \(adopted expired queued fallback switch via live model check\)$/m.test(ofiAdoptStatus),
      ofiAdoptStatus
    );
    check(
      "orphanFailureInterveningRestores-adopted-swapped-from-mimo",
      ofiAdopted === true &&
        isSwapped(ofiAdoptStatus) &&
        /^- SWAPPED: session moved from c54b9653-0828-4c58-9a6f-bc67320cfea8\/mimo-v2\.6-pro to deepseek-v4\.1-flash; restore on next successful compaction$/m.test(ofiAdoptStatus),
      ofiAdoptStatus
    );
    check(
      "orphanFailureInterveningRestores-adopted-no-new-switch-call",
      ofiAdopted === true &&
        gOrphanFailureInterveningRestores.session._switches.length === 1 &&
        gOrphanFailureInterveningRestores.session._switches[0].modelId === DEEP,
      JSON.stringify(gOrphanFailureInterveningRestores.session._switches)
    );
    check(
      "orphanFailureInterveningRestores-adopted-no-queued-line",
      ofiAdopted === true && !/^- swap queued:/m.test(ofiAdoptStatus),
      ofiAdoptStatus
    );
    check(
      "orphanFailureInterveningRestores-adopted-expired-line-absent",
      ofiAdopted === true && !/^- expired queued switch:/m.test(ofiAdoptStatus),
      ofiAdoptStatus
    );
    // A following success restores the INTERVENING model MIMO/PID.
    gOrphanFailureInterveningRestores.session._mode = "applied";
    gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ofi4", model: DEEP } });
    gOrphanFailureInterveningRestores.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ofi4", success: true, model: DEEP } });
    const ofiRestored = await waitFor(async () => {
      const s = await gOrphanFailureInterveningRestores.status();
      return isArmed(s) && !isSwapped(s) && !/^- swap queued:/m.test(s) && gOrphanFailureInterveningRestores.session._switches.length === 2;
    });
    const ofiFinalStatus = await gOrphanFailureInterveningRestores.status();
    check(
      "orphanFailureInterveningRestores-restored-armed-not-swapped",
      ofiRestored === true && isArmed(ofiFinalStatus) && !isSwapped(ofiFinalStatus),
      ofiFinalStatus
    );
    check(
      "orphanFailureInterveningRestores-restored-decision-mimo",
      ofiRestored === true && /^- last decision: \S+ restored \(mimo-v2\.6-pro\)$/m.test(ofiFinalStatus),
      ofiFinalStatus
    );
    check(
      "orphanFailureInterveningRestores-restored-expired-line-absent",
      ofiRestored === true && !/^- expired queued switch:/m.test(ofiFinalStatus),
      ofiFinalStatus
    );
    check(
      "orphanFailureInterveningRestores-restore-two-switch-calls",
      ofiRestored === true && gOrphanFailureInterveningRestores.session._switches.length === 2,
      JSON.stringify(gOrphanFailureInterveningRestores.session._switches)
    );
    check(
      "orphanFailureInterveningRestores-restore-switch-model-mimo",
      ofiRestored === true && gOrphanFailureInterveningRestores.session._switches[1] && gOrphanFailureInterveningRestores.session._switches[1].modelId === MIMO,
      JSON.stringify(gOrphanFailureInterveningRestores.session._switches)
    );
    check(
      "orphanFailureInterveningRestores-restore-switch-provider-pid",
      ofiRestored === true && gOrphanFailureInterveningRestores.session._switches[1] && gOrphanFailureInterveningRestores.session._switches[1].providerId === PID,
      JSON.stringify(gOrphanFailureInterveningRestores.session._switches)
    );
  } finally {
    Date.now = realNowOfi;
  }

  console.log(`\n${pass}/${total} passed`);
  process.exitCode = pass === total ? 0 : 1;
} finally {
  for (const d of sandboxes) {
    try {
      rmSync(d, { recursive: true, force: true });
    } catch {}
  }
}
