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
// CONSTRAINT: extension.mjs reads COMPACTION_GUARD_* at ESM top-level import
// time. Each createGuard() call pins process.env BEFORE importing the sandbox
// copy and restores it AFTER in a finally. Never set env after import and
// expect it to apply; never rely on ambient env (default cases clear both).
import { mkdtempSync, mkdirSync, writeFileSync, copyFileSync, rmSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, dirname } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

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

// Hermetic mock: no fs, no homedir, no DB. Programmable switch outcomes,
// records calls, updates _live ONLY on applied. setModel throws (prod must
// never use it). log captures options.
const MOCK_SDK = `
export const captured = { config: null, session: null };
export async function joinSession(config) {
  const session = {
    sessionId: "test-session-id",
    _eventHandler: null,
    _switches: [],
    _logs: [],
    _live: { modelId: "c54b9653-0828-4c58-9a6f-bc67320cfea8/muse-spark-1.3-contributor", providerId: "c54b9653-0828-4c58-9a6f-bc67320cfea8", reasoningEffort: "max" },
    _mode: "applied",
    _rejectMessage: "switch rejected by host",
    _getCurrentThrows: false,
    on(handler) { session._eventHandler = handler; return function() {}; },
    rpc: {
      model: {
        async switchTo(args) {
          const modelId = args.modelId;
          const reasoningEffort = args.reasoningEffort;
          session._switches.push({ modelId: modelId, reasoningEffort: reasoningEffort });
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
          let providerId = null;
          if (typeof modelId === "string" && modelId.indexOf("/") !== -1) {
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
  const saved = {};
  for (const k of KEYS) saved[k] = process.env[k];
  for (const k of KEYS) delete process.env[k];
  for (const [k, v] of Object.entries(env)) {
    if (v === null || v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
  const dir = mkdtempSync(join(tmpdir(), "guard-test-"));
  sandboxes.push(dir);
  try {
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
  // ---- static: prod no longer reads data.db; mock stays hermetic ----
  const extText = readFileSync(join(extRoot, "extension.mjs"), "utf8");
  check(
    "no-db-dependence",
    !extText.includes("data.db") && !/homedir/i.test(extText) && !/sqlite/i.test(extText),
    "extension.mjs must not reference data.db/homedir/sqlite"
  );
  check(
    "mock-hermetic-no-db",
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
  check("setModel-throws", threw === true, "mock setModel must throw");
  g1.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "v1", model: SPARK } });
  g1.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "v1", success: false, error: "boom" } });
  const g1swapped = await waitFor(async () => (await g1.status()).includes("SWAPPED"));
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
  check("stale-no-swap-armed", staleStatus.includes("armed") && !staleStatus.includes("SWAPPED"), staleStatus);
  check(
    "stale-honest-log-live-mismatch",
    staleLogged && hasLog(gStale.session, "live model is"),
    logsText(gStale.session)
  );
  gStale.session._mode = "applied";
  gStale.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "s2", model: SPARK } });
  gStale.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "s2", success: false, error: "boom2" } });
  const staleRetry = await waitFor(async () => (await gStale.status()).includes("SWAPPED"));
  check(
    "stale-retry-swaps",
    staleRetry && gStale.session._switches.length === 2,
    `${JSON.stringify(gStale.session._switches)} ${await gStale.status()}`
  );

  // ---- 2. deferred switch ----
  const gDef = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "deferred" });
  gDef.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "d1", model: SPARK } });
  gDef.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "d1", success: false, error: "boom" } });
  const defLogged = await waitFor(() => hasLog(gDef.session, "did not apply"));
  const defStatus = await gDef.status();
  check("deferred-no-swap-armed", defStatus.includes("armed") && !defStatus.includes("SWAPPED"), defStatus);
  check(
    "deferred-honest-log",
    defLogged && hasLog(gDef.session, "deferred"),
    logsText(gDef.session)
  );
  gDef.session._mode = "applied";
  gDef.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "d2", model: SPARK } });
  gDef.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "d2", success: false, error: "boom2" } });
  const defRetry = await waitFor(async () => (await gDef.status()).includes("SWAPPED"));
  check(
    "deferred-retry-second-switch",
    defRetry && gDef.session._switches.length === 2,
    `${JSON.stringify(gDef.session._switches)} ${await gDef.status()}`
  );

  // ---- 3. confirmation_required ----
  const gConf = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "confirmation" });
  gConf.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "c1", model: SPARK } });
  gConf.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "c1", success: false, error: "boom" } });
  const confLogged = await waitFor(() => hasLog(gConf.session, "did not apply"));
  const confStatus = await gConf.status();
  check("confirmation-no-swap-armed", confStatus.includes("armed") && !confStatus.includes("SWAPPED"), confStatus);
  check(
    "confirmation-honest-log",
    confLogged && hasLog(gConf.session, "confirmation"),
    logsText(gConf.session)
  );
  gConf.session._mode = "applied";
  gConf.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "c2", model: SPARK } });
  gConf.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "c2", success: false, error: "boom2" } });
  const confRetry = await waitFor(async () => (await gConf.status()).includes("SWAPPED"));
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
    rejLogged && hasLog(gRej.session, "switch rejected") && rejStatus.includes("armed") && !rejStatus.includes("SWAPPED"),
    `${logsText(gRej.session)} ${rejStatus}`
  );
  gRej.session._mode = "applied";
  gRej.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "r2", model: SPARK } });
  gRej.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "r2", success: false, error: "boom2" } });
  const rejRetry = await waitFor(async () => (await gRej.status()).includes("SWAPPED"));
  check(
    "rejected-retry-swaps",
    rejRetry && gRej.session._switches.length === 2,
    `${JSON.stringify(gRej.session._switches)} ${await gRej.status()}`
  );

  // ---- 4. restore carries ORIGINAL effort ----
  const gRes = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rs1", model: SPARK } });
  gRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rs1", success: false, error: "boom" } });
  const resSetup = await waitFor(async () => (await gRes.status()).includes("SWAPPED"));
  check("restore-setup-swapped", resSetup === true, await gRes.status());
  gRes.session._live.reasoningEffort = "low";
  gRes.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rs2", model: DEEP } });
  gRes.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rs2", success: true, model: DEEP } });
  const resArmed = await waitFor(async () => {
    const s = await gRes.status();
    return s.includes("armed") && !s.includes("SWAPPED");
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
  check("restore-log-restored", hasLog(gRes.session, "restored") && hasLog(gRes.session, SPARK_SHORT), logsText(gRes.session));

  // ---- 5. unknown success retains swap (fresh process, null last-seen) ----
  const gUnk = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gUnk.session.emit({ type: "session.compaction_complete", data: { success: false, error: "boom" } });
  const unkSetup = await waitFor(async () => (await gUnk.status()).includes("SWAPPED"));
  check("unknown-setup-swapped", unkSetup === true, await gUnk.status());
  gUnk.session.emit({ type: "session.compaction_complete", data: { success: true } });
  const unkKept = await waitFor(() => hasLog(gUnk.session, "keeping the DeepSeek swap"));
  check("unknown-keeping-log", unkKept === true, logsText(gUnk.session));
  check("unknown-retains-swapped", (await gUnk.status()).includes("SWAPPED"), await gUnk.status());

  // ---- 6. restore failure (deferred) retains, retry clears ----
  const gRF = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gRF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rf1", model: SPARK } });
  gRF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rf1", success: false, error: "boom" } });
  const rfSetup = await waitFor(async () => (await gRF.status()).includes("SWAPPED"));
  check("restoreFail-setup-swapped", rfSetup === true, await gRF.status());
  gRF.session._mode = "deferred";
  gRF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rf2", model: DEEP } });
  gRF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rf2", success: true, model: DEEP } });
  const rfLogged = await waitFor(() => hasLog(gRF.session, "did not apply"));
  const rfStatus = await gRF.status();
  check(
    "restoreFail-retained-with-error",
    rfStatus.includes("SWAPPED") && rfStatus.includes("last restore failed"),
    rfStatus
  );
  check("restoreFail-honest-log", rfLogged && hasLog(gRF.session, "will retry"), logsText(gRF.session));
  gRF.session._mode = "applied";
  gRF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "rf3", model: DEEP } });
  gRF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "rf3", success: true, model: DEEP } });
  const rfCleared = await waitFor(async () => {
    const s = await gRF.status();
    return s.includes("armed") && !s.includes("SWAPPED") && !s.includes("last restore failed");
  });
  check(
    "restoreFail-retry-clears",
    rfCleared && gRF.session._switches.length === 3,
    `${JSON.stringify(gRF.session._switches)} ${await gRF.status()}`
  );

  // ---- 7. foreign success stand-down ----
  const gFS = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gFS.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "fs1", model: SPARK } });
  gFS.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "fs1", success: false, error: "boom" } });
  const fsSetup = await waitFor(async () => (await gFS.status()).includes("SWAPPED"));
  check("foreignSuccess-setup-swapped", fsSetup === true, await gFS.status());
  gFS.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "fs2", success: true, model: MIMO } });
  const fsArmed = await waitFor(async () => {
    const s = await gFS.status();
    return s.includes("armed") && !s.includes("SWAPPED");
  });
  check("foreignSuccess-clears-armed", fsArmed === true, await gFS.status());
  check(
    "foreignSuccess-log-expected-vs-observed",
    hasLog(gFS.session, FALLBACK_SHORT) && (hasLog(gFS.session, MIMO) || hasLog(gFS.session, MIMO_SHORT)),
    logsText(gFS.session)
  );

  // ---- 8a. foreign failure: no switch ----
  const gFF = await createGuard({ live: { modelId: FOREIGN, providerId: "openai", reasoningEffort: "max" } });
  gFF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ff1", model: FOREIGN } });
  gFF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ff1", success: false, error: "x" } });
  const ffAppeared = await waitFor(() => gFF.session._switches.length > 0, { timeout: 300 });
  const ffStatus = await gFF.status();
  check(
    "foreign-failure-no-switch",
    ffAppeared === false && gFF.session._switches.length === 0 && ffStatus.includes("armed"),
    `${JSON.stringify(gFF.session._switches)} ${ffStatus}`
  );

  // ---- 8b. already-on-fallback failure: no switch ----
  const gOF = await createGuard({ live: { modelId: DEEP, providerId: PID, reasoningEffort: "max" } });
  gOF.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "of1", model: DEEP } });
  gOF.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "of1", success: false, error: "boom" } });
  const ofAppeared = await waitFor(() => gOF.session._switches.length > 0, { timeout: 300 });
  const ofStatus = await gOF.status();
  check(
    "on-fallback-failure-no-switch",
    ofAppeared === false && gOF.session._switches.length === 0 && ofStatus.includes("armed"),
    `${JSON.stringify(gOF.session._switches)} ${ofStatus}`
  );

  // ---- 8c. no-double-switch while swap active ----
  const gND = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gND.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nd1", model: SPARK } });
  gND.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nd1", success: false, error: "boom" } });
  const ndSetup = await waitFor(async () => (await gND.status()).includes("SWAPPED"));
  check("noDouble-setup-swapped", ndSetup === true && gND.session._switches.length === 1, await gND.status());
  gND.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nd2", model: DEEP } });
  gND.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nd2", success: false, error: "boom2" } });
  const ndSecond = await waitFor(() => gND.session._switches.length > 1, { timeout: 300 });
  check("noDouble-no-second-switch", ndSecond === false && gND.session._switches.length === 1, JSON.stringify(gND.session._switches));
  gND.session._live = { modelId: SPARK, providerId: PID, reasoningEffort: "max" };
  gND.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "nd3", model: SPARK } });
  gND.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "nd3", success: false, error: "boom3" } });
  const ndThird = await waitFor(() => gND.session._switches.length > 1, { timeout: 300 });
  check("noDouble-swap-guard-with-live-reset", ndThird === false && gND.session._switches.length === 1, JSON.stringify(gND.session._switches));

  // ---- 9. subagent events ignored ----
  const gSub = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gSub.session.emit({ type: "session.compaction_start", agentId: "sub1", data: { compactionAttemptId: "s1", model: SPARK } });
  gSub.session.emit({ type: "session.compaction_complete", agentId: "sub1", data: { compactionAttemptId: "s1", success: false, error: "boom", model: SPARK } });
  const subSwitched = await waitFor(() => gSub.session._switches.length > 0, { timeout: 300 });
  check("subagent-failure-no-switch", subSwitched === false && gSub.session._switches.length === 0, JSON.stringify(gSub.session._switches));
  check("subagent-no-state-change", (await gSub.status()).includes("no compaction observed yet"), await gSub.status());
  gSub.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "real1", model: SPARK } });
  gSub.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "real1", success: false, error: "boom" } });
  const subSetup = await waitFor(async () => (await gSub.status()).includes("SWAPPED"));
  check("subagent-setup-swapped", subSetup === true, await gSub.status());
  gSub.session.emit({ type: "session.compaction_complete", agentId: "sub2", data: { success: true, model: DEEP } });
  const subRestore = await waitFor(() => gSub.session._switches.length > 1, { timeout: 300 });
  check(
    "subagent-success-ignored",
    subRestore === false && gSub.session._switches.length === 1 && (await gSub.status()).includes("SWAPPED"),
    `${JSON.stringify(gSub.session._switches)} ${await gSub.status()}`
  );

  // ---- 10. error hook: /compaction/i + in-flight ----
  const gHook = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  await gHook.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "Compaction failed badly" });
  const hookNoStart = await waitFor(() => gHook.session._switches.length > 0, { timeout: 300 });
  check("hook-no-start-no-switch", hookNoStart === false && gHook.session._switches.length === 0, JSON.stringify(gHook.session._switches));
  gHook.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "h1", model: SPARK } });
  const hookInflight = await waitFor(async () => (await gHook.status()).includes(SPARK));
  check("hook-setup-inflight", hookInflight === true, await gHook.status());
  await gHook.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "payload too compact" });
  const hookCompact = await waitFor(() => gHook.session._switches.length > 0, { timeout: 300 });
  check("hook-compact-no-switch", hookCompact === false && gHook.session._switches.length === 0, `${JSON.stringify(gHook.session._switches)} ${logsText(gHook.session)}`);
  await gHook.config.hooks.onErrorOccurred({ errorContext: "model_call", error: "Compaction failed badly" });
  const hookSwitched = await waitFor(async () => (await gHook.status()).includes("SWAPPED"));
  check(
    "hook-with-both-switches",
    hookSwitched && gHook.session._switches.length === 1 && gHook.session._switches[0].modelId === DEEP,
    `${JSON.stringify(gHook.session._switches)} ${await gHook.status()}`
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
  const serSwapped = await waitFor(async () => (await gSer.status()).includes("SWAPPED"));
  const serSecond = await waitFor(() => gSer.session._switches.length > 1, { timeout: 300 });
  check(
    "serialization-single-switch",
    serSwapped && serSecond === false && gSer.session._switches.length === 1,
    `${JSON.stringify(gSer.session._switches)} ${await gSer.status()}`
  );

  // ---- R2a. foreign fallback (other-pid/custom) verifies against target ----
  const gFFB = await createGuard({ env: { COMPACTION_GUARD_FALLBACK_MODEL: FOREIGN_FALLBACK }, live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gFFB.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ffb1", model: SPARK } });
  gFFB.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ffb1", success: false, error: "boom" } });
  const ffbSwapped = await waitFor(async () => (await gFFB.status()).includes("SWAPPED"));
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
    return s.includes("armed") && !s.includes("SWAPPED");
  });
  check(
    "foreignFallback-restore-original",
    ffbRestored && gFFB.session._switches.length === 2 && gFFB.session._switches[1].modelId === SPARK,
    `${JSON.stringify(gFFB.session._switches)} ${await gFFB.status()}`
  );

  // ---- R2b. evil provider same-short must NOT count as fallback ----
  const gEvil = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gEvil.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "ev1", model: SPARK } });
  gEvil.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ev1", success: false, error: "boom" } });
  const evilSetup = await waitFor(async () => (await gEvil.status()).includes("SWAPPED"));
  check("evilFallback-setup-swapped", evilSetup === true, await gEvil.status());
  gEvil.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "ev2", success: true, model: EVIL_DEEP } });
  const evilArmed = await waitFor(async () => {
    const s = await gEvil.status();
    return s.includes("armed") && !s.includes("SWAPPED");
  });
  const evilNoSecond = await waitFor(() => gEvil.session._switches.length > 1, { timeout: 300 });
  check(
    "evilFallback-stands-down-no-restore",
    evilArmed && evilNoSecond === false && gEvil.session._switches.length === 1,
    `${JSON.stringify(gEvil.session._switches)} ${await gEvil.status()}`
  );
  check(
    "evilFallback-log-expected-vs-observed",
    hasLog(gEvil.session, FALLBACK_SHORT) && hasLog(gEvil.session, EVIL_DEEP),
    logsText(gEvil.session)
  );

  // ---- R2c. empty-string success retains ----
  const gEmpty = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gEmpty.session.emit({ type: "session.compaction_complete", data: { success: false, error: "boom" } });
  const emptySetup = await waitFor(async () => (await gEmpty.status()).includes("SWAPPED"));
  check("emptySuccess-setup-swapped", emptySetup === true, await gEmpty.status());
  gEmpty.session.emit({ type: "session.compaction_complete", data: { success: true, model: "" } });
  const emptyKept = await waitFor(() => hasLog(gEmpty.session, "keeping the DeepSeek swap"));
  check("emptySuccess-keeping-log", emptyKept === true, logsText(gEmpty.session));
  check("emptySuccess-retains-swapped", (await gEmpty.status()).includes("SWAPPED"), await gEmpty.status());

  // ---- R2d. blind: unreadable live must not switch ----
  const gBlindT = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" } });
  gBlindT.session._getCurrentThrows = true;
  gBlindT.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bt1", model: SPARK } });
  gBlindT.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bt1", success: false, error: "boom" } });
  const blindTLogged = await waitFor(() => hasLog(gBlindT.session, "not switching blind"));
  const blindTSwitched = await waitFor(() => gBlindT.session._switches.length > 0, { timeout: 300 });
  const blindTStatus = await gBlindT.status();
  check(
    "blindThrow-no-switch-blind-log",
    blindTLogged && blindTSwitched === false && gBlindT.session._switches.length === 0 && blindTStatus.includes("armed") && !blindTStatus.includes("SWAPPED"),
    `${JSON.stringify(gBlindT.session._switches)} ${logsText(gBlindT.session)} ${blindTStatus}`
  );
  gBlindT.session._getCurrentThrows = false;
  gBlindT.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bt2", model: SPARK } });
  gBlindT.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bt2", success: false, error: "boom2" } });
  const blindTRetry = await waitFor(async () => (await gBlindT.status()).includes("SWAPPED"));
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
  const blindNSwitched = await waitFor(() => gBlindN.session._switches.length > 0, { timeout: 300 });
  const blindNStatus = await gBlindN.status();
  check(
    "blindNull-no-switch-blind-log",
    blindNLogged && blindNSwitched === false && gBlindN.session._switches.length === 0 && blindNStatus.includes("armed") && !blindNStatus.includes("SWAPPED"),
    `${JSON.stringify(gBlindN.session._switches)} ${logsText(gBlindN.session)} ${blindNStatus}`
  );
  gBlindN.session._live = { modelId: SPARK, providerId: PID, reasoningEffort: "max" };
  gBlindN.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "bn2", model: SPARK } });
  gBlindN.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "bn2", success: false, error: "boom2" } });
  const blindNRetry = await waitFor(async () => (await gBlindN.status()).includes("SWAPPED"));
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
  const pruneHookSwitched = await waitFor(() => gPruneFresh.session._switches.length > 0, { timeout: 300 });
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
    uwStatus.includes("armed") && !uwStatus.includes("SWAPPED") && gUnattrWrong.session._switches.length === 1,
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
  const uwRetry = await waitFor(async () => (await gUnattrWrong.status()).includes("SWAPPED"));
  check(
    "unattributedWrong-retry-swaps",
    uwRetry && gUnattrWrong.session._switches.length === 2,
    `${JSON.stringify(gUnattrWrong.session._switches)} ${await gUnattrWrong.status()}`
  );
  const gUnattrMatch = await createGuard({ live: { modelId: SPARK, providerId: PID, reasoningEffort: "max" }, mode: "matching-unattributed" });
  gUnattrMatch.session.emit({ type: "session.compaction_start", data: { compactionAttemptId: "um1", model: SPARK } });
  gUnattrMatch.session.emit({ type: "session.compaction_complete", data: { compactionAttemptId: "um1", success: false, error: "boom" } });
  const umSwapped = await waitFor(async () => (await gUnattrMatch.status()).includes("SWAPPED"));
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

  console.log(`\n${pass}/${total} passed`);
  process.exitCode = pass === total ? 0 : 1;
} finally {
  for (const d of sandboxes) {
    try {
      rmSync(d, { recursive: true, force: true });
    } catch {}
  }
}
