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

// ---- state (per session: the host forks one process per session) ----
let swap = null; // { from, effort } once a switch is verified applied; null = no active swap
let lastRestoreError = null; // cleared on success; reported by status until then
let lastCompactionModel = null;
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
  const lines = [
    "compaction-guard:",
    `- fallback model: ${FALLBACK_MODEL}`,
    swap
      ? `- SWAPPED: session moved from ${swap.from} to ${FALLBACK_SHORT}; restore on next successful compaction`
      : "- armed: no active swap",
  ];
  if (lastRestoreError) {
    lines.push(`- last restore failed: ${lastRestoreError} (will retry on next successful compaction)`);
  }
  lines.push(
    lastCompactionModel ? `- last compaction model seen: ${lastCompactionModel}` : "- no compaction observed yet"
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

function onManagedProvider(live, modelId) {
  if (live?.providerId) return live.providerId === PROVIDER_ID;
  // Unattributed legacy selections omit providerId: match the qualified form.
  return typeof modelId === "string" && modelId.startsWith(`${PROVIDER_ID}/`);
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

function isFallbackModel(modelId) {
  // Exact forms only: a qualified same-short name from another provider is
  // not our fallback. A bare short name carries no provider, so it is
  // ambiguous and accepted by necessity.
  return modelId === FALLBACK_MODEL || modelId === FALLBACK_SHORT;
}

// Switch via RPC and verify it actually applied: session.setModel returns
// void and silently discards deferred / confirmation_required outcomes, so a
// bare call cannot tell "switched" from "queued" from "needs confirmation".
// Never throws for switch problems — returns { applied, reason } instead.
async function switchToVerified(target, effort) {
  let res;
  try {
    res = await session.rpc.model.switchTo({
      modelId: target,
      ...(effort ? { reasoningEffort: effort } : {}),
    });
  } catch (err) {
    return { applied: false, reason: `switch rejected: ${err?.message ?? err}` };
  }
  if (res?.deferred === true) {
    return { applied: false, reason: "switch deferred (turn active or change queued); live model unchanged" };
  }
  if (res?.status === "confirmation_required") {
    return { applied: false, reason: "switch needs confirmation (model-switch compaction preflight)" };
  }
  const live = await getLiveModel();
  if (!live?.modelId) {
    return { applied: false, reason: "switch sent but live model unreadable; not recording a swap" };
  }
  if (!liveMatchesTarget(live, target)) {
    const who = live.providerId ? `${live.modelId} (${live.providerId})` : `${live.modelId} (unattributed)`;
    return { applied: false, reason: `live model is ${who}, not ${target}` };
  }
  return { applied: true, reason: "" };
}

async function maybeSwitchToFallback(reason) {
  if (swap) return; // a swap is already active; never stack or loop
  const live = await getLiveModel();
  if (!live?.modelId) {
    // Never switch blind: a switch that applies but fails verification would
    // leave the model changed with no swap recorded, so nothing restores it.
    await safeLog("compaction-guard: compaction failed but the live model is unreadable; not switching blind. Will retry on the next failure.");
    return;
  }
  const current = live.modelId;
  if (!onManagedProvider(live, current)) return; // only manage our OpenCode Go models
  if (isFallbackModel(current)) return; // already on the fallback
  // Capture the way back BEFORE switching: after the swap the live model and
  // effort describe the fallback, not the session's original setup.
  const from = current;
  const effort = live?.reasoningEffort ?? null;
  const res = await switchToVerified(FALLBACK_MODEL, null); // keep current effort on the fallback
  if (!res.applied) {
    // No state recorded, so the next failure retries instead of locking out.
    await safeLog(`compaction-guard: compaction failed on ${short(current)} (${reason}) but the DeepSeek swap did not apply: ${res.reason}`);
    return;
  }
  swap = { from, effort };
  await safeLog(
    `compaction-guard: compaction failed on ${short(current)} (${reason}); ` +
      `switched to ${FALLBACK_SHORT} for the retry. Your model is restored automatically after compaction succeeds.`
  );
}

async function maybeRestore(successModel) {
  if (!swap) return;
  if (successModel === undefined || successModel === null || successModel === "") {
    // Model unknown (omitted everywhere): keep the swap and retry on the next
    // success rather than stranding the session on the fallback silently.
    await safeLog("compaction-guard: compaction succeeded but the model is unknown; keeping the DeepSeek swap until a success on a known model.");
    return;
  }
  if (!isFallbackModel(successModel)) {
    await safeLog(`compaction-guard: expected success on ${FALLBACK_SHORT} but compaction ran on ${successModel} (manual switch?) — standing down.`);
    swap = null;
    lastRestoreError = null;
    return;
  }
  const res = await switchToVerified(swap.from, swap.effort);
  if (!res.applied) {
    // Keep the swap: the next successful compaction retries the restore, and
    // status keeps reporting the active swap instead of a false "armed".
    lastRestoreError = res.reason;
    await safeLog(
      `compaction-guard: compaction succeeded but restoring ${short(swap.from)} did not apply: ${res.reason}. ` +
        `Session is still on ${FALLBACK_SHORT} — restore will retry on the next successful compaction.`
    );
    return;
  }
  const back = swap.from;
  swap = null;
  lastRestoreError = null;
  await safeLog(`compaction-guard: compaction succeeded — restored ${short(back)}.`);
}

async function handleEventInner(event) {
  pruneStartModels();
  if (event?.agentId) return; // subagent compaction: never swap the session for it
  if (event?.type === "session.compaction_start") {
    const d = event.data ?? {};
    if (d.compactionAttemptId && d.model) startModels.set(d.compactionAttemptId, { model: d.model, at: Date.now() });
    if (d.model) lastCompactionModel = d.model;
  } else if (event?.type === "session.compaction_complete") {
    const d = event.data ?? {};
    const started = d.compactionAttemptId && startModels.get(d.compactionAttemptId);
    const attemptModel = started?.model || d.model || lastCompactionModel;
    if (d.compactionAttemptId) startModels.delete(d.compactionAttemptId);
    if (d.success === false) {
      lastCompactionModel = attemptModel;
      await maybeSwitchToFallback(d.error ?? d.failureReason ?? "compaction failed");
    } else if (d.success === true) {
      await maybeRestore(d.model || attemptModel);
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
        if (input?.errorContext !== "model_call") return;
        if (!/compaction/i.test(input?.error ?? "")) return;
        // Only with a compaction attempt actually in flight: a bare "compact"
        // mention in an unrelated error must never downgrade the model.
        if (pruneStartModels() === 0) return;
        await maybeSwitchToFallback("model-call error mentioning compaction");
      });
    },
  },
});

session.on((event) => {
  void enqueue(async () => {
    try {
      await handleEventInner(event);
    } catch (err) {
      await safeLog(`compaction-guard: internal error: ${err?.message ?? err}`, { ephemeral: true });
    }
  });
});

await session.log(`compaction-guard ready (${FALLBACK_SHORT} fallback armed)`, { ephemeral: true });
