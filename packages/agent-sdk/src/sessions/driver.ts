/**
 * Turn driver — orchestrates one turn of a backend CLI against a sandbox.
 *
 * Backend-agnostic: resolves the agent's `backend` field via the registry
 * and delegates argv/env/stdin construction + stream translation to the
 * concrete backend (claude, opencode, ...). The driver owns sandbox
 * acquisition, the stream loop, event bus appends, and usage persistence.
 *
 * Flow:
 *   1. Validate runtime config for the backend (fail fast before sandbox).
 *   2. Lazy-acquire the sandbox if the session has none yet.
 *   3. Mark each pending user.message as processed (processed_at = now).
 *   4. Flip session status to "running", append `session.status_running`
 *      and `span.model_request_start`.
 *   5. Call backend.buildTurn → argv + env + stdin. Compose the wrapper
 *      stdin body as `envLines \n\n stdin`.
 *   6. Spawn exec on the sandbox.
 *   7. Stream NDJSON through the translator, batch-append events per chunk.
 *   8. On successful exit: append `span.model_request_end`, update columnar
 *      usage, persist the latest backend session id, append
 *      `session.status_idle`.
 *   9. On abort: append `session.status_idle{stop_reason:"interrupted"}`.
 *  10. On error: append `session.error` + flip to idle/error.
 *  11. Drain any `pendingUserInputs` accumulated during the turn — they
 *      are enqueued as the next turn.
 */
import { appendEventsBatch, appendEvent } from "./bus";
import { newTrace, childSpan, type TraceContext } from "./trace";
import type { AppendInput } from "../db/events";
import { getRuntime, drainPendingUserInputs, clearTurnStarting, markTurnStarting, getTurnStartingEpoch, type TurnInput } from "../state";
import { getSession, setBackendSessionId, updateSessionStatus, updateSessionMutable, bumpSessionStats, setIdleSince, getSessionRow, getOutcomeCriteria, setOutcomeCriteria, setSessionSandbox } from "../db/sessions";
import { getAgent } from "../db/agents";
import { getEnvironment } from "../db/environments";
import { getConfig } from "../config";
import { markUserEventProcessed, listEvents } from "../db/events";
import { acquireForFirstTurn, installSkills, provisionResources, wrapProviderWithSecrets } from "../containers/lifecycle";
import * as pool from "../containers/pool";
import { ContainerGone } from "../providers/types";
import { isAnthropicOAuthToken } from "../auth/passthrough";
import { resolveBackend } from "../backends/registry";
import { resolveProvider, resolveProviderName } from "../providers/registry";
import { BLOCKED_ENV_KEYS, resolveVaultSecrets } from "../providers/resolve-secrets";
import { loadSessionSecrets } from "./secrets";
import { parseNDJSONLines } from "../backends/shared/ndjson";
import type { TranslatedEvent } from "../backends/shared/translator-types";
import { classifyError, buildErrorPayload } from "./errors";
import { shouldRetry, incrementRetry, resetRetry, retryDelay } from "./retry";
import type { Agent } from "../types";
import type { ContainerProvider } from "../providers/types";
import { resolveToolset } from "./tools";
import { isProxied } from "../db/proxy";
import { ApiError } from "../errors";
import { nowMs } from "../util/clock";
import { injectMcpAuthHeaders } from "./mcp-auth";
import { applyTurnDecorators } from "./turn-pipeline";
import { ContainerExecutor } from "./executor";
import {
  PERMISSION_BRIDGE_PENDING_PATH,
  PERMISSION_BRIDGE_REQUEST_PATH,
  PERMISSION_BRIDGE_RESPONSE_PATH,
} from "../backends/claude/permission-hook";
import {
  TOOL_BRIDGE_PENDING_PATH,
  TOOL_BRIDGE_REQUEST_PATH,
  TOOL_BRIDGE_RESPONSE_PATH,
} from "../backends/claude/tool-bridge";

/**
 * Format stop_reason as an object for API responses.
 * DB columns continue to store the plain string; only event payloads use the object shape.
 */
function formatStopReason(reason: string, eventIds?: string[]): Record<string, unknown> {
  if (reason === "custom_tool_call") {
    return { type: "requires_action", event_ids: eventIds ?? [] };
  }
  return { type: reason };
}

/**
 * Run `task` to settlement while invoking `onBeat` every `intervalMs`.
 * Used to emit `span.outcome_evaluation_ongoing` heartbeats during long
 * grader calls (the hosted API's cadence). The beat stops the moment the
 * task settles — resolution and rejection both pass through untouched.
 */
export async function withHeartbeat<T>(
  task: Promise<T>,
  onBeat: () => void,
  intervalMs: number,
): Promise<T> {
  const timer = setInterval(onBeat, intervalMs);
  try {
    return await task;
  } finally {
    clearInterval(timer);
  }
}

/**
 * Public entry point. Wraps {@link runTurnInner} so that *no* unexpected
 * throw can strand a session in `running` forever: a large amount of work
 * (usage persistence, file sync, provider re-resolution, dynamic imports)
 * runs after the stream loop's own try/finally, and a throw there would
 * otherwise leave status="running", inFlightRuns deleted (so interrupt is a
 * no-op) and the sweeper skipping it. The catch here is the backstop that
 * always returns the session to idle. The `finally` clears the
 * scheduled-turn marker and drains any inputs that arrived mid-turn — the
 * inner happy/abort paths drain too, so this only matters for error exits.
 */
export async function runTurn(
  sessionId: string,
  inputs: TurnInput[],
  _depth = 0,
  parentTrace?: TraceContext,
): Promise<void> {
  // Snapshot the scheduled-turn marker's epoch synchronously at entry — the
  // scheduler that launched this turn marked the session just before calling
  // us, and that marker is the only one our finally may clear. The inner
  // paths drain queued input (marking the session again for the NEXT turn)
  // before the finally runs; an unconditional clear would delete the
  // successor's marker while it is still pre-registration, re-opening the
  // concurrent-turn race this marker exists to close.
  const markerEpoch = getTurnStartingEpoch(sessionId);
  try {
    await runTurnInner(sessionId, inputs, _depth, parentTrace);
  } catch (err) {
    console.error(`[driver] runTurn crashed for ${sessionId}:`, err);
    try {
      getRuntime().inFlightRuns.delete(sessionId);
      const msg = err instanceof Error ? err.message : String(err);
      appendEvent(sessionId, {
        type: "session.error",
        payload: { error: { type: "server_error", message: msg } },
        origin: "server",
        processedAt: nowMs(),
      });
      appendEvent(sessionId, {
        type: "session.status_idle",
        payload: { stop_reason: { type: "error" } },
        origin: "server",
        processedAt: nowMs(),
      });
      updateSessionStatus(sessionId, "idle", "error");
      setIdleSince(sessionId, nowMs());
    } catch (e2) {
      console.error(`[driver] failed to mark ${sessionId} idle after crash:`, e2);
    }
  } finally {
    clearTurnStarting(sessionId, markerEpoch);
    scheduleDrain(sessionId);
  }
}

async function runTurnInner(
  sessionId: string,
  inputs: TurnInput[],
  _depth = 0,
  parentTrace?: TraceContext,
): Promise<void> {
  // Resolve trace context up front so even the early-return error paths below
  // carry a trace id. If this is a top-level turn (no parent), mint a fresh
  // trace; otherwise nest under the parent's current span.
  const trace: TraceContext = parentTrace ? childSpan(parentTrace) : newTrace();

  /**
   * Append a single event with this turn's trace + span ids baked in.
   * Used for every driver-emitted event during the turn so the trace tree
   * can be reconstructed from a single indexed scan on `events.trace_id`.
   */
  const emit = (type: string, payload: Record<string, unknown>, opts: { at?: number; parentOverride?: string | null } = {}): void => {
    const input: AppendInput = {
      type,
      payload,
      origin: "server",
      processedAt: opts.at ?? nowMs(),
      traceId: trace.trace_id,
      spanId: trace.span_id,
      parentSpanId: opts.parentOverride !== undefined ? opts.parentOverride : trace.parent_span_id,
    };
    appendEvent(sessionId, input);
  };

  if (_depth > 25) {
    emit("session.error", { error: { type: "server_error", message: "max recursion depth exceeded" } });
    updateSessionStatus(sessionId, "idle", "error");
    return;
  }
  const session = getSession(sessionId);
  if (!session) return; // session was deleted between enqueue and run
  if (inputs.length === 0) return;

  const agent = getAgent(session.agent.id, session.agent.version);
  if (!agent) {
    emit("session.error", { error: { type: "server_error", message: "agent not found" } });
    emit("session.status_idle", { stop_reason: formatStopReason("error") });
    updateSessionStatus(sessionId, "idle", "error");
    return;
  }

  const backend = resolveBackend(agent.engine);

  // Load all vault entries + credentials once — reused for runtime validation
  // bypass, MCP auth header injection, and env var injection. Expiring
  // mcp_oauth credentials are refreshed first so the turn never injects a
  // stale token (best-effort — failures surface as MCP auth errors).
  const vaultEntries: Array<{ key: string; value: string }> = [];
  if (session.vault_ids && session.vault_ids.length > 0) {
    const { refreshExpiringCredentials } = await import("./credential-refresh");
    await refreshExpiringCredentials(session.vault_ids);
    const secrets = loadSessionSecrets(session.vault_ids, session.user_profile_id);
    vaultEntries.push(...secrets.map(s => ({ key: s.key, value: s.value })));
  }
  const hasVaultKeys = vaultEntries.length > 0;

  // Belt-and-braces runtime validation. Config may have changed since the
  // agent was created (env vars cleared, settings table mutated). Fail fast
  // BEFORE sandbox acquire / install so a 3-minute install isn't wasted on a
  // misconfigured backend.
  // Skip if session has vault entries — they provide keys at container level.
  if (!hasVaultKeys) {
    const runtimeErr = backend.validateRuntime?.();
    if (runtimeErr) {
      emit("session.error", { error: { type: "invalid_request_error", message: runtimeErr } });
      emit("session.status_idle", { stop_reason: formatStopReason("error") });
      updateSessionStatus(sessionId, "idle", "error");
      return;
    }
  }

  // Budget check: refuse turn if session OR owning key is over budget.
  // Session budget = max_budget_usd on the row (pre-0.4 field, unchanged).
  // Key budget = api_keys.budget_usd vs api_keys.spent_usd (v0.4 PR3).
  // Both raise session.error{type:"budget_exceeded"} with a scope tag.
  const budgetRow = getSessionRow(sessionId);
  if (budgetRow?.max_budget_usd != null && budgetRow.usage_cost_usd >= budgetRow.max_budget_usd) {
    emit("session.error", {
      error: {
        type: "budget_exceeded",
        scope: "session",
        message: `usage $${budgetRow.usage_cost_usd.toFixed(4)} >= session budget $${budgetRow.max_budget_usd.toFixed(4)}`,
      },
    });
    emit("session.status_idle", { stop_reason: formatStopReason("error") });
    updateSessionStatus(sessionId, "idle", "error");
    return;
  }
  if (budgetRow?.api_key_id) {
    const { getApiKeyById } = await import("../db/api_keys");
    const key = getApiKeyById(budgetRow.api_key_id);
    if (key && key.budget_usd != null && (key.spent_usd ?? 0) >= key.budget_usd) {
      emit("session.error", {
        error: {
          type: "budget_exceeded",
          scope: "key",
          message: `api key "${key.name}" spent $${(key.spent_usd ?? 0).toFixed(4)} >= budget $${key.budget_usd.toFixed(4)}`,
        },
      });
      emit("session.status_idle", { stop_reason: formatStopReason("error") });
      updateSessionStatus(sessionId, "idle", "error");
      return;
    }
  }

  // Token quota: refuse turn if session has consumed >= max_tokens
  if (budgetRow != null) {
    const totalTokens = (budgetRow.usage_input_tokens ?? 0) + (budgetRow.usage_output_tokens ?? 0);
    if (budgetRow.max_tokens != null && totalTokens >= budgetRow.max_tokens) {
      emit("session.error", {
        error: {
          type: "quota_exceeded",
          scope: "session",
          message: `tokens used ${totalTokens} >= session token limit ${budgetRow.max_tokens}`,
        },
      });
      emit("session.status_idle", { stop_reason: formatStopReason("error") });
      updateSessionStatus(sessionId, "idle", "error");
      return;
    }
  }

  // Wall-duration quota: refuse turn if session age >= max_wall_duration_ms
  if (budgetRow != null && budgetRow.max_wall_duration_ms != null) {
    const ageMs = nowMs() - budgetRow.created_at;
    if (ageMs >= budgetRow.max_wall_duration_ms) {
      emit("session.error", {
        error: {
          type: "quota_exceeded",
          scope: "session",
          message: `session age ${ageMs}ms >= wall limit ${budgetRow.max_wall_duration_ms}ms`,
        },
      });
      emit("session.status_idle", { stop_reason: formatStopReason("error") });
      updateSessionStatus(sessionId, "idle", "error");
      return;
    }
  }

  // Mark each pending input as processed-now
  for (const p of inputs) markUserEventProcessed(p.eventId, nowMs());

  // Auto-title from first user message if session has no title yet
  const row = getSessionRow(sessionId);
  if (row && row.title == null) {
    const firstText = inputs.find((i): i is Extract<TurnInput, { kind: "text" }> => i.kind === "text");
    if (firstText?.text) {
      // Strip control chars, "Image" prefix from pasted content, and collapse whitespace
      const sanitized = firstText.text
        .replace(/[\x00-\x1F\x7F\u200B-\u200F\u2028-\u202F\uFEFF]/g, "")
        .replace(/^Image(?=[A-Z])/g, "")
        .replace(/\s+/g, " ")
        .trim();
      if (sanitized) {
        updateSessionMutable(sessionId, { title: sanitized.slice(0, 60) });
      }
    }
  }

  // Register the abort controller BEFORE acquiring the sandbox. Acquire +
  // engine-install can take tens of seconds; without an early registration an
  // interrupt arriving during that window (or during a retry backoff) would be
  // a silent no-op, because `interruptSession` looks the controller up in
  // `inFlightRuns`. We check `controller.signal.aborted` after each long phase
  // and divert to the interrupt path. `deregister` is guarded so it only
  // removes OUR entry — a retry handoff installs a fresh controller, which this
  // attempt's cleanup must never clobber.
  const runtime = getRuntime();
  const controller = new AbortController();
  runtime.inFlightRuns.set(sessionId, { sessionId, controller, startedAt: nowMs() });
  const deregister = (): void => {
    if (runtime.inFlightRuns.get(sessionId)?.controller === controller) {
      runtime.inFlightRuns.delete(sessionId);
    }
  };
  let aborted = false;

  // Acknowledge an interrupt that lands before the engine exec starts. No span
  // was opened and no remote process exists yet, so we just emit the idle
  // boundary and drain any queued input.
  const finishInterruptedDuringSetup = (): void => {
    emit("session.status_idle", { stop_reason: formatStopReason("interrupted") });
    updateSessionStatus(sessionId, "idle", "interrupted");
    setIdleSince(sessionId, nowMs());
    deregister();
    scheduleDrain(sessionId);
  };

  // Acquire sandbox if needed. Retry once on transient 502 errors — the
  // lifecycle cleans up partial containers on failure, so a retry is safe.
  console.log(`[driver] ${sessionId} acquiring container...`);
  let sandboxName: string;
  try {
    try {
      sandboxName = await acquireForFirstTurn(sessionId);
    } catch (firstErr) {
      const firstMsg = firstErr instanceof Error ? firstErr.message : String(firstErr);
      if (firstMsg.includes("httpExec: 502") || firstMsg.includes("httpExec: 503")) {
        console.warn(`[driver] ${sessionId} transient container setup error, retrying: ${firstMsg}`);
        await new Promise((r) => setTimeout(r, 2000));
        sandboxName = await acquireForFirstTurn(sessionId);
      } else {
        throw firstErr;
      }
    }
    console.log(`[driver] ${sessionId} container ready: ${sandboxName}`);

    // Resolve vault secrets once for any post-acquire provider work below.
    // Pool entry was populated by acquireForFirstTurn; fall back to vault_ids
    // for restart cases where the pool is empty until lazy re-population.
    // Without these, subsequent provider.exec calls fail "SPRITE_TOKEN required"
    // when the token only lives in the vault, not in process.env / settings.
    const postAcquireSecrets = pool.getBySession(sessionId)?.vaultSecrets
      ?? (session.vault_ids?.length ? resolveVaultSecrets(session.vault_ids) : undefined);

    // Re-inject skills if agent has been updated (new or changed skills)
    const latestAgent = getAgent(session.agent.id);
    if (latestAgent && latestAgent.skills && latestAgent.skills.length > 0) {
      const currentSkills = new Map((agent.skills ?? []).map(s => [s.name, s.content.length]));
      const newSkills = latestAgent.skills.filter(s =>
        !currentSkills.has(s.name) || currentSkills.get(s.name) !== s.content.length
      );
      if (newSkills.length > 0) {
        console.log(`[driver] ${sessionId} injecting ${newSkills.length} new skill(s)...`);
        const envRow = getEnvironment(session.environment_id);
        const baseProvider = await resolveProvider({ envConfigProvider: envRow?.config?.provider });
        const sp = wrapProviderWithSecrets(baseProvider, postAcquireSecrets);
        await installSkills(sandboxName, sp, newSkills, agent.engine);
        console.log(`[driver] ${sessionId} skills injected`);
      }
    }

    // Re-provision resources (files/repos added after container creation)
    const freshSession = getSession(sessionId);
    if (freshSession?.resources && freshSession.resources.length > 0) {
      const envRow = getEnvironment(session.environment_id);
      const baseProvider = await resolveProvider({ envConfigProvider: envRow?.config?.provider });
      const sp = wrapProviderWithSecrets(baseProvider, postAcquireSecrets);
      await provisionResources(sandboxName, freshSession.resources, sp);
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    emit("session.error", { error: { type: "server_error", message: `container creation failed: ${msg}` } });
    emit("session.status_idle", { stop_reason: formatStopReason("error") });
    updateSessionStatus(sessionId, "idle", "error");
    deregister();
    return;
  }

  // Interrupt may have landed during acquire/install — the engine hasn't
  // started, so acknowledge and stop before flipping to running.
  if (controller.signal.aborted) {
    finishInterruptedDuringSetup();
    return;
  }

  // Flip running + emit status_running + span start
  updateSessionStatus(sessionId, "running");
  const turnStartMs = nowMs();
  emit("session.status_running", {}, { at: turnStartMs });
  // The span_start event is the formal open of this turn's root span. After
  // this point every error path MUST emit a matching span_end (status=error
  // or status=interrupted) or the trace tree is left dangling.
  emit("span.model_request_start", { model: agent.model.id }, { at: turnStartMs });

  // Build argv + env + stdin via the backend. buildTurn may throw an
  // ApiError (e.g. opencode rejects tool_result re-entry) — catch, surface
  // as session.error + status_idle{error}.
  const promptText = inputs
    .filter((i): i is Extract<TurnInput, { kind: "text" }> => i.kind === "text")
    .map((i) => i.text)
    .join("\n\n");
  const toolResults = inputs
    .filter((i): i is Extract<TurnInput, { kind: "tool_result" }> => i.kind === "tool_result")
    .map((i) => ({
      custom_tool_use_id: i.custom_tool_use_id,
      content: i.content,
    }));

  // Inject vault credentials as MCP server auth headers.
  // Convention: vault key "MCP_AUTH_{SERVER}" → Authorization: Bearer header
  //             vault key "MCP_HEADER_{SERVER}_{HEADER}" → custom header
  const agentForTurn = injectMcpAuthHeaders(agent, vaultEntries);

  // Resolve mounted memory stores for system prompt injection
  let mountedMemoryStores: Array<{
    name: string;
    access: "read_only" | "read_write";
    description?: string | null;
    instructions?: string;
  }> | undefined;
  try {
    const { listResources: listSessionResources } = await import("../db/session-resources");
    const { getMemoryStore } = await import("../db/memory");
    const sessionResources = listSessionResources(sessionId);
    const memStoreResources = sessionResources.filter(r => r.type === "memory_store" && r.memory_store_id);
    if (memStoreResources.length > 0) {
      mountedMemoryStores = [];
      for (const r of memStoreResources) {
        const store = getMemoryStore(r.memory_store_id!);
        if (store) {
          mountedMemoryStores.push({
            name: store.name,
            access: (r.access as "read_only" | "read_write") ?? "read_write",
            description: store.description,
            instructions: r.instructions,
          });
        }
      }
    }
  } catch { /* best-effort */ }

  let turnBuild;
  try {
    turnBuild = backend.buildTurn({
      agent: agentForTurn,
      backendSessionId: getSessionRow(sessionId)?.claude_session_id ?? null,
      promptText,
      toolResults,
      memoryStores: mountedMemoryStores,
    });
  } catch (err) {
    const msg =
      err instanceof ApiError
        ? err.message
        : err instanceof Error
          ? err.message
          : String(err);
    const type = err instanceof ApiError ? err.type : "server_error";
    // Close the open turn span before returning. Without this, the
    // span.model_request_start emitted above would leave a dangling open
    // span in the trace.
    emit("span.model_request_end", { model: agent.model.id, model_usage: null, status: "error" });
    emit("session.error", { error: { type, message: msg } });
    emit("session.status_idle", { stop_reason: formatStopReason("error") });
    updateSessionStatus(sessionId, "idle", "error");
    deregister();
    return;
  }

  // Backend-specific provider quirks (e.g. codex+firecracker → --yolo).
  // Lives on each backend's definition so the driver doesn't grow an
  // `if (engine === ...)` per quirk.
  const envRowForTurn = getEnvironment(session.environment_id);
  const providerNameForTurn = resolveProviderName({ envConfigProvider: envRowForTurn?.config?.provider });
  if (backend.applyProviderQuirks) {
    backend.applyProviderQuirks(turnBuild, providerNameForTurn);
  }

  console.log(`[driver] ${sessionId} executing turn (engine: ${agent.engine}, model: ${agent.model.id})`);

  // Decoration pipeline: built-in decorators (resources dir, MCP timeout,
  // vault env, key remaps, local-model wiring) then user-registered turn
  // middleware. A middleware throw aborts the turn before exec.
  const freshSession = getSession(sessionId);
  try {
    await applyTurnDecorators({
      sessionId,
      agent,
      providerName: providerNameForTurn,
      turnBuild,
      vaultEntries,
      hasResources: !!(freshSession?.resources && freshSession.resources.length > 0),
      mcpTimeoutMs: backend.mcpTimeoutMs,
    });
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    emit("span.model_request_end", { model: agent.model.id, model_usage: null, status: "error" });
    emit("session.error", { error: { type: "invalid_request_error", message: `turn middleware rejected the turn: ${msg}` } });
    emit("session.status_idle", { stop_reason: formatStopReason("error") });
    updateSessionStatus(sessionId, "idle", "error");
    deregister();
    return;
  }

  // argv is composed after decoration so middleware may rewrite turnBuild.argv.
  const argv = [backend.wrapperPath, ...turnBuild.argv];

  // Compose the wrapper stdin: env KEY=value lines, blank line, prompt body.
  // Both backends' wrappers read env until blank line; from there claude
  // pipes stdin into `claude`, while opencode captures stdin into $PROMPT
  // and re-passes it as a trailing argv entry to `opencode`.
  //
  // The wrapper reads `KEY=base64(value)` lines until a blank line. Values are
  // base64-encoded so that secrets containing newlines (PEM/SSH keys) survive
  // intact — a raw newline inside a value would otherwise terminate the env
  // block early and spill every remaining var (other secrets included) into
  // the prompt. The key name must still be a valid shell identifier since the
  // wrapper `export`s it directly. The wrapper decodes with a printf-x
  // sentinel so trailing newlines survive too (command substitution would
  // otherwise strip them — see wrapper-env-framing.test.ts). (Wrapper and
  // driver ship together, so the encode/decode contract can't drift across
  // a release.)
  const badKey = Object.keys(turnBuild.env).find(
    (k) => !/^[A-Za-z_][A-Za-z0-9_]*$/.test(k),
  );
  if (badKey) {
    emit("span.model_request_end", { model: agent.model.id, model_usage: null, status: "error" });
    emit("session.error", {
      error: {
        type: "invalid_request_error",
        message: `environment variable "${badKey}" has an unsupported name (must be a valid shell identifier)`,
      },
    });
    emit("session.status_idle", { stop_reason: formatStopReason("error") });
    updateSessionStatus(sessionId, "idle", "error");
    deregister();
    return;
  }

  const envLines = Object.entries(turnBuild.env)
    .map(([k, v]) => `${k}=${Buffer.from(String(v)).toString("base64")}`)
    .join("\n");
  const stdin = `${envLines}\n\n${turnBuild.stdin}`;

  // Resolve the container provider and vault secrets for this session
  const env = getEnvironment(session.environment_id);
  const provider = await resolveProvider({ envConfigProvider: env?.config?.provider });
  const poolEntry = pool.getBySession(sessionId);
  // Pool entry may be missing after restart — fall back to resolving from vault_ids
  const secrets = poolEntry?.vaultSecrets
    ?? (session.vault_ids?.length ? resolveVaultSecrets(session.vault_ids) : undefined);

  const tools = resolveToolset(agent.tools);
  // If threads are enabled, add spawn_agent to custom tool names so the
  // translator classifies it as a custom tool and emits custom_tool_use events.
  if (agent.threads_enabled) {
    tools.customToolNames.add("spawn_agent");
  }
  const translator = backend.createTranslator({
    customToolNames: tools.customToolNames,
    isFirstTurn: getSessionRow(sessionId)?.claude_session_id == null,
    // Observability: allow the translator to mint per-tool child spans
    // nested under the turn's root span. Translators that don't implement
    // this simply ignore the option.
    turnSpanId: trace.span_id,
  });

  // Tool bridge: if this is a custom tool result re-entry on claude backend,
  // write response.json and remove the pending sentinel before --resume.
  if (backend.supportsCustomTools && toolResults.length > 0) {
    const { TOOL_BRIDGE_RESPONSE_PATH, TOOL_BRIDGE_PENDING_PATH } = await import("../backends/claude/tool-bridge");
    const sandboxName = getSessionRow(sessionId)?.sandbox_name;
    if (sandboxName) {
      for (const r of toolResults) {
        const responseJson = JSON.stringify({ content: r.content });
        await provider.exec(
          sandboxName,
          ["sh", "-c", `cat > ${TOOL_BRIDGE_RESPONSE_PATH}`],
          { stdin: responseJson, secrets },
        ).catch((err: unknown) => {
          console.warn(`[driver] failed to write tool bridge response:`, err);
        });
        await provider.exec(
          sandboxName,
          ["rm", "-f", TOOL_BRIDGE_PENDING_PATH],
          { secrets },
        ).catch(() => {});
      }
    }
  }

  // controller + inFlightRuns were registered before acquire (see above), so an
  // interrupt during setup is already honoured. Refresh startedAt to the actual
  // exec start for accurate elapsed-time reporting.
  const inFlight = runtime.inFlightRuns.get(sessionId);
  if (inFlight) inFlight.startedAt = turnStartMs;

  // Execution seam: today always the container executor; the interface is
  // the plug point for future tiers (see sessions/executor.ts).
  const executor = new ContainerExecutor(provider);
  let exec;
  try {
    exec = await executor.start(sandboxName, {
      argv,
      stdin,
      signal: controller.signal,
      secrets,
    });
  } catch (err) {
    // ContainerGone: sprites.dev (or another provider) reaped the sandbox
    // upstream while our pool entry was still cached — common when a session
    // sat idle longer than sprites's own container TTL. Drop the stale
    // entry, re-acquire a fresh container, and retry the exec once. If the
    // retry also fails (or fails with a different error), fall through to
    // the standard error path.
    if (err instanceof ContainerGone) {
      console.warn(`[driver] ${sessionId} sandbox ${sandboxName} reaped upstream; re-acquiring and retrying once`);
      try {
        pool.unregister(sessionId);
        // Best-effort upstream delete in case the entry isn't actually gone
        // — sprites.dev's reap response is sometimes racy, and we'd rather
        // have two delete calls than a leaked sandbox name.
        await provider.delete(sandboxName, secrets).catch((err) => {
          console.warn(`[driver] best-effort delete of reaped sandbox ${sandboxName} failed:`, err);
        });
        // Clear the stale binding BEFORE re-acquiring. acquireForFirstTurn
        // short-circuits and returns the existing sandbox_name if the row
        // still has one — without this the "re-acquire" would hand back the
        // very sandbox we just deleted, and the retry would 404 again.
        setSessionSandbox(sessionId, null);
        sandboxName = await acquireForFirstTurn(sessionId);
        // The wrapper script + skills + resources are tied to the sandbox;
        // re-install them on the new sandbox before retrying the turn.
        await backend.prepareOnSandbox(sandboxName, wrapProviderWithSecrets(provider, secrets));
        if (agent.skills && agent.skills.length > 0) {
          await installSkills(sandboxName, wrapProviderWithSecrets(provider, secrets), agent.skills, agent.engine);
        }
        exec = await executor.start(sandboxName, {
          argv,
          stdin,
          signal: controller.signal,
          secrets,
        });
      } catch (retryErr) {
        deregister();
        const msg = retryErr instanceof Error ? retryErr.message : String(retryErr);
        emit("span.model_request_end", { model: agent.model.id, model_usage: null, status: "error" });
        emit("session.error", { error: { type: "server_error", message: `exec failed after re-acquire: ${msg}` } });
        emit("session.status_idle", { stop_reason: formatStopReason("error") });
        updateSessionStatus(sessionId, "idle", "error");
        return;
      }
    } else {
      deregister();
      const msg = err instanceof Error ? err.message : String(err);
      // Close the open turn span before returning — see buildTurn catch above.
      emit("span.model_request_end", { model: agent.model.id, model_usage: null, status: "error" });
      emit("session.error", { error: { type: "server_error", message: `exec failed: ${msg}` } });
      emit("session.status_idle", { stop_reason: formatStopReason("error") });
      updateSessionStatus(sessionId, "idle", "error");
      return;
    }
  }

  // Stream and translate
  // Strip sprites.dev HTTP exec framing bytes (0x00-0x1F) from the raw stream.
  // These are control chars used for stdout/stderr multiplexing in the HTTP
  // response body. JSON-escaped control chars (like `\u0001` in tool_result
  // payloads) are printable ASCII and are NOT affected by this strip.
  // Docker doesn't add these framing bytes, so stripping is conditional.
  const CONTROL_CHARS = /[\x00-\x08\x0B\x0C\x0E-\x1F]/g;
  let buffer = "";
  // `aborted` was declared at the top of the turn (before acquire).
  let toolCallsInTurn = 0;
  // Retry is deferred until after the finally so the abort controller stays
  // registered through the backoff (interrupt-during-backoff is then honoured).
  let retryRequested = false;
  let retryDelayMs = 0;

  // Permission confirmation: if the agent has confirmation_mode, start a
  // background poller that checks for /tmp/permission-bridge/pending every
  // 2 seconds during the stream loop. When found, it emits
  // agent.tool_confirmation_request and waits for the client to respond.
  let permissionPollTimer: ReturnType<typeof setInterval> | null = null;
  if (agent.confirmation_mode) {
    permissionPollTimer = setInterval(() => {
      void checkPermissionSentinel(sessionId, sandboxName, provider, secrets).catch(
        (err: unknown) => {
          console.warn(`[driver] permission sentinel check failed:`, err);
        },
      );
    }, 2000);
  }

  // Custom tool bridge: poll for /tmp/tool-bridge/pending during the stream
  // loop. When found, read request.json, emit agent.custom_tool_use, and wait
  // for the client to respond with user.custom_tool_result (which calls
  // writeToolBridgeResponse to unblock the bridge inside the container).
  let toolBridgePollTimer: ReturnType<typeof setInterval> | null = null;
  if (backend.supportsCustomTools && tools.customToolNames.size > 0) {
    toolBridgePollTimer = setInterval(() => {
      void checkToolBridgeSentinel(sessionId, sandboxName, provider, secrets, trace).catch(
        (err: unknown) => {
          console.warn(`[driver] tool bridge sentinel check failed:`, err);
        },
      );
    }, provider.readFile ? 2000 : 1000);
  }

  try {
    const reader = exec.stdout.getReader();
    const decoder = new TextDecoder();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      const raw = decoder.decode(value, { stream: true });
      buffer += executor.stripControlChars ? raw.replace(CONTROL_CHARS, "") : raw;

      const batch: TranslatedEvent[] = [];
      buffer = parseNDJSONLines(buffer, (raw) => {
        if (process.env.DEBUG_NDJSON) console.log("[ndjson]", JSON.stringify(raw));
        const translated = translator.translate(raw);
        for (const t of translated) batch.push(t);
      });
      if (batch.length > 0) {
        const batchInputs: AppendInput[] = batch.map((t) => {
          if (t.type.endsWith("tool_use") || t.type.endsWith("mcp_tool_use") || t.type.endsWith("custom_tool_use")) {
            toolCallsInTurn++;
          }
          // Translator-emitted per-tool spans override the turn's default
          // span context: `span.tool_call_start` gets its own fresh span
          // id whose parent is the turn span, `agent.tool_use` rides
          // under that same tool span id, etc.
          const spanId = t.spanId ?? trace.span_id;
          const parentSpanId = t.parentSpanId ?? trace.parent_span_id;
          return {
            type: t.type,
            payload: t.payload,
            origin: "server" as const,
            processedAt: nowMs(),
            traceId: trace.trace_id,
            spanId,
            parentSpanId,
          };
        });
        appendEventsBatch(sessionId, batchInputs);
      }
    }
    // Flush any trailing NDJSON line left in the buffer (CLI may not
    // terminate its last line with \n, leaving it as a remainder that
    // parseNDJSONLines never processes).
    if (buffer.trim()) {
      try {
        const trailing = JSON.parse(buffer.trim()) as Record<string, unknown>;
        if (process.env.DEBUG_NDJSON) console.log("[ndjson] flush-trailing", JSON.stringify(trailing));
        const translated = translator.translate(trailing);
        if (translated.length > 0) {
          const batchInputs: AppendInput[] = translated.map((t) => ({
            type: t.type,
            payload: t.payload,
            origin: "server" as const,
            processedAt: nowMs(),
            traceId: trace.trace_id,
            spanId: t.spanId ?? trace.span_id,
            parentSpanId: t.parentSpanId ?? trace.parent_span_id,
          }));
          appendEventsBatch(sessionId, batchInputs);
        }
      } catch { /* not valid JSON — ignore */ }
      buffer = "";
    }

    // CLI providers (docker/podman/apple) close stdout cleanly when their
    // child is killed on interrupt, so the read loop above exits via `done`
    // rather than throwing — detect that here so we report `interrupted`
    // instead of a spurious end_turn/backend error. (Sprites' HTTP exec
    // throws on abort and is handled in the catch below.)
    if (controller.signal.aborted) aborted = true;

    const exitResult = await exec.exit;
    if (process.env.DEBUG_NDJSON && exitResult) {
      console.log(`[driver] ${sessionId} exit code: ${(exitResult as { code?: number }).code}`);
    }
    // If the turn produced no meaningful output, surface an error. We can't
    // rely on the exit code alone: sprites' HTTP exec has no real exit status
    // and always reports 0, so a CLI that died instantly (bad install, OOM)
    // would otherwise look like a silent, empty end_turn. `translatorSawOutput`
    // (a tool call or a stop reason) is the real signal that the CLI ran.
    // A normal turn always sets a stop reason, so this won't false-positive.
    const exitCode = (exitResult as { code?: number })?.code;
    const translatorSawOutput = toolCallsInTurn > 0 || translator.getTurnResult()?.stopReason != null;
    if (!aborted && !translatorSawOutput) {
      const code = exitCode ?? "unknown";
      emit("session.error", {
        error: {
          type: "backend_error",
          message: `Backend CLI produced no output (exit code ${code}). Check that the engine is installed and the API key is valid.`,
        },
      });
    }
  } catch (err) {
    if (controller.signal.aborted) {
      aborted = true;
    } else {
      const msg = err instanceof Error ? err.message : String(err);
      const classified = classifyError(msg);
      const retry = shouldRetry(sessionId, classified);

      if (retry) {
        // Auto-retry: emit rescheduled now, then defer the wait + re-run until
        // after the finally (so the abort controller stays registered through
        // the backoff). Stop the sentinel pollers before the wait so they don't
        // keep polling the dead sandbox; the finally clears them too but only
        // after the deferred section returns.
        incrementRetry(sessionId);
        emit("session.error", { error: { type: "server_error", message: msg, classified } });
        emit("session.status_rescheduled", { retry_attempt: retry.attempt, retry_delay_ms: retry.delayMs });
        if (permissionPollTimer) clearInterval(permissionPollTimer);
        if (toolBridgePollTimer) clearInterval(toolBridgePollTimer);
        retryRequested = true;
        retryDelayMs = retry.delayMs;
      } else {
        // Not retryable or exhausted — close the open turn span before returning.
        // This path is reached when the NDJSON stream itself fails (translator
        // throw, read error, or exhausted retries).
        emit("span.model_request_end", { model: agent.model.id, model_usage: null, status: "error" });
        const retryStatus = classified.retryable ? "exhausted" : "terminal";
        emit("session.error", { error: buildErrorPayload(classified, retryStatus) });
        emit("session.status_idle", { stop_reason: formatStopReason("error") });
        updateSessionStatus(sessionId, "idle", "error");
        deregister();
        return;
      }
    }
  } finally {
    if (permissionPollTimer) clearInterval(permissionPollTimer);
    if (toolBridgePollTimer) clearInterval(toolBridgePollTimer);
    getPendingToolBridgeCalls().delete(sessionId);
    customToolCallCounts.delete(sessionId);
    // Keep the controller registered through a retry backoff so an interrupt
    // during the wait is honoured; the retry handoff below deregisters instead.
    if (!retryRequested) deregister();
  }

  // Deferred retry backoff. Runs after the finally so the controller stays
  // registered during the wait; an interrupt mid-backoff diverts to the
  // interrupt path rather than launching the retry.
  if (retryRequested) {
    await retryDelay(retryDelayMs);
    if (controller.signal.aborted) {
      aborted = true;
    } else {
      deregister();
      return runTurn(sessionId, inputs, _depth + 1, parentTrace);
    }
  }

  if (aborted) {
    // Close the open turn span on the interrupt path so the trace tree
    // doesn't hang forever waiting for an end boundary.
    const partial = translator.getTurnResult();
    emit("span.model_request_end", {
      model: agent.model.id,
      model_usage: partial?.usage ?? null,
      status: "interrupted",
    });
    emit("session.status_idle", { stop_reason: formatStopReason("interrupted") });
    updateSessionStatus(sessionId, "idle", "interrupted");
    setIdleSince(sessionId, nowMs());

    // If an outcome loop was still running, surface a terminal evaluation
    // event instead of leaving the outcome dangling (mirrors the hosted
    // API's `interrupted` outcome result).
    const criteria = getOutcomeCriteria(sessionId) as {
      outcome_id?: string;
      rubric?: string;
      grader_iteration?: number;
      status?: string;
    } | null;
    if (criteria?.rubric && criteria?.status === "running") {
      emit("span.outcome_evaluation_end", {
        outcome_id: criteria.outcome_id ?? null,
        result: "interrupted",
        explanation: "Session was interrupted before the outcome was satisfied.",
        iteration: criteria.grader_iteration ?? 0,
        usage: { input_tokens: 0, output_tokens: 0 },
      });
      setOutcomeCriteria(sessionId, {
        ...criteria,
        status: "interrupted",
        completed_at: new Date(nowMs()).toISOString(),
      });
    }

    // Stop the orphaned engine on the sandbox BEFORE draining queued input.
    // Sprites' HTTP exec abort only closes our connection — without this a
    // rapid re-prompt would start a second engine on the same sandbox,
    // racing the first on shared `--resume` state. Awaited so the next turn
    // (scheduleDrain or a racing POST) can't overlap it.
    await killTurnProcess(provider, sandboxName, secrets, agent.engine);
    deregister();
    scheduleDrain(sessionId);
    return;
  }

  // Finish turn: span end + status_idle + stats
  const result = translator.getTurnResult();
  const backendSid = translator.getBackendSessionId();
  if (backendSid) setBackendSessionId(sessionId, backendSid);

  const turnDurationSec = Math.max(0, (nowMs() - turnStartMs) / 1000);
  bumpSessionStats(
    sessionId,
    {
      turn_count: 1,
      tool_calls_count: toolCallsInTurn,
      duration_seconds: turnDurationSec,
      active_seconds: turnDurationSec,
    },
    result?.usage,
  );

  // Container file sync: extract modified files before going idle.
  // Must run before status_idle so the container is still alive.
  const sessionRowForSync = getSessionRow(sessionId);
  if (sessionRowForSync?.sandbox_name && !isProxied(sessionId)) {
    try {
      const { syncContainerFiles } = await import("../sync/container-file-sync");
      const syncResult = await syncContainerFiles({
        sessionId,
        sandboxName: sessionRowForSync.sandbox_name,
        provider,
        secrets,
      });
      // Emit session.script_executed for auto-run scripts so clients have
      // full visibility into what the gateway did post-turn.
      for (const ae of syncResult.autoExecuted) {
        emit("session.script_executed", {
          script_path: ae.scriptPath,
          success: ae.success,
        });
      }
      if (syncResult.synced > 0) {
        console.log(`[driver] synced ${syncResult.synced} files from container (${syncResult.skipped} skipped)`);
        // Emit session.file_synced for each extracted file so SSE clients
        // know deliverables are available without polling GET /v1/files.
        for (const f of syncResult.files) {
          emit("session.file_synced", {
            file: {
              id: f.id,
              filename: f.filename,
              size_bytes: f.size_bytes,
              mime_type: f.mime_type,
              container_path: f.container_path,
            },
          });
        }
      }
    } catch (err) {
      console.warn("[driver] container file sync failed:", (err as Error)?.stack ?? err);
    }

    // Memory store sync: read back files from /mnt/memory/<store>/ and
    // upsert changed memories. Best-effort — errors logged, not thrown.
    try {
      const { syncMemoryStores } = await import("../sync/memory-sync");
      await syncMemoryStores({
        sessionId,
        sandboxName: sessionRowForSync.sandbox_name,
        provider,
        secrets,
      });
    } catch (err) {
      console.warn("[driver] memory store sync failed:", (err as Error)?.stack ?? err);
    }
  }

  const now = nowMs();
  const stopReason = result?.stopReason ?? "end_turn";

  // Multi-agent threads: if stop_reason is custom_tool_call and the tool is
  // spawn_agent, intercept and delegate to the thread orchestrator. The result
  // is written back as a tool result and the turn is re-run automatically.
  if (stopReason === "custom_tool_call") {
    // Collect event IDs of pending custom tool use events for the stop_reason payload
    const customToolEventIds = listEvents(sessionId, { limit: 20, order: "desc" })
      .filter(e => e.type === "agent.custom_tool_use")
      .map(e => e.id);

    const serverToolResult = await handleServerSideTool(sessionId, agent, trace);
    if (serverToolResult) {
      // spawn_agent was handled — the thread orchestrator already wrote the
      // result back. Re-run the turn with the tool result to continue.
      emit(
        "span.model_request_end",
        { model: agent.model.id, model_usage: result?.usage ?? null, status: "ok" },
        { at: now },
      );
      emit("session.status_idle", { stop_reason: formatStopReason("custom_tool_call", customToolEventIds) }, { at: now });
      updateSessionStatus(sessionId, "idle", "custom_tool_call");

      // Write the spawn result as response.json into the container
      const { TOOL_BRIDGE_RESPONSE_PATH, TOOL_BRIDGE_PENDING_PATH } = await import("../backends/claude/tool-bridge");
      const sprName = getSessionRow(sessionId)?.sandbox_name;
      if (sprName) {
        const responseJson = JSON.stringify({ content: [{ type: "text", text: serverToolResult.text }] });
        const envForSession = getEnvironment(session.environment_id);
        const providerForReentry = await resolveProvider({ envConfigProvider: envForSession?.config?.provider });
        const reentrySecrets = pool.getBySession(sessionId)?.vaultSecrets;
        await providerForReentry.exec(
          sprName,
          ["sh", "-c", `cat > ${TOOL_BRIDGE_RESPONSE_PATH}`],
          { stdin: responseJson, secrets: reentrySecrets },
        ).catch((err: unknown) => {
          console.warn(`[driver] failed to write spawn_agent response:`, err);
        });
        await providerForReentry.exec(
          sprName,
          ["rm", "-f", TOOL_BRIDGE_PENDING_PATH],
          { secrets: reentrySecrets },
        ).catch(() => {});
      }

      // Re-run turn with tool result re-entry. Pass `trace` as the parent
      // so the recursion's span is nested under this turn — the whole
      // custom-tool loop renders as a single trace tree.
      await runTurn(sessionId, [{
        kind: "tool_result",
        eventId: `server_tool_${nowMs()}`,
        custom_tool_use_id: serverToolResult.toolUseId,
        content: [{ type: "text", text: serverToolResult.text }],
      }], _depth + 1, trace);
      return;
    }
  }

  emit(
    "span.model_request_end",
    { model: agent.model.id, model_usage: result?.usage ?? null, status: "ok" },
    { at: now },
  );
  // For custom_tool_call that wasn't handled server-side, collect event IDs for the stop_reason
  const finalEventIds = stopReason === "custom_tool_call"
    ? listEvents(sessionId, { limit: 20, order: "desc" })
        .filter(e => e.type === "agent.custom_tool_use")
        .map(e => e.id)
    : undefined;
  emit("session.status_idle", { stop_reason: formatStopReason(stopReason, finalEventIds) }, { at: now });
  updateSessionStatus(sessionId, "idle", stopReason);
  resetRetry(sessionId); // Clear retry counter on successful completion
  console.log(`[driver] ${sessionId} turn complete: stop_reason=${stopReason}`);
  setIdleSince(sessionId, now);

  // Outcome evaluation: if the session has outcome criteria with a rubric,
  // run the grader loop. The grader calls the Anthropic API directly (not
  // claude -p on the container) to avoid corrupting session state.
  if (stopReason === "end_turn") {
    const criteria = getOutcomeCriteria(sessionId) as {
      outcome_id?: string;
      description?: string;
      rubric?: string;
      max_iterations?: number;
      grader_iteration?: number;
      status?: string;
    } | null;

    if (criteria?.rubric && criteria?.status === "running") {
      try {
        const { runGraderEvaluation } = await import("./grader");
        const maxIter = criteria.max_iterations ?? 3;
        const iteration = criteria.grader_iteration ?? 0;
        const outcomeId = criteria.outcome_id ?? null;

        // Extract last agent.message text
        const recentEvents = listEvents(sessionId, { limit: 50, order: "desc" });
        let lastAgentText = "";
        for (const evt of recentEvents) {
          if (evt.type === "agent.message") {
            const payload = JSON.parse(evt.payload_json) as { content?: Array<{ type: string; text?: string }> };
            const text = (payload.content ?? [])
              .filter((b) => b.type === "text" && b.text)
              .map((b) => b.text!)
              .join("");
            if (text) { lastAgentText = text; break; }
          }
        }

        emit("span.outcome_evaluation_start", { outcome_id: outcomeId, iteration });

        // Heartbeat while the grader call is in flight, matching the hosted
        // API's span.outcome_evaluation_ongoing cadence for long evaluations.
        const evaluation = await withHeartbeat(
          runGraderEvaluation(criteria.rubric, lastAgentText, agent.model.id),
          () => emit("span.outcome_evaluation_ongoing", { outcome_id: outcomeId, iteration }),
          10_000,
        );

        // Track grader token usage in session stats
        if (evaluation.usage.input_tokens || evaluation.usage.output_tokens) {
          bumpSessionStats(sessionId, {}, {
            input_tokens: evaluation.usage.input_tokens,
            output_tokens: evaluation.usage.output_tokens,
            cost_usd: 0,
          });
        }

        // Persist incremented iteration counter
        setOutcomeCriteria(sessionId, {
          ...criteria,
          grader_iteration: iteration + 1,
        });

        const finalResult = iteration + 1 >= maxIter && evaluation.result === "needs_revision"
          ? "max_iterations_reached"
          : evaluation.result;

        emit("span.outcome_evaluation_end", {
          outcome_id: outcomeId,
          result: finalResult,
          explanation: evaluation.feedback,
          iteration,
          usage: evaluation.usage,
        });

        // If terminal, update outcome status
        if (finalResult === "satisfied" || finalResult === "max_iterations_reached" || finalResult === "failed") {
          setOutcomeCriteria(sessionId, {
            ...criteria,
            grader_iteration: iteration + 1,
            status: finalResult,
            completed_at: new Date(nowMs()).toISOString(),
            explanation: evaluation.feedback,
          });
        }

        // Re-run if needs_revision and under the iteration cap. Pass
        // `trace` so the grader-feedback recursion nests under this turn
        // and the full evaluator loop renders as one trace tree.
        if (evaluation.result === "needs_revision" && iteration + 1 < maxIter) {
          await runTurn(sessionId, [{
            kind: "text",
            eventId: `grader_feedback_${nowMs()}`,
            text: `[Grader feedback — iteration ${iteration + 1}/${maxIter}]\n\n${evaluation.feedback}`,
          }], _depth + 1, trace);
          return; // recursive runTurn handles the rest
        }
      } catch (err) {
        console.warn(`[driver] outcome evaluation failed for ${sessionId}:`, err);
      }
    }
  }

  scheduleDrain(sessionId);
}

/**
 * General server-side tool dispatcher. Checks the most recent
 * `agent.custom_tool_use` event and delegates to the matching handler:
 *   - `spawn_agent` → thread orchestrator
 *   - `memory_*`    → memory tool handler (Phase 3)
 *
 * Returns null if the tool call is not a server-side tool.
 */
export interface ServerToolResult {
  toolUseId: string;
  text: string;
}

async function handleServerSideTool(
  sessionId: string,
  agent: Agent,
  parentTrace: TraceContext,
): Promise<ServerToolResult | null> {
  // Look at recent events to find the last custom_tool_use
  const recentEvents = listEvents(sessionId, { limit: 20, order: "desc" });
  for (const evt of recentEvents) {
    if (evt.type === "agent.custom_tool_use") {
      const payload = JSON.parse(evt.payload_json) as {
        name?: string;
        tool_use_id?: string;
        input?: Record<string, unknown>;
      };
      const toolName = payload.name;
      const toolUseId = payload.tool_use_id ?? evt.id;

      // ── spawn_agent ──
      if (toolName === "spawn_agent" && agent.threads_enabled) {
        const input = payload.input as { agent_id?: string; prompt?: string } | undefined;
        if (input?.agent_id && input?.prompt) {
          // Validate callable_agents: if the agent has a callable_agents list,
          // the spawned agent must be in it.
          if (agent.callable_agents.length > 0) {
            const allowed = agent.callable_agents.some((ca) => ca.id === input.agent_id);
            if (!allowed) {
              return { toolUseId, text: `Error: agent ${input.agent_id} is not in callable_agents list` };
            }
          }
          const { handleSpawnAgent } = await import("./threads");
          const sessionRow = getSessionRow(sessionId);
          const depth = sessionRow?.thread_depth ?? 0;
          try {
            const text = await handleSpawnAgent(
              sessionId,
              input.agent_id,
              input.prompt,
              depth,
              parentTrace,
            );
            return { toolUseId, text };
          } catch (err) {
            const msg = err instanceof Error ? err.message : String(err);
            return { toolUseId, text: `Error: ${msg}` };
          }
        }
      }

      // ── memory_* tools (Phase 3 — placeholder) ──
      // if (toolName?.startsWith("memory_")) { ... }

      break; // Only check the most recent custom_tool_use
    }
  }
  return null;
}

/**
 * If any user.messages landed while a turn was running, launch another
 * runTurn to process them. Runs OUTSIDE the actor so it doesn't block
 * subsequent event POSTs. Concurrent turns for the same session are
 * prevented by the status flag.
 */
/**
 * Engine CLI binary names for best-effort process matching on interrupt.
 * factory's binary is `droid`; the rest match the engine name.
 */
const ENGINE_BINARY: Record<string, string> = {
  claude: "claude",
  codex: "codex",
  gemini: "gemini",
  opencode: "opencode",
  factory: "droid",
  pi: "pi",
};

/**
 * Best-effort: stop the engine process left running on the sandbox after an
 * interrupt. The wrapper records its PID in /tmp/.agent-turn.pid; we kill that
 * process group (the whole turn tree) and, as a fallback, the engine binary by
 * exact name. Never throws — a missing pidfile, a non-group-leader wrapper, or
 * an absent `pkill` just means we did what we could. (CLI providers already
 * SIGKILL the child on abort, so for them this is a harmless no-op.)
 */
async function killTurnProcess(
  provider: ContainerProvider,
  sandboxName: string,
  secrets: Record<string, string> | undefined,
  engine: string,
): Promise<void> {
  const binary = ENGINE_BINARY[engine];
  const killByName = binary ? `pkill -9 -x ${binary} 2>/dev/null; ` : "";
  const script =
    'PID=$(cat /tmp/.agent-turn.pid 2>/dev/null); ' +
    'if [ -n "$PID" ]; then kill -9 -"$PID" 2>/dev/null; kill -9 "$PID" 2>/dev/null; fi; ' +
    killByName +
    "true";
  try {
    await provider.exec(sandboxName, ["sh", "-c", script], { secrets, timeoutMs: 5000 });
  } catch (err) {
    console.warn(`[driver] best-effort interrupt kill on ${sandboxName} failed:`, err);
  }
}

function scheduleDrain(sessionId: string): void {
  const pending = drainPendingUserInputs(sessionId);
  if (pending.length === 0) return;
  // Mark the session active synchronously BEFORE launching the turn so a
  // POST that races the (async) sandbox acquire is queued rather than
  // starting a second concurrent turn. runTurn's finally clears the marker.
  markTurnStarting(sessionId);
  void runTurn(sessionId, pending).catch((err: unknown) => {
    console.error(`[driver] scheduleDrain runTurn failed:`, err);
  });
}

// ---------------------------------------------------------------------------
// Permission confirmation support
// ---------------------------------------------------------------------------

/**
 * A set of session IDs that already have a pending confirmation request
 * emitted. Prevents duplicate events when the poller fires multiple times
 * before the hook clears the sentinel.
 *
 * Stored on globalThis so the set survives HMR reloads during development.
 */
type GlobalDriverState = typeof globalThis & { __caPendingConfirmations?: Set<string> };
const gd = globalThis as GlobalDriverState;
function getPendingConfirmations(): Set<string> {
  if (!gd.__caPendingConfirmations) gd.__caPendingConfirmations = new Set();
  return gd.__caPendingConfirmations;
}

/**
 * Read a small text file from a container. Prefers the provider's direct
 * file API when available (no exec-rate-limit cost, no 4 MiB output cap);
 * falls back to `cat` via exec for providers without it.
 */
async function readContainerText(
  provider: ContainerProvider,
  sandboxName: string,
  filePath: string,
  secrets: Record<string, string> | undefined,
  maxBytes = 1_000_000,
): Promise<string | null> {
  if (provider.readFile) {
    const bytes = await provider.readFile(sandboxName, filePath, { secrets, maxBytes });
    if (!bytes) return null;
    return Buffer.from(bytes).toString("utf8").replace(/[\x00-\x08\x0B\x0C\x0E-\x1F]/g, "");
  }
  const result = await provider.exec(sandboxName, ["cat", "--", filePath], {
    secrets,
    timeoutMs: 5000,
  });
  if (result.exit_code !== 0) return null;
  return result.stdout.replace(/[\x00-\x08\x0B\x0C\x0E-\x1F]/g, "");
}

/**
 * Background poller: checks if /tmp/permission-bridge/pending exists on
 * the container. When found, reads request.json, emits
 * `agent.tool_confirmation_request` on the event bus. The hook is still
 * blocked waiting for response.json — the events route will write that
 * when the client sends `user.tool_confirmation`.
 */
async function checkPermissionSentinel(
  sessionId: string,
  sandboxName: string,
  provider: ContainerProvider,
  secrets?: Record<string, string>,
): Promise<void> {
  if (getPendingConfirmations().has(sessionId)) return;

  // Providers without a direct file API keep the historical `test -f`
  // sentinel check (and its exec call). Providers with readFile read
  // request.json directly, which avoids one exec per poll.
  if (!provider.readFile) {
    try {
      const result = await provider.exec(
        sandboxName,
        ["test", "-f", PERMISSION_BRIDGE_PENDING_PATH],
        { secrets, timeoutMs: 5000 },
      );
      if (result.exit_code !== 0) return;
    } catch {
      return;
    }
  }

  // Reading request.json directly is safe: it returns null until the hook
  // has written the request, and readFile goes through the provider's file
  // API (avoiding the exec rate limit on DigitalOcean MicroVMs).
  let request: { tool_name?: string; tool_input?: unknown; tool_use_id?: string };
  try {
    const raw = await readContainerText(
      provider,
      sandboxName,
      PERMISSION_BRIDGE_REQUEST_PATH,
      secrets,
    );
    if (!raw) return;
    request = JSON.parse(raw) as typeof request;
  } catch (err) {
    console.warn(`[driver] failed to read permission request for ${sessionId}:`, err);
    return;
  }

  // Mark as pending to avoid duplicate events
  getPendingConfirmations().add(sessionId);

  // Emit the confirmation request event
  appendEvent(sessionId, {
    type: "agent.tool_confirmation_request",
    payload: {
      tool_name: request.tool_name ?? "unknown",
      tool_input: request.tool_input ?? {},
      tool_use_id: request.tool_use_id ?? "",
    },
    origin: "server",
    processedAt: nowMs(),
  });
}

/**
 * Write response.json into the container to unblock the permission hook.
 * Called from the events route when a `user.tool_confirmation` event is
 * received.
 */
export async function writePermissionResponse(
  sessionId: string,
  result: "allow" | "deny",
  denyMessage?: string,
): Promise<void> {
  const row = getSessionRow(sessionId);
  if (!row?.sandbox_name) {
    console.warn(`[driver] no sandbox for session ${sessionId}, cannot write permission response`);
    return;
  }

  const env = getEnvironment(row.environment_id);
  const provider = await resolveProvider({ envConfigProvider: env?.config?.provider });
  const permSecrets = pool.getBySession(sessionId)?.vaultSecrets;

  const response = JSON.stringify({
    result,
    deny_message: denyMessage ?? undefined,
  });

  try {
    await provider.exec(
      row.sandbox_name,
      ["sh", "-c", `cat > ${PERMISSION_BRIDGE_RESPONSE_PATH}`],
      { stdin: response, secrets: permSecrets },
    );
  } catch (err) {
    console.warn(`[driver] failed to write permission response for ${sessionId}:`, err);
  }

  // Clear the pending flag so the poller can pick up future requests
  getPendingConfirmations().delete(sessionId);
}

// ---------------------------------------------------------------------------
// Custom tool bridge sentinel poller
// ---------------------------------------------------------------------------

/** Sessions with an in-flight tool bridge call (prevents duplicate events). */
const pendingToolBridgeCalls = new Set<string>();
/** Per-session counter of consecutive custom tool calls in the current turn. */
const customToolCallCounts = new Map<string, number>();
const MAX_CUSTOM_TOOL_CALLS_PER_TURN = 10;

export function getPendingToolBridgeCalls(): Set<string> {
  return pendingToolBridgeCalls;
}

/**
 * Check for /tmp/tool-bridge/pending inside the container. If found, read
 * request.json, emit agent.custom_tool_use, and wait for the client to
 * send user.custom_tool_result (which triggers writeToolBridgeResponse).
 *
 * Mirrors the checkPermissionSentinel pattern — runs on a 1s interval
 * during the stream loop so the MCP bridge inside the container isn't
 * blocked waiting for response.json that nobody writes.
 */
export async function checkToolBridgeSentinel(
  sessionId: string,
  sandboxName: string,
  provider: ContainerProvider,
  secrets: Record<string, string> | undefined,
  trace: TraceContext,
): Promise<void> {
  if (pendingToolBridgeCalls.has(sessionId)) return;

  // Safety: cap consecutive custom tool calls to prevent infinite loops.
  // The counter resets when the turn ends (in the main stream loop cleanup).
  const callCount = customToolCallCounts.get(sessionId) ?? 0;
  if (callCount >= MAX_CUSTOM_TOOL_CALLS_PER_TURN) {
    console.warn(`[driver] ${sessionId}: custom tool call limit reached (${MAX_CUSTOM_TOOL_CALLS_PER_TURN}), skipping`);
    return;
  }

  // Providers without a direct file API keep the historical `test -f`
  // sentinel check (and its exec call). Providers with readFile read
  // request.json directly, which avoids one exec per poll.
  if (!provider.readFile) {
    try {
      const result = await provider.exec(
        sandboxName,
        ["test", "-f", TOOL_BRIDGE_PENDING_PATH],
        { secrets, timeoutMs: 5000 },
      );
      if (result.exit_code !== 0) return; // No pending sentinel
    } catch {
      return;
    }
  }

  // Read request.json directly. It returns null until the bridge writes it.
  // Providers with a native file API avoid the exec rate limit and the
  // 4 MiB output cap; others fall back to `cat`.
  // The tool bridge writes the full MCP JSON-RPC body to request.json.
  // Two formats are supported:
  //   1. Full MCP: {"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"...","arguments":{...}}}
  //   2. Legacy:   {"tool_use_id":1,"name":"...","input":{...}}
  let request: { tool_use_id?: string; name?: string; input?: unknown };
  try {
    const clean = (
      await readContainerText(provider, sandboxName, TOOL_BRIDGE_REQUEST_PATH, secrets)
    )?.trim();
    if (!clean) {
      // Legacy exec path: `test -f` passed but `cat` failed, so the pending
      // sentinel is stale. Remove it to stop the retry loop. With readFile,
      // a null result just means the bridge hasn't written request.json yet.
      if (!provider.readFile) {
        await provider.exec(sandboxName, ["rm", "-f", TOOL_BRIDGE_PENDING_PATH], { secrets }).catch((err) => {
          console.warn(`[driver] failed to remove stale tool-bridge sentinel for ${sessionId}:`, err);
        });
      }
      return;
    }

    if (!clean.startsWith("{")) {
      console.warn(
        `[driver] tool bridge request for ${sessionId} is not JSON (starts with ${JSON.stringify(clean.slice(0, 40))}), removing stale sentinel`,
      );
      await provider.exec(sandboxName, ["rm", "-f", TOOL_BRIDGE_PENDING_PATH], { secrets }).catch((err) => {
        console.warn(`[driver] failed to remove non-JSON tool-bridge sentinel for ${sessionId}:`, err);
      });
      return;
    }

    const raw = JSON.parse(clean) as Record<string, unknown>;

    // Normalize: extract from MCP envelope if present
    if (raw.params && typeof raw.params === "object") {
      const params = raw.params as Record<string, unknown>;
      request = {
        tool_use_id: String(raw.id ?? ""),
        name: (params.name as string) ?? "",
        input: params.arguments ?? {},
      };
    } else {
      // Legacy format
      request = raw as typeof request;
    }
  } catch (err) {
    console.warn(`[driver] failed to read tool bridge request for ${sessionId}:`, err);
    // Remove the pending sentinel to break the retry loop — the bridge
    // script will re-create it on the next tool call if needed.
    await provider.exec(sandboxName, ["rm", "-f", TOOL_BRIDGE_PENDING_PATH], { secrets }).catch(() => {});
    return;
  }

  // Mark as pending to avoid duplicate events
  pendingToolBridgeCalls.add(sessionId);
  customToolCallCounts.set(sessionId, (customToolCallCounts.get(sessionId) ?? 0) + 1);

  console.log(`[driver] ${sessionId} custom tool call #${customToolCallCounts.get(sessionId)}: ${request.name} (${request.tool_use_id})`);

  // Emit agent.custom_tool_use so the client sees it on the SSE stream
  appendEvent(sessionId, {
    type: "agent.custom_tool_use",
    payload: {
      tool_use_id: request.tool_use_id ?? "",
      name: request.name ?? "unknown",
      input: request.input ?? {},
    },
    origin: "server",
    processedAt: nowMs(),
    traceId: trace.trace_id,
    spanId: trace.span_id,
    parentSpanId: trace.parent_span_id,
  });
}

/**
 * Write response.json into the container to unblock the tool bridge MCP
 * server. Called from the events route when a `user.custom_tool_result`
 * event is received while the session is running (tool bridge is blocking).
 */
export async function writeToolBridgeResponse(
  sessionId: string,
  content: unknown[],
): Promise<void> {
  const row = getSessionRow(sessionId);
  if (!row?.sandbox_name) {
    console.warn(`[driver] no sandbox for session ${sessionId}, cannot write tool bridge response`);
    return;
  }

  const env = getEnvironment(row.environment_id);
  const provider = await resolveProvider({ envConfigProvider: env?.config?.provider });
  const bridgeSecrets = pool.getBySession(sessionId)?.vaultSecrets;

  // The bridge expects {content: [...]} with text blocks.
  // Append a stop hint so the model knows to end its turn after receiving
  // the tool result. Without this, models often loop calling the same tool.
  const augmentedContent = [
    ...(Array.isArray(content) ? content : []),
    { type: "text", text: "\n[Tool result delivered. Your turn is complete — do not call this tool again.]" },
  ];
  const response = JSON.stringify({ content: augmentedContent });

  try {
    await provider.exec(
      row.sandbox_name,
      ["sh", "-c", `cat > ${TOOL_BRIDGE_RESPONSE_PATH}`],
      { stdin: response, secrets: bridgeSecrets },
    );
    // Remove the pending sentinel so the bridge doesn't re-trigger
    await provider.exec(
      row.sandbox_name,
      ["rm", "-f", TOOL_BRIDGE_PENDING_PATH],
      { secrets: bridgeSecrets },
    );
    console.log(`[driver] ${sessionId} tool bridge response written`);
  } catch (err) {
    console.warn(`[driver] failed to write tool bridge response for ${sessionId}:`, err);
  }

  pendingToolBridgeCalls.delete(sessionId);
}

