/**
 * DigitalOcean MicroVM provider.
 *
 * Uses the DigitalOcean REST API (`/v2/microvms`) for lifecycle and the
 * MicroVM console WebSocket for streaming command output.
 *
 * Why the console instead of exec polling:
 *   - `POST /v2/microvms/{id}/exec` is capped at 60 seconds, has no stdin,
 *     caps combined output at 4 MiB, and the team can run only 60 commands
 *     per minute / 32 concurrently.
 *   - The console WebSocket is a single long-lived stream per command. A
 *     wrapper script runs the CLI with non-TTY stdio (stdin from a file,
 *     stdout through a FIFO, stderr to a file) so CLIs don't switch to
 *     ANSI/TUI modes. `dd bs=65536` pumps the FIFO to the console in small
 *     chunks.
 *
 * Control plane:
 *   create    → POST   /v2/microvms
 *   get       → GET    /v2/microvms/{id}
 *   list      → GET    /v2/microvms?name=...&per_page=200
 *   delete    → DELETE /v2/microvms/{id}
 *   exec      → POST   /v2/microvms/{id}/exec          (short, no-stdin)
 *   console   → WSS    /v2/microvms/{id}/console       (streaming)
 *   files     → PUT/GET /v2/microvms/{id}/files        (stdin, stderr, readFile)
 *   options   → GET    /v2/microvms/options
 *
 * Env / vault secrets:
 *   DIGITALOCEAN_TOKEN                 required — microvm:read/create/update/delete
 *   DIGITALOCEAN_MICROVM_IMAGE         required — linux/amd64 OCI image whose
 *                                      default CMD stays running (e.g. node:22 +
 *                                      CMD ["sleep","infinity"])
 *   DIGITALOCEAN_MICROVM_REGION        default from /options (never hardcoded)
 *   DIGITALOCEAN_MICROVM_CPUS          default 2   (must pair with memory)
 *   DIGITALOCEAN_MICROVM_MEMORY_MIB    default 4096
 *   DIGITALOCEAN_MICROVM_IDLE_TIMEOUT  default 1h  (clamped to account max)
 *   DIGITALOCEAN_MICROVM_ENDPOINT      default https://api.digitalocean.com
 *
 * The image must provide: sh, base64, dd, mkfifo, head, tail, kill, stty,
 * and whatever the engine needs (node/npm for claude/opencode installs).
 */
import { createHash, randomUUID } from "node:crypto";
import { WebSocket, type RawData } from "ws";
import type { ContainerProvider, ExecOptions, ExecSession, ProviderSecrets } from "./types";
import { ContainerGone } from "./types";
import { getConfig, readEnvOrSetting } from "../config";
import { shellEscape } from "./shared";

const DEFAULT_API = "https://api.digitalocean.com";
const CREATE_POLL_MS = 2_000;
const CREATE_TIMEOUT_MS = 180_000;
const NATIVE_EXEC_MAX_MS = 40_000;
const SMALL_STDIN_MAX = 256 * 1024;
const STDIN_CHUNK_CHARS = 256 * 1024 * 4 / 3; // ~349 KiB base64 (divisible by 4 below)
const CONSOLE_KEEPALIVE_MS = 10 * 60_000;
const CONSOLE_MARKER_MAX_BYTES = 64 * 1024;
const EXEC_MAX_BUFFER = 16 * 1024 * 1024;
const FILE_MAX_BYTES = 64 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Config helpers
// ---------------------------------------------------------------------------

function val(secrets: ProviderSecrets | undefined, key: string): string | undefined {
  return secrets?.[key] ?? readEnvOrSetting(key);
}

interface ResolvedConfig {
  endpoint: string;
  token: string;
  image: string;
  region: string;
  cpus: number;
  memory: number;
  idleSeconds: number;
}

function endpointOf(secrets?: ProviderSecrets): string {
  return (val(secrets, "DIGITALOCEAN_MICROVM_ENDPOINT") ?? DEFAULT_API).replace(/\/+$/, "");
}

function tokenOf(secrets?: ProviderSecrets): string {
  const token = val(secrets, "DIGITALOCEAN_TOKEN");
  if (!token) {
    throw new Error(
      "DIGITALOCEAN_TOKEN required — add to vault, .env, or gateway settings (microvm:read/create/update/delete scopes)",
    );
  }
  return token;
}

function fingerprint(token: string): string {
  return createHash("sha256").update(token).digest("hex").slice(0, 16);
}

const SIZE_PAIRS = new Set(["1/2048", "2/4096", "8/16384", "16/32768"]);

function parseDurationSeconds(raw: string): number {
  const m = /^(\d+)\s*(s|m|h)?$/i.exec(raw.trim());
  if (!m) throw new Error(`invalid duration "${raw}" — use e.g. 30m, 1h, or 3600s`);
  const n = Number.parseInt(m[1], 10);
  const unit = (m[2] ?? "s").toLowerCase();
  return unit === "h" ? n * 3600 : unit === "m" ? n * 60 : n;
}

function formatDuration(seconds: number): string {
  if (seconds % 3600 === 0) return `${seconds / 3600}h`;
  if (seconds % 60 === 0) return `${seconds / 60}m`;
  return `${seconds}s`;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

class DoApiError extends Error {
  constructor(
    readonly status: number,
    readonly code: string | undefined,
    message: string,
  ) {
    super(message);
    this.name = "DoApiError";
  }
}

class FeatureUnavailableError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FeatureUnavailableError";
  }
}

class FileTooLargeError extends Error {
  constructor(readonly size: number, readonly max: number) {
    super(`file is ${size} bytes, larger than the ${max}-byte limit`);
    this.name = "FileTooLargeError";
  }
}

function parseErrorCode(text: string): string | undefined {
  try {
    const parsed = JSON.parse(text) as { code?: string; id?: string };
    return parsed.code ?? parsed.id;
  } catch {
    return undefined;
  }
}

function errorText(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

// ---------------------------------------------------------------------------
// Rate limiting + concurrency
// ---------------------------------------------------------------------------

/**
 * Serialized token bucket. `force` bypasses the bucket for kill/cleanup,
 * which must run even when the exec quota is exhausted.
 */
class TokenBucket {
  private tokens: number;
  private last = Date.now();
  private chain: Promise<void> = Promise.resolve();

  constructor(
    private readonly capacity: number,
    private readonly refillPerMs: number,
  ) {
    this.tokens = capacity;
  }

  acquire(force = false): Promise<void> {
    if (force) return Promise.resolve();
    const next = this.chain.then(() => this.waitForToken());
    this.chain = next.catch(() => {});
    return next;
  }

  private async waitForToken(): Promise<void> {
    for (;;) {
      const now = Date.now();
      this.tokens = Math.min(
        this.capacity,
        this.tokens + (now - this.last) * this.refillPerMs,
      );
      this.last = now;
      if (this.tokens >= 1) {
        this.tokens -= 1;
        return;
      }
      const waitMs = Math.ceil((1 - this.tokens) / this.refillPerMs);
      await sleep(Math.min(Math.max(waitMs, 25), 5_000));
    }
  }
}

class Semaphore {
  private active = 0;
  private readonly queue: Array<() => void> = [];

  constructor(private readonly max: number) {}

  async acquire(): Promise<() => void> {
    if (this.active >= this.max) {
      await new Promise<void>((resolve) => this.queue.push(resolve));
    }
    this.active += 1;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.active -= 1;
      this.queue.shift()?.();
    };
  }
}

interface DoLimiters {
  /** DigitalOcean: 60 exec/min per team; keep headroom. */
  exec: TokenBucket;
  /** DigitalOcean: 250 general requests/min; keep headroom. */
  general: TokenBucket;
  /** DigitalOcean: 5000 requests/hour. */
  hourly: TokenBucket;
  execSem: Semaphore;
  consoleSem: Semaphore;
  downloadSem: Semaphore;
}

type GlobalWithDoState = typeof globalThis & {
  __caDoVms?: Map<string, { id: string; region?: string }>;
  __caDoOptions?: Map<string, { at: number; value: DoOptions }>;
  __caDoLimiters?: Map<string, DoLimiters>;
};

const g = globalThis as GlobalWithDoState;
if (!g.__caDoVms) g.__caDoVms = new Map();
if (!g.__caDoOptions) g.__caDoOptions = new Map();
if (!g.__caDoLimiters) g.__caDoLimiters = new Map();

function limitersFor(endpoint: string, token: string): DoLimiters {
  const key = `${endpoint}|${fingerprint(token)}`;
  let limiters = g.__caDoLimiters!.get(key);
  if (!limiters) {
    limiters = {
      // 40/min, 180/min, 4500/hour. Exec requests consume both exec and
      // general, so the general bucket is the total API budget.
      exec: new TokenBucket(40, 40 / 60_000),
      general: new TokenBucket(180, 180 / 60_000),
      hourly: new TokenBucket(4_500, 4_500 / 3_600_000),
      execSem: new Semaphore(32),
      consoleSem: new Semaphore(4),
      downloadSem: new Semaphore(4),
    };
    g.__caDoLimiters!.set(key, limiters);
  }
  return limiters;
}

/** Exposed for tests only. */
export function __resetDigitalOceanMicroVmState(): void {
  g.__caDoVms = new Map();
  g.__caDoOptions = new Map();
  g.__caDoLimiters = new Map();
}

// ---------------------------------------------------------------------------
// Options + VM cache
// ---------------------------------------------------------------------------

interface DoOptions {
  default_region?: string;
  sizes?: Array<{ cpu?: number; memory?: number; available?: boolean }>;
  account_limits?: { max_idle_timeout_seconds?: number };
  features?: Array<{ name?: string; enabled?: boolean }>;
}

function optionsKey(endpoint: string, token: string): string {
  return `${endpoint}|${fingerprint(token)}`;
}

async function getOptions(secrets?: ProviderSecrets): Promise<DoOptions | null> {
  const endpoint = endpointOf(secrets);
  const token = tokenOf(secrets);
  const key = optionsKey(endpoint, token);
  const cached = g.__caDoOptions!.get(key);
  if (cached && Date.now() - cached.at < 60_000) return cached.value;
  try {
    const value = await jsonRequest<DoOptions>("/v2/microvms/options", {
      secrets,
      timeoutMs: 15_000,
    });
    g.__caDoOptions!.set(key, { at: Date.now(), value });
    return value;
  } catch {
    // Options are advisory; the create/list calls surface real auth errors.
    return null;
  }
}

function featureEnabled(options: DoOptions | null, name: string): boolean | null {
  const entry = options?.features?.find((f) => f.name === name);
  return entry ? entry.enabled !== false : null;
}

function vmCacheKey(endpoint: string, token: string, name: string): string {
  return `${endpoint}|${fingerprint(token)}|${name}`;
}

function cacheVm(key: string, id: string, region?: string): void {
  g.__caDoVms!.set(key, { id, region });
}

function cachedVm(key: string): { id: string; region?: string } | undefined {
  return g.__caDoVms!.get(key);
}

function clearVm(key: string): void {
  g.__caDoVms!.delete(key);
}

/**
 * Region for *creation* only. Regions are a DigitalOcean rollout detail, so
 * never hardcode one: use the explicit config or the team's current
 * `/v2/microvms/options` default. Lookups/deletes/exec are id-based and do
 * not need a region.
 */
async function resolveCreateRegion(secrets?: ProviderSecrets): Promise<string> {
  const configured = val(secrets, "DIGITALOCEAN_MICROVM_REGION");
  if (configured) return configured;
  const options = await getOptions(secrets);
  if (options?.default_region) return options.default_region;
  throw new Error(
    "DIGITALOCEAN_MICROVM_REGION is not set and /v2/microvms/options did not report a default region; set DIGITALOCEAN_MICROVM_REGION explicitly",
  );
}

interface DoVm {
  id?: string;
  name?: string;
  region?: string;
  state?: string;
  failure_reason?: string;
  created_at?: string;
}

interface DoListResponse {
  microvms?: DoVm[];
  links?: { pages?: { next?: string } };
}

async function findByName(
  name: string,
  secrets?: ProviderSecrets,
): Promise<DoVm | null> {
  const data = await jsonRequest<DoListResponse>(
    `/v2/microvms?name=${encodeURIComponent(name)}&per_page=200`,
    { secrets, timeoutMs: 30_000 },
  );
  const match = (data.microvms ?? []).find((vm) => vm.name === name && vm.id);
  if (match?.id) {
    cacheVm(
      vmCacheKey(endpointOf(secrets), tokenOf(secrets), name),
      match.id,
      match.region,
    );
    return match;
  }
  return null;
}

async function resolveVmId(
  name: string,
  secrets?: ProviderSecrets,
): Promise<string | null> {
  const endpoint = endpointOf(secrets);
  const token = tokenOf(secrets);
  const key = vmCacheKey(endpoint, token, name);
  const hit = cachedVm(key);
  if (hit) return hit.id;
  const found = await findByName(name, secrets);
  return found?.id ?? null;
}

async function resolveVmIdOrGone(
  name: string,
  secrets?: ProviderSecrets,
): Promise<string> {
  const id = await resolveVmId(name, secrets);
  if (!id) throw new ContainerGone(name);
  return id;
}

// ---------------------------------------------------------------------------
// HTTP helpers
// ---------------------------------------------------------------------------

interface RequestOpts {
  method?: string;
  body?: unknown;
  secrets?: ProviderSecrets;
  timeoutMs?: number;
  force?: boolean;
}

async function rawFetch(
  url: string,
  opts: {
    method: string;
    body?: Uint8Array;
    contentType?: string;
    secrets?: ProviderSecrets;
    timeoutMs?: number;
    force?: boolean;
  },
): Promise<Response> {
  const endpoint = endpointOf(opts.secrets);
  const token = tokenOf(opts.secrets);
  const limiters = limitersFor(endpoint, token);
  await limiters.general.acquire(opts.force);
  await limiters.hourly.acquire(opts.force);

  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
  };
  if (opts.body !== undefined) {
    headers["Content-Type"] = opts.contentType ?? "application/octet-stream";
    headers["Content-Length"] = String(opts.body.length);
  }

  return fetch(url, {
    method: opts.method,
    headers,
    body: opts.body,
    signal: AbortSignal.timeout(opts.timeoutMs ?? 60_000),
  });
}

async function jsonRequest<T>(
  pathOrUrl: string,
  opts: RequestOpts,
): Promise<T> {
  const endpoint = endpointOf(opts.secrets);
  const url = pathOrUrl.startsWith("http") ? pathOrUrl : `${endpoint}${pathOrUrl}`;
  const method = opts.method ?? "GET";
  for (let attempt = 0; ; attempt += 1) {
    const res = await rawFetch(url, {
      method,
      body: opts.body !== undefined ? Buffer.from(JSON.stringify(opts.body)) : undefined,
      contentType: opts.body !== undefined ? "application/json" : undefined,
      secrets: opts.secrets,
      timeoutMs: opts.timeoutMs,
      force: opts.force,
    });
    const text = await res.text();
    if (res.status === 429 && attempt < 3) {
      const retryAfter = Number.parseInt(res.headers.get("retry-after") ?? "", 10);
      await sleep(Math.min(Number.isFinite(retryAfter) && retryAfter > 0 ? retryAfter : 1, 5) * 1_000 * (attempt + 1));
      continue;
    }
    if (!res.ok) {
      throw new DoApiError(
        res.status,
        parseErrorCode(text),
        `DigitalOcean MicroVM ${method} ${pathOrUrl} failed (${res.status}): ${text.slice(0, 400)}`,
      );
    }
    return (text ? JSON.parse(text) : {}) as T;
  }
}

function isFeatureUnavailable(err: unknown): boolean {
  if (err instanceof FeatureUnavailableError) return true;
  if (err instanceof DoApiError) {
    return err.status === 403 && /file.?transfer|feature|scope/i.test(err.message);
  }
  return false;
}

// ---------------------------------------------------------------------------
// File transfer
// ---------------------------------------------------------------------------

function fileUrl(
  endpoint: string,
  vmId: string,
  filePath: string,
  mode?: number,
): string {
  const params = new URLSearchParams({ path: filePath });
  if (mode !== undefined) {
    params.set("mode", `0${mode.toString(8).padStart(3, "0")}`);
  }
  return `${endpoint}/v2/microvms/${vmId}/files?${params.toString()}`;
}

async function putFile(
  vmId: string,
  filePath: string,
  data: Uint8Array,
  secrets: ProviderSecrets | undefined,
  mode?: number,
): Promise<void> {
  const endpoint = endpointOf(secrets);
  if (data.length === 0) {
    // Node fetch drops Content-Length for empty bodies; DO requires it.
    // Creating an empty file via exec is simple and avoids the 411.
    await nativeExecRaw(vmId, ["sh", "-c", `: > ${shellEscape(filePath)}`], {
      secrets,
      timeoutMs: 15_000,
    });
    if (mode !== undefined) {
      await nativeExecRaw(vmId, ["chmod", mode.toString(8), filePath], {
        secrets,
        timeoutMs: 15_000,
      });
    }
    return;
  }

  const res = await rawFetch(fileUrl(endpoint, vmId, filePath, mode), {
    method: "PUT",
    body: data,
    secrets,
    timeoutMs: 120_000,
  });
  if (res.status === 403) {
    await res.body?.cancel();
    throw new FeatureUnavailableError(
      "DigitalOcean file transfer is unavailable for this team (free trial or feature off)",
    );
  }
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new DoApiError(
      res.status,
      parseErrorCode(text),
      `DigitalOcean MicroVM upload ${filePath} failed (${res.status}): ${text.slice(0, 300)}`,
    );
  }
  await res.body?.cancel();
}

async function getFile(
  vmId: string,
  filePath: string,
  maxBytes: number,
  secrets?: ProviderSecrets,
): Promise<Uint8Array | null> {
  const endpoint = endpointOf(secrets);
  const token = tokenOf(secrets);
  const limiters = limitersFor(endpoint, token);
  const release = await limiters.downloadSem.acquire();
  try {
    const res = await rawFetch(fileUrl(endpoint, vmId, filePath), {
      method: "GET",
      secrets,
      timeoutMs: 120_000,
    });
    if (res.status === 404) {
      await res.body?.cancel();
      return null;
    }
    if (res.status === 403) {
      await res.body?.cancel();
      throw new FeatureUnavailableError(
        "DigitalOcean file transfer is unavailable for this team (free trial or feature off)",
      );
    }
    if (!res.ok) {
      const text = await res.text().catch(() => "");
      throw new DoApiError(
        res.status,
        parseErrorCode(text),
        `DigitalOcean MicroVM download ${filePath} failed (${res.status}): ${text.slice(0, 300)}`,
      );
    }
    const declared = Number.parseInt(res.headers.get("content-length") ?? "", 10);
    if (Number.isFinite(declared) && declared > maxBytes) {
      await res.body?.cancel();
      throw new FileTooLargeError(declared, maxBytes);
    }
    const buf = Buffer.from(await res.arrayBuffer());
    if (buf.length > maxBytes) throw new FileTooLargeError(buf.length, maxBytes);
    return buf;
  } finally {
    release();
  }
}

async function writeViaExec(
  vmId: string,
  filePath: string,
  data: string | Uint8Array,
  secrets: ProviderSecrets | undefined,
  mode?: number,
): Promise<void> {
  const bytes = typeof data === "string" ? Buffer.from(data, "utf8") : Buffer.from(data);
  const b64 = bytes.toString("base64");
  const script = `printf %s ${shellEscape(b64)} | base64 -d > ${shellEscape(filePath)}${mode !== undefined ? ` && chmod ${mode.toString(8)} ${shellEscape(filePath)}` : ""}`;
  const res = await nativeExecRaw(vmId, ["sh", "-c", script], {
    secrets,
    timeoutMs: 30_000,
  });
  if (res.exit_code !== 0) {
    throw new Error(`failed to write ${filePath} in MicroVM (exit ${res.exit_code}): ${res.stderr.slice(0, 300)}`);
  }
}

async function writeFileEnsuring(
  vmId: string,
  filePath: string,
  data: string,
  secrets: ProviderSecrets | undefined,
  mode?: number,
): Promise<void> {
  try {
    await putFile(vmId, filePath, Buffer.from(data, "utf8"), secrets, mode);
  } catch (err) {
    if (!isFeatureUnavailable(err)) throw err;
    await writeViaExec(vmId, filePath, data, secrets, mode);
  }
}

async function writeStdin(
  vmId: string,
  filePath: string,
  stdin: string,
  secrets: ProviderSecrets | undefined,
): Promise<void> {
  const bytes = Buffer.byteLength(stdin);
  if (bytes > FILE_MAX_BYTES) {
    throw new Error(
      `DigitalOcean MicroVM stdin is ${bytes} bytes, larger than the ${FILE_MAX_BYTES}-byte file limit`,
    );
  }

  try {
    await putFile(vmId, filePath, Buffer.from(stdin, "utf8"), secrets, 0o600);
    return;
  } catch (err) {
    if (!isFeatureUnavailable(err)) throw err;
  }

  // Fallback: append base64 chunks through short exec calls. Each request
  // body stays well below the 1 MiB exec limit.
  const b64 = Buffer.from(stdin, "utf8").toString("base64");
  const chunkChars = Math.floor(STDIN_CHUNK_CHARS / 4) * 4;
  for (let offset = 0; offset < b64.length; offset += chunkChars) {
    const chunk = b64.slice(offset, offset + chunkChars);
    const redirect = offset === 0 ? ">" : ">>";
    const res = await nativeExecRaw(
      vmId,
      ["sh", "-c", `printf %s ${shellEscape(chunk)} | base64 -d ${redirect} ${shellEscape(filePath)}`],
      { secrets, timeoutMs: 30_000 },
    );
    if (res.exit_code !== 0) {
      throw new Error(`failed to write stdin in MicroVM (exit ${res.exit_code}): ${res.stderr.slice(0, 300)}`);
    }
  }
  const chmod = await nativeExecRaw(vmId, ["chmod", "600", filePath], {
    secrets,
    timeoutMs: 15_000,
  });
  if (chmod.exit_code !== 0) {
    throw new Error(`failed to chmod stdin file in MicroVM (exit ${chmod.exit_code})`);
  }
}

// ---------------------------------------------------------------------------
// Native exec
// ---------------------------------------------------------------------------

interface DoExecResponse {
  stdout?: string;
  stderr?: string;
  exit_code?: number;
  truncated?: boolean;
}

async function nativeExecRaw(
  vmId: string,
  argv: string[],
  opts: {
    secrets?: ProviderSecrets;
    timeoutMs?: number;
    force?: boolean;
    name?: string;
  },
): Promise<{ stdout: string; stderr: string; exit_code: number; truncated?: boolean }> {
  const endpoint = endpointOf(opts.secrets);
  const token = tokenOf(opts.secrets);
  const limiters = limitersFor(endpoint, token);
  await limiters.exec.acquire(opts.force);
  const release = await limiters.execSem.acquire();
  try {
    const data = await jsonRequest<DoExecResponse>(`/v2/microvms/${vmId}/exec`, {
      method: "POST",
      body: { argv },
      secrets: opts.secrets,
      timeoutMs: Math.min(opts.timeoutMs ?? 60_000, 60_000) + 5_000,
      force: opts.force,
    });
    if (data.truncated) {
      console.warn(
        `[digitalocean-microvm] exec output truncated at 4 MiB (${opts.name ?? vmId}); use readFile for file contents`,
      );
    }
    return {
      stdout: data.stdout ?? "",
      stderr: data.stderr ?? "",
      exit_code: data.exit_code ?? 0,
      truncated: data.truncated,
    };
  } catch (err) {
    if (err instanceof DoApiError && err.status === 404) {
      throw new ContainerGone(opts.name ?? vmId, err.message);
    }
    throw err;
  } finally {
    release();
  }
}

async function nativeExecByName(
  name: string,
  argv: string[],
  opts?: { stdin?: string; timeoutMs?: number; secrets?: ProviderSecrets },
): Promise<{ stdout: string; stderr: string; exit_code: number; truncated?: boolean }> {
  const vmId = await resolveVmIdOrGone(name, opts?.secrets);
  return nativeExecRaw(vmId, argv, {
    secrets: opts?.secrets,
    timeoutMs: opts?.timeoutMs,
    name,
  });
}

async function nativeExecWithStdin(
  name: string,
  argv: string[],
  stdin: string,
  opts?: { timeoutMs?: number; secrets?: ProviderSecrets },
): Promise<{ stdout: string; stderr: string; exit_code: number; truncated?: boolean }> {
  const vmId = await resolveVmIdOrGone(name, opts?.secrets);
  const cmd = argv.map(shellEscape).join(" ");
  const b64 = Buffer.from(stdin, "utf8").toString("base64");
  const script = `printf %s ${shellEscape(b64)} | base64 -d | ${cmd}`;
  return nativeExecRaw(vmId, ["sh", "-c", script], {
    secrets: opts?.secrets,
    timeoutMs: opts?.timeoutMs,
    name,
  });
}

// ---------------------------------------------------------------------------
// Console execution
// ---------------------------------------------------------------------------

interface ConsoleRun {
  stdout: ReadableStream<Uint8Array>;
  exit: Promise<{ code: number }>;
  kill: () => Promise<void>;
  stderr: Promise<string>;
}

interface ConsolePaths {
  base: string;
  in: string;
  script: string;
  err: string;
  code: string;
  pid: string;
  fifo: string;
  scriptErr: string;
}

function jobPaths(jobId: string): ConsolePaths {
  const base = `/tmp/.agentstep-${jobId}`;
  return {
    base,
    in: `${base}.in`,
    script: `${base}.sh`,
    err: `${base}.err`,
    code: `${base}.code`,
    pid: `${base}.pid`,
    fifo: `${base}.fifo`,
    scriptErr: `${base}.script.err`,
  };
}

function buildConsoleScript(opts: {
  argv: string[];
  paths: ConsolePaths;
  marker: string;
  hasStdin: boolean;
}): string {
  const { argv, paths, marker, hasStdin } = opts;
  const cmd = argv.map(shellEscape).join(" ");
  const stdinBlock = hasStdin
    ? `if ! exec 3< ${shellEscape(paths.in)}; then echo 127 > "$CODE"; exit 1; fi
rm -f ${shellEscape(paths.in)}`
    : `exec 3</dev/null`;

  return `#!/bin/sh
set -u
umask 077

BASE=${shellEscape(paths.base)}
ERR="$BASE.err"
CODE="$BASE.code"
PID="$BASE.pid"
FIFO="$BASE.fifo"

printf '%s\\n' ${shellEscape(marker)}

${stdinBlock}

rm -f "$ERR" "$CODE" "$PID" "$FIFO"
mkfifo "$FIFO" || { echo 1 > "$CODE"; exit 1; }

# Pump the wrapper's stdout to the console in <=64 KiB writes. The wrapper
# itself never sees a TTY, so CLIs stay in non-interactive/JSON mode.
dd if="$FIFO" bs=65536 2>/dev/null &
PUMP=$!

# Run the wrapper in its own session/process group when setsid exists, so a
# TERM can take down the CLI and any children it spawned. Otherwise fall back
# to a plain background job.
if command -v setsid >/dev/null 2>&1; then
  TERM=dumb NO_COLOR=1 FORCE_COLOR=0 setsid ${cmd} <&3 > "$FIFO" 2> "$ERR" &
else
  TERM=dumb NO_COLOR=1 FORCE_COLOR=0 ${cmd} <&3 > "$FIFO" 2> "$ERR" &
fi
WRAP=$!
echo "$WRAP" > "$PID"

trap 'kill -TERM -"$WRAP" 2>/dev/null || kill -TERM "$WRAP" 2>/dev/null; kill -TERM "$PUMP" 2>/dev/null; exit 143' TERM INT HUP

wait "$WRAP"
RC=$?
( sleep 2; kill -TERM "$PUMP" 2>/dev/null ) &
KILLER=$!
wait "$PUMP" 2>/dev/null || true
kill "$KILLER" 2>/dev/null || true
echo "$RC" > "$CODE"
rm -f "$FIFO" "$PID"
exit "$RC"
`;
}

function consoleUrl(vmId: string, secrets?: ProviderSecrets): string {
  const base = endpointOf(secrets).replace(/^http/, "ws");
  return `${base}/v2/microvms/${vmId}/console?rows=24&cols=80`;
}

async function readStderrForJob(
  vmId: string,
  filePath: string,
  secrets?: ProviderSecrets,
): Promise<string> {
  const maxBytes = 64 * 1024;
  try {
    const bytes = await getFile(vmId, filePath, maxBytes, secrets);
    return bytes ? Buffer.from(bytes).toString("utf8") : "";
  } catch {
    const res = await nativeExecRaw(
      vmId,
      ["sh", "-c", `head -c ${maxBytes} ${shellEscape(filePath)} 2>/dev/null`],
      { secrets, force: true, timeoutMs: 15_000 },
    ).catch(() => null);
    return res?.stdout ?? "";
  }
}

async function cleanupJobFiles(
  vmId: string,
  paths: ConsolePaths,
  secrets?: ProviderSecrets,
): Promise<void> {
  const files = [paths.in, paths.script, paths.err, paths.code, paths.pid, paths.fifo, paths.scriptErr];
  await nativeExecRaw(
    vmId,
    ["sh", "-c", `rm -f ${files.map(shellEscape).join(" ")}`],
    { secrets, force: true, timeoutMs: 15_000 },
  ).catch(() => {});
}

async function runConsole(
  name: string,
  argv: string[],
  opts: ExecOptions,
): Promise<ConsoleRun> {
  if (argv.length === 0) throw new Error("cannot execute an empty argv");
  const vmId = await resolveVmIdOrGone(name, opts.secrets);
  const jobId = randomUUID().replace(/-/g, "").slice(0, 20);
  const paths = jobPaths(jobId);
  const marker = `__AGENTSTEP_${jobId}_START__`;
  const hasStdin = typeof opts.stdin === "string" && opts.stdin.length > 0;

  try {
    if (hasStdin) {
      await writeStdin(vmId, paths.in, opts.stdin!, opts.secrets);
    }
    await writeFileEnsuring(
      vmId,
      paths.script,
      buildConsoleScript({ argv, paths, marker, hasStdin }),
      opts.secrets,
      0o600,
    );
  } catch (err) {
    await cleanupJobFiles(vmId, paths, opts.secrets);
    throw err;
  }

  const endpoint = endpointOf(opts.secrets);
  const token = tokenOf(opts.secrets);
  const limiters = limitersFor(endpoint, token);
  const releaseConsole = await limiters.consoleSem.acquire();

  let controller!: ReadableStreamDefaultController<Uint8Array>;
  const stdout = new ReadableStream<Uint8Array>({
    start(c) {
      controller = c;
    },
    cancel() {
      void kill();
      void settle(130);
    },
  });

  let settled = false;
  let killed = false;
  let aborted = false;
  let markerSeen = false;
  let pending = Buffer.alloc(0);
  let exitCode: number | null = null;
  let ws: WebSocket | null = null;
  let keepalive: ReturnType<typeof setInterval> | null = null;
  let timeoutTimer: ReturnType<typeof setTimeout> | null = null;
  let closeTimer: ReturnType<typeof setTimeout> | null = null;
  let sendTimer: ReturnType<typeof setTimeout> | null = null;

  let exitResolve!: (value: { code: number }) => void;
  const exit = new Promise<{ code: number }>((resolve) => {
    exitResolve = resolve;
  });
  void exit.catch(() => {});

  let stderrResolve!: (value: string) => void;
  const stderr = new Promise<string>((resolve) => {
    stderrResolve = resolve;
  });
  void stderr.catch(() => {});

  const timeoutMs = opts.timeoutMs ?? getConfig().agentTimeoutMs;

  const settle = async (code: number, err?: Error): Promise<void> => {
    if (settled) return;
    settled = true;
    if (sendTimer) clearTimeout(sendTimer);
    if (keepalive) clearInterval(keepalive);
    if (timeoutTimer) clearTimeout(timeoutTimer);
    if (closeTimer) clearTimeout(closeTimer);
    opts.signal?.removeEventListener("abort", onAbort);
    try {
      ws?.close();
    } catch {
      /* ignore */
    }
    try {
      if (err) controller.error(err);
      else controller.close();
    } catch {
      /* already closed */
    }
    releaseConsole();
    const errText = await readStderrForJob(vmId, paths.err, opts.secrets);
    await cleanupJobFiles(vmId, paths, opts.secrets);
    stderrResolve(errText);
    exitResolve({ code });
  };

  async function kill(): Promise<void> {
    if (killed) return;
    killed = true;
    try {
      ws?.close();
    } catch {
      /* ignore */
    }
    const killScript = [
      `P=$(cat ${shellEscape(paths.pid)} 2>/dev/null)`,
      `if [ -n "$P" ]; then`,
      `kill -TERM -"$P" 2>/dev/null || kill -TERM "$P" 2>/dev/null`,
      `sleep 2`,
      `kill -KILL -"$P" 2>/dev/null || kill -KILL "$P" 2>/dev/null`,
      `fi`,
      `true`,
    ].join("; ");
    await nativeExecRaw(vmId, ["sh", "-c", killScript], {
      secrets: opts.secrets,
      force: true,
      timeoutMs: 15_000,
    }).catch(() => {});
  }

  const onAbort = (): void => {
    aborted = true;
    void kill();
    void settle(130);
  };

  const command =
    `stty -echo -opost 2>/dev/null; exec sh ${shellEscape(paths.script)} 2> ${shellEscape(paths.scriptErr)}`;

  let socket: WebSocket;
  try {
    socket = new WebSocket(consoleUrl(vmId, opts.secrets), {
      headers: { Authorization: `Bearer ${token}` },
    });
    socket.binaryType = "arraybuffer";
    ws = socket;
  } catch (err) {
    releaseConsole();
    await cleanupJobFiles(vmId, paths, opts.secrets);
    throw err;
  }

  let commandSent = false;
  const sendCommand = (): void => {
    if (commandSent || settled) return;
    commandSent = true;
    try {
      ws?.send(Buffer.from(`${command}\n`));
    } catch (err) {
      void settle(1, err instanceof Error ? err : new Error(String(err)));
    }
  };

  socket.on("unexpected-response", (_request, response) => {
    void response.resume();
    void settle(
      1,
      new Error(
        `DigitalOcean MicroVM console handshake failed (${response.statusCode}); check token scope microvm:update and exec_pty feature`,
      ),
    );
  });

  socket.on("open", () => {
    // The console shell is ready shortly after the upgrade. If the server's
    // documented `connected` status arrives sooner, send immediately.
    sendTimer = setTimeout(sendCommand, 250);
    keepalive = setInterval(() => {
      try {
        ws?.send(Buffer.from("\n"));
      } catch {
        /* ignore */
      }
    }, CONSOLE_KEEPALIVE_MS);
  });

  socket.on("message", (data: RawData, isBinary: boolean) => {
    if (!isBinary) {
      const text = rawDataToString(data);
      try {
        const message = JSON.parse(text) as {
          status?: { state?: string };
          error?: { code?: string; message?: string };
          exit?: { code?: number };
        };
        if (message.error) {
          void settle(
            1,
            new Error(
              `DigitalOcean console error (${message.error.code ?? "unknown"}): ${message.error.message ?? "unknown"}`,
            ),
          );
          return;
        }
        if (message.status?.state === "connected") {
          sendCommand();
          return;
        }
        if (message.exit && typeof message.exit.code === "number") {
          exitCode = message.exit.code;
          // Let in-flight binary frames drain, then settle if `close` is slow.
          closeTimer = setTimeout(() => void settle(exitCode!), 500);
        }
      } catch {
        /* ignore non-JSON text frames (e.g. resize acknowledgements) */
      }
      return;
    }

    const chunk = rawDataToBuffer(data);
    if (!markerSeen) {
      pending = Buffer.concat([pending, chunk]);
      const index = pending.indexOf(marker);
      if (index === -1) {
        if (pending.length > CONSOLE_MARKER_MAX_BYTES) {
          void settle(1, new Error("DigitalOcean console marker not found before output exceeded 64 KiB"));
        }
        return;
      }
      markerSeen = true;
      const after = pending.subarray(index + marker.length);
      pending = Buffer.alloc(0);
      const trimmed = after.length > 0 && after[0] === 0x0a ? after.subarray(1) : after;
      if (trimmed.length > 0) {
        try {
          controller.enqueue(trimmed);
        } catch {
          /* consumer cancelled */
        }
      }
      return;
    }

    if (chunk.length > 0) {
      try {
        controller.enqueue(chunk);
      } catch {
        /* consumer cancelled */
      }
    }
  });

  socket.on("close", (code, reason) => {
    if (settled) return;
    if (exitCode !== null) {
      void settle(exitCode);
      return;
    }
    if (aborted || killed) {
      void settle(aborted ? 130 : 124);
      return;
    }
    void settle(
      1,
      new Error(
        `DigitalOcean console closed unexpectedly (code ${code}${reason.length ? `: ${reason.toString()}` : ""})`,
      ),
    );
  });

  socket.on("error", (err) => {
    void settle(1, err instanceof Error ? err : new Error(String(err)));
  });

  timeoutTimer = setTimeout(() => {
    void kill();
    void settle(124, new Error(`DigitalOcean MicroVM command timed out after ${timeoutMs}ms`));
  }, timeoutMs + 10_000);

  if (opts.signal) {
    if (opts.signal.aborted) onAbort();
    else opts.signal.addEventListener("abort", onAbort, { once: true });
  }

  return {
    stdout,
    exit,
    kill,
    stderr,
  };
}

function rawDataToBuffer(data: RawData): Buffer {
  if (Buffer.isBuffer(data)) return data;
  if (Array.isArray(data)) return Buffer.concat(data);
  return Buffer.from(data);
}

function rawDataToString(data: RawData): string {
  return rawDataToBuffer(data).toString("utf8");
}

async function consoleExecBuffered(
  name: string,
  argv: string[],
  opts: ExecOptions,
): Promise<{ stdout: string; stderr: string; exit_code: number; truncated?: boolean }> {
  const run = await runConsole(name, argv, opts);
  const chunks: Buffer[] = [];
  let total = 0;
  const reader = run.stdout.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value) continue;
      total += value.length;
      if (total > EXEC_MAX_BUFFER) {
        await run.kill();
        throw new Error(
          `DigitalOcean MicroVM command output exceeded ${EXEC_MAX_BUFFER} bytes`,
        );
      }
      chunks.push(Buffer.from(value));
    }
  } catch (err) {
    await run.kill();
    throw err;
  }
  const { code } = await run.exit;
  const errText = await run.stderr;
  return {
    stdout: Buffer.concat(chunks).toString("utf8"),
    stderr: errText,
    exit_code: code,
  };
}

// ---------------------------------------------------------------------------
// Create / delete / list
// ---------------------------------------------------------------------------

async function resolveConfig(secrets?: ProviderSecrets): Promise<ResolvedConfig> {
  const token = tokenOf(secrets);
  const endpoint = endpointOf(secrets);
  const image = val(secrets, "DIGITALOCEAN_MICROVM_IMAGE");
  if (!image) {
    throw new Error(
      "DIGITALOCEAN_MICROVM_IMAGE required — a linux/amd64 OCI image whose default CMD stays running (e.g. node:22 + CMD [\"sleep\",\"infinity\"])",
    );
  }

  const cpus = Number.parseInt(val(secrets, "DIGITALOCEAN_MICROVM_CPUS") ?? "2", 10);
  const memory = Number.parseInt(val(secrets, "DIGITALOCEAN_MICROVM_MEMORY_MIB") ?? "4096", 10);
  if (!Number.isFinite(cpus) || !Number.isFinite(memory) || !SIZE_PAIRS.has(`${cpus}/${memory}`)) {
    throw new Error(
      `invalid DigitalOcean MicroVM size ${cpus}/${memory}: cpu/memory must be one of 1/2048, 2/4096, 8/16384, 16/32768`,
    );
  }

  const idleRaw = val(secrets, "DIGITALOCEAN_MICROVM_IDLE_TIMEOUT") ?? "1h";
  let idleSeconds = parseDurationSeconds(idleRaw);
  if (idleSeconds < 60) idleSeconds = 60;

  const options = await getOptions(secrets);
  const maxIdle = options?.account_limits?.max_idle_timeout_seconds;
  if (maxIdle && idleSeconds > maxIdle) idleSeconds = maxIdle;

  const region = await resolveCreateRegion(secrets);

  if (options) {
    const size = options.sizes?.find((s) => s.cpu === cpus && s.memory === memory);
    if (size && size.available === false) {
      throw new Error(
        `DigitalOcean MicroVM size ${cpus}/${memory} is not available on this account; run GET /v2/microvms/options to see available sizes`,
      );
    }
    const execPty = featureEnabled(options, "exec_pty");
    if (execPty === false) {
      throw new Error(
        "DigitalOcean MicroVM exec_pty feature is not enabled for this team; commands/console are unavailable",
      );
    }
  }

  return {
    endpoint,
    token,
    image,
    region,
    cpus,
    memory,
    idleSeconds,
  };
}

async function waitForRunning(
  vm: DoVm,
  name: string,
  secrets?: ProviderSecrets,
): Promise<void> {
  if (vm.state === "running" || vm.state === "paused") return;
  if (!vm.id) throw new Error(`DigitalOcean MicroVM ${name} has no id`);
  const deadline = Date.now() + CREATE_TIMEOUT_MS;
  let state = vm.state;
  let failure = vm.failure_reason;
  while (Date.now() < deadline) {
    await sleep(CREATE_POLL_MS);
    const data = await jsonRequest<{ microvm: DoVm }>(`/v2/microvms/${vm.id}`, {
      secrets,
      timeoutMs: 30_000,
    });
    state = data.microvm.state;
    failure = data.microvm.failure_reason;
    if (state === "running" || state === "paused") return;
    if (state === "failed") {
      throw new Error(
        `DigitalOcean MicroVM ${name} failed: ${failure ?? "unknown failure"}`,
      );
    }
    if (state === "terminated") {
      throw new Error(`DigitalOcean MicroVM ${name} was terminated before becoming ready`);
    }
  }
  throw new Error(
    `DigitalOcean MicroVM ${name} did not become running within ${CREATE_TIMEOUT_MS / 1000}s (last state: ${state ?? "unknown"})`,
  );
}

async function deleteVmById(
  vmId: string,
  secrets?: ProviderSecrets,
  opts?: { force?: boolean },
): Promise<void> {
  try {
    await jsonRequest(`/v2/microvms/${vmId}`, {
      method: "DELETE",
      secrets,
      timeoutMs: 60_000,
      force: opts?.force,
    });
  } catch (err) {
    if (err instanceof DoApiError && err.status === 404) return;
    throw err;
  }
}

// ---------------------------------------------------------------------------
// Provider
// ---------------------------------------------------------------------------

export const digitalOceanMicroVmProvider: ContainerProvider = {
  name: "digitalocean-microvm",
  stripControlChars: false,
  supportsWarmPool: false,

  async checkAvailability(secrets?: ProviderSecrets) {
    if (!val(secrets, "DIGITALOCEAN_TOKEN")) {
      return {
        available: false,
        message:
          "DIGITALOCEAN_TOKEN required — add to vault, .env, or gateway settings (microvm:read/create/update/delete scopes)",
      };
    }
    if (!val(secrets, "DIGITALOCEAN_MICROVM_IMAGE")) {
      return {
        available: false,
        message:
          "DIGITALOCEAN_MICROVM_IMAGE required — a linux/amd64 image whose default CMD stays running",
      };
    }
    return { available: true };
  },

  async create({ name, secrets }) {
    const config = await resolveConfig(secrets);

    let createdId: string | null = null;
    try {
      const data = await jsonRequest<{ microvm: DoVm }>("/v2/microvms", {
        method: "POST",
        body: {
          name,
          region: config.region,
          size: { cpu: config.cpus, memory: config.memory },
          source: { oci_ref: config.image },
          ingress: false,
          auto_resume: true,
          auto_pause: { idle_timeout: formatDuration(config.idleSeconds) },
          tags: ["agentstep-gateway"],
        },
        secrets,
        timeoutMs: 120_000,
      });
      const vm = data.microvm;
      if (!vm?.id) throw new Error("DigitalOcean MicroVM create response missing microvm.id");
      createdId = vm.id;
      cacheVm(
        vmCacheKey(config.endpoint, config.token, name),
        vm.id,
        vm.region ?? config.region,
      );
      await waitForRunning(vm, name, secrets);
    } catch (err) {
      if (createdId) {
        await deleteVmById(createdId, secrets, { force: true }).catch(() => {});
      }
      if (
        err instanceof DoApiError &&
        (err.status === 409 ||
          err.code === "CONFLICT" ||
          err.code === "ALREADY_EXISTS" ||
          /already exists|name.*(taken|in use)/i.test(err.message))
      ) {
        const existing = await findByName(name, secrets);
        if (existing?.id) {
          if (existing.state === "failed" || existing.state === "terminated") {
            throw new Error(
              `DigitalOcean MicroVM ${name} already exists in state ${existing.state}; delete it or choose another name`,
            );
          }
          cacheVm(
            vmCacheKey(config.endpoint, config.token, name),
            existing.id,
            existing.region ?? config.region,
          );
          await waitForRunning(existing, name, secrets);
          return;
        }
      }
      throw err;
    }
  },

  async delete(name, secrets?) {
    const id = await resolveVmId(name, secrets).catch(() => null);
    if (!id) return;
    const endpoint = endpointOf(secrets);
    const token = tokenOf(secrets);
    const key = vmCacheKey(endpoint, token, name);

    // DO returns 400 while a MicroVM is still creating or a checkpoint is
    // being captured. Wait up to ~60s before giving up.
    for (let attempt = 0; attempt < 30; attempt += 1) {
      try {
        await deleteVmById(id, secrets);
        clearVm(key);
        return;
      } catch (err) {
        if (err instanceof DoApiError && err.status === 404) {
          clearVm(key);
          return;
        }
        if (err instanceof DoApiError && err.status === 400) {
          await sleep(2_000);
          continue;
        }
        if (err instanceof DoApiError && err.status === 403) {
          console.error(
            `[digitalocean-microvm] delete ${name} failed: token is missing the microvm:delete scope`,
          );
          return;
        }
        console.warn(`[digitalocean-microvm] delete ${name} failed:`, errorText(err));
        return;
      }
    }
    console.warn(
      `[digitalocean-microvm] delete ${name} still blocked after 60s; leaving it for orphan reconcile`,
    );
  },

  async list(opts) {
    const prefix = opts?.prefix ?? "ca-sess-";
    const endpoint = endpointOf(opts?.secrets);
    const token = tokenOf(opts?.secrets);

    const found: Array<{ name: string; createdAt?: number }> = [];
    let next: string | null =
      `/v2/microvms?per_page=200&name=${encodeURIComponent(prefix)}`;
    let pages = 0;

    while (next && pages < 10) {
      pages += 1;
      const data: DoListResponse = await jsonRequest<DoListResponse>(next, {
        secrets: opts?.secrets,
        timeoutMs: 30_000,
      });
      for (const vm of data.microvms ?? []) {
        if (!vm.id || !vm.name) continue;
        cacheVm(vmCacheKey(endpoint, token, vm.name), vm.id, vm.region);
        if (vm.name.startsWith(prefix)) {
          found.push({
            name: vm.name,
            createdAt: vm.created_at ? Date.parse(vm.created_at) : undefined,
          });
        }
      }
      const nextLink: string | undefined = data.links?.pages?.next;
      next = nextLink ? new URL(nextLink, endpoint).toString() : null;
    }

    return found;
  },

  async exec(name, argv, opts) {
    const stdin = opts?.stdin;
    const hasStdin = typeof stdin === "string" && stdin.length > 0;
    const timeout = opts?.timeoutMs;

    if (!hasStdin && (timeout ?? 0) <= NATIVE_EXEC_MAX_MS) {
      return nativeExecByName(name, argv, opts);
    }
    if (
      hasStdin &&
      Buffer.byteLength(stdin!) <= SMALL_STDIN_MAX &&
      (timeout ?? 0) <= NATIVE_EXEC_MAX_MS
    ) {
      return nativeExecWithStdin(name, argv, stdin!, opts);
    }
    return consoleExecBuffered(name, argv, {
      argv,
      stdin,
      timeoutMs: timeout,
      secrets: opts?.secrets,
    });
  },

  async startExec(name, opts) {
    const run = await runConsole(name, opts.argv, opts);
    void run.exit
      .then(async ({ code }) => {
        if (code === 0) return;
        const errText = await run.stderr;
        if (errText && process.env.DEBUG_NDJSON) {
          console.warn(
            `[digitalocean-microvm] ${name} exited ${code}: ${errText.slice(0, 2_000)}`,
          );
        }
      })
      .catch(() => {});
    return {
      stdout: run.stdout,
      exit: run.exit,
      kill: run.kill,
    };
  },

  async readFile(name, filePath, opts) {
    const vmId = await resolveVmIdOrGone(name, opts?.secrets);
    return getFile(
      vmId,
      filePath,
      opts?.maxBytes ?? FILE_MAX_BYTES,
      opts?.secrets,
    );
  },

  async writeFile(name, filePath, data, opts) {
    const vmId = await resolveVmIdOrGone(name, opts?.secrets);
    const bytes = typeof data === "string" ? Buffer.from(data, "utf8") : Buffer.from(data);
    if (bytes.length === 0) {
      await putFile(vmId, filePath, bytes, opts?.secrets, opts?.mode);
      return;
    }
    try {
      await putFile(vmId, filePath, bytes, opts?.secrets, opts?.mode);
    } catch (err) {
      if (!isFeatureUnavailable(err)) throw err;
      await writeViaExec(vmId, filePath, bytes, opts?.secrets, opts?.mode);
    }
  },
};
