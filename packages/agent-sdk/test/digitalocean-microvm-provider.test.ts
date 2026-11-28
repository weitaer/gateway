/**
 * Tests for the DigitalOcean MicroVM provider.
 *
 * Control-plane and native-exec tests mock fetch. Console tests use a fake
 * `ws` implementation: the real console behavior was verified against a live
 * MicroVM in Phase 0 (PTY, FIFO pumping, 1.5 MiB output, exit codes).
 */

import { describe, it, expect, vi, beforeEach, afterEach } from "vitest";

const wsState = vi.hoisted(() => {
  const instances: any[] = [];
  class FakeWebSocket {
    url: string;
    opts: any;
    sent: Buffer[] = [];
    binaryType = "nodebuffer";
    closed = false;
    listeners = new Map<string, Array<(...args: any[]) => void>>();
    constructor(url: string, opts: any) {
      this.url = url;
      this.opts = opts;
      instances.push(this);
    }
    on(event: string, cb: (...args: any[]) => void) {
      const list = this.listeners.get(event) ?? [];
      list.push(cb);
      this.listeners.set(event, list);
      return this;
    }
    send(data: any) {
      this.sent.push(Buffer.from(data));
    }
    close() {
      if (this.closed) return;
      this.closed = true;
      this.emit("close", 1000, Buffer.alloc(0));
    }
    emit(event: string, ...args: any[]) {
      for (const cb of this.listeners.get(event) ?? []) cb(...args);
    }
  }
  return { FakeWebSocket, instances };
});

vi.mock("ws", () => ({ WebSocket: wsState.FakeWebSocket }));

import { __resetDigitalOceanMicroVmState, digitalOceanMicroVmProvider } from "../src/providers/digitalocean-microvm";
import { ContainerGone } from "../src/providers/types";

const originalFetch = globalThis.fetch;
let fetchMock: ReturnType<typeof vi.fn>;
let uploads: Array<{ path: string; body: Buffer }> = [];
let createBodies: any[] = [];
let execBodies: any[] = [];
let execResponse: Response | (() => Response) = json({ stdout: "", stderr: "", exit_code: 0 });
let listResponses: any[] = [];
let fileGet: ((path: string) => Response | Promise<Response>) | null = null;

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

const OPTIONS = {
  default_region: "nyc1",
  sizes: [
    { cpu: 1, memory: 2048, disk: 50, available: true },
    { cpu: 2, memory: 4096, disk: 80, available: true },
    { cpu: 4, memory: 8192, disk: 250, available: false },
  ],
  account_limits: { max_idle_timeout_seconds: 3600 },
  features: [
    { name: "exec_pty", enabled: true },
    { name: "file_transfer", enabled: true },
  ],
};

function installRouter(): void {
  fetchMock.mockImplementation(async (input: any, init: any = {}) => {
    const url = typeof input === "string" ? input : input.url;
    const u = new URL(url);
    const method = String(init.method ?? "GET").toUpperCase();

    if (u.pathname === "/v2/microvms/options") return json(OPTIONS);

    if (u.pathname === "/v2/microvms" && method === "GET") {
      if (listResponses.length > 0) {
        return json(listResponses.shift()!);
      }
      return json({
        microvms: [{ id: "vm-1", name: "ca-sess-test", state: "running" }],
        links: {},
        meta: { page: 1, per_page: 200, total: 1 },
      });
    }

    if (u.pathname === "/v2/microvms" && method === "POST") {
      createBodies.push(JSON.parse(Buffer.from(init.body).toString("utf8")));
      return json(
        { microvm: { id: "vm-1", name: "ca-sess-test", state: "creating" } },
        201,
      );
    }

    if (u.pathname === "/v2/microvms/vm-1" && method === "GET") {
      return json({ microvm: { id: "vm-1", name: "ca-sess-test", state: "running" } });
    }

    if (u.pathname === "/v2/microvms/vm-1" && method === "DELETE") {
      return new Response(null, { status: 204 });
    }

    if (u.pathname === "/v2/microvms/vm-1/exec" && method === "POST") {
      execBodies.push(JSON.parse(Buffer.from(init.body).toString("utf8")));
      return typeof execResponse === "function" ? execResponse() : execResponse;
    }

    if (u.pathname === "/v2/microvms/vm-1/files") {
      const filePath = u.searchParams.get("path") ?? "";
      if (method === "PUT") {
        uploads.push({ path: filePath, body: Buffer.from(init.body) });
        return json({ path: filePath });
      }
      if (method === "GET") {
        if (fileGet) return fileGet(filePath);
        if (filePath.endsWith(".err")) return new Response("stderr text", { status: 200 });
        return new Response(null, { status: 404 });
      }
    }

    throw new Error(`unexpected fetch ${method} ${url}`);
  });
}

beforeEach(() => {
  __resetDigitalOceanMicroVmState();
  wsState.instances.length = 0;
  uploads = [];
  createBodies = [];
  execBodies = [];
  execResponse = json({ stdout: "", stderr: "", exit_code: 0 });
  listResponses = [];
  fileGet = null;
  fetchMock = vi.fn();
  installRouter();
  globalThis.fetch = fetchMock as unknown as typeof fetch;

  process.env.DIGITALOCEAN_TOKEN = "dop_v1_test";
  process.env.DIGITALOCEAN_MICROVM_IMAGE = "ghcr.io/acme/sandbox:1";
});

afterEach(() => {
  globalThis.fetch = originalFetch;
  delete process.env.DIGITALOCEAN_TOKEN;
  delete process.env.DIGITALOCEAN_MICROVM_IMAGE;
  delete process.env.DIGITALOCEAN_MICROVM_REGION;
  delete process.env.DIGITALOCEAN_MICROVM_CPUS;
  delete process.env.DIGITALOCEAN_MICROVM_MEMORY_MIB;
  delete process.env.DIGITALOCEAN_MICROVM_IDLE_TIMEOUT;
});

describe("DigitalOcean MicroVM provider", () => {
  it("checkAvailability requires token and image", async () => {
    delete process.env.DIGITALOCEAN_TOKEN;
    expect((await digitalOceanMicroVmProvider.checkAvailability!()).available).toBe(false);
    process.env.DIGITALOCEAN_TOKEN = "dop_v1_test";
    delete process.env.DIGITALOCEAN_MICROVM_IMAGE;
    expect((await digitalOceanMicroVmProvider.checkAvailability!()).available).toBe(false);
    process.env.DIGITALOCEAN_MICROVM_IMAGE = "ghcr.io/acme/sandbox:1";
    expect((await digitalOceanMicroVmProvider.checkAvailability!()).available).toBe(true);
  });

  it("create discovers the region from /options instead of hardcoding mkc1", async () => {
    process.env.DIGITALOCEAN_MICROVM_IDLE_TIMEOUT = "4h";
    await digitalOceanMicroVmProvider.create({ name: "ca-sess-test" });

    expect(createBodies).toHaveLength(1);
    expect(createBodies[0]).toMatchObject({
      name: "ca-sess-test",
      region: "nyc1",
      size: { cpu: 2, memory: 4096 },
      source: { oci_ref: "ghcr.io/acme/sandbox:1" },
      ingress: false,
      auto_resume: true,
      auto_pause: { idle_timeout: "1h" },
      tags: ["agentstep-gateway"],
    });
    // create + poll
    expect(fetchMock.mock.calls.some(([url]) => String(url).includes("/v2/microvms/vm-1"))).toBe(true);
  });

  it("explicit region overrides the /options default", async () => {
    process.env.DIGITALOCEAN_MICROVM_REGION = "sfo3";
    await digitalOceanMicroVmProvider.create({ name: "ca-sess-test" });
    expect(createBodies[0].region).toBe("sfo3");
  });

  it("fails clearly when no region is configured and /options has no default", async () => {
    fetchMock.mockImplementation(async (input: any, init: any = {}) => {
      const u = new URL(typeof input === "string" ? input : input.url);
      const method = String(init.method ?? "GET").toUpperCase();
      if (u.pathname === "/v2/microvms/options") {
        return json({ ...OPTIONS, default_region: undefined });
      }
      if (u.pathname === "/v2/microvms" && method === "POST") {
        return json({ microvm: { id: "vm-1", state: "creating" } }, 201);
      }
      throw new Error(`unexpected ${method} ${u.pathname}`);
    });

    await expect(
      digitalOceanMicroVmProvider.create({ name: "ca-sess-test" }),
    ).rejects.toThrow(/DIGITALOCEAN_MICROVM_REGION/);
    expect(createBodies).toHaveLength(0);
  });

  it("create cleans up its own VM when it fails", async () => {
    fetchMock.mockImplementation(async (input: any, init: any = {}) => {
      const u = new URL(typeof input === "string" ? input : input.url);
      const method = String(init.method ?? "GET").toUpperCase();
      if (u.pathname === "/v2/microvms/options") return json(OPTIONS);
      if (u.pathname === "/v2/microvms" && method === "POST") {
        return json({ microvm: { id: "vm-1", name: "ca-sess-test", state: "creating" } }, 201);
      }
      if (u.pathname === "/v2/microvms/vm-1" && method === "GET") {
        return json({ microvm: { id: "vm-1", state: "failed", failure_reason: "boom" } });
      }
      if (u.pathname === "/v2/microvms/vm-1" && method === "DELETE") {
        return new Response(null, { status: 204 });
      }
      throw new Error(`unexpected ${method} ${u.pathname}`);
    });

    await expect(
      digitalOceanMicroVmProvider.create({ name: "ca-sess-test" }),
    ).rejects.toThrow(/boom/);
    expect(
      fetchMock.mock.calls.some(
        ([url, init]) =>
          String(url).endsWith("/v2/microvms/vm-1") && init?.method === "DELETE",
      ),
    ).toBe(true);
  });

  it("delete treats a missing VM as success", async () => {
    fetchMock.mockImplementation(async (input: any, init: any = {}) => {
      const u = new URL(typeof input === "string" ? input : input.url);
      const method = String(init.method ?? "GET").toUpperCase();
      if (u.pathname === "/v2/microvms" && method === "GET") {
        return json({ microvms: [{ id: "vm-1", name: "ca-sess-test", state: "running" }] });
      }
      if (u.pathname === "/v2/microvms/vm-1" && method === "DELETE") {
        return json({ code: "NOT_FOUND", message: "MicroVM not found" }, 404);
      }
      throw new Error(`unexpected ${method} ${u.pathname}`);
    });
    await expect(digitalOceanMicroVmProvider.delete("ca-sess-test")).resolves.toBeUndefined();
  });

  it("list unwraps {microvms} and follows a relative next link", async () => {
    listResponses = [
      {
        microvms: [
          { id: "vm-1", name: "ca-sess-a", state: "running" },
          { id: "vm-2", name: "other", state: "running" },
        ],
        links: { pages: { next: "/v2/microvms?page=2&per_page=2" } },
        meta: { page: 1, per_page: 2, total: 3 },
      },
      {
        microvms: [{ id: "vm-3", name: "ca-sess-b", state: "paused" }],
        links: {},
        meta: { page: 2, per_page: 2, total: 3 },
      },
    ];
    const result = await digitalOceanMicroVmProvider.list({ prefix: "ca-sess-" });
    expect(result.map((r) => r.name)).toEqual(["ca-sess-a", "ca-sess-b"]);
  });

  it("native exec maps stdout/stderr/exit_code and forwards truncated", async () => {
    execResponse = json({ stdout: "hi\n", stderr: "", exit_code: 0, truncated: true });
    const result = await digitalOceanMicroVmProvider.exec("ca-sess-test", ["echo", "hi"]);
    expect(result).toMatchObject({ stdout: "hi\n", stderr: "", exit_code: 0, truncated: true });
    expect(execBodies.at(-1)).toEqual({ argv: ["echo", "hi"] });
  });

  it("native exec maps 404 to ContainerGone", async () => {
    execResponse = json({ code: "NOT_FOUND", message: "MicroVM not found" }, 404);
    await expect(
      digitalOceanMicroVmProvider.exec("ca-sess-test", ["echo", "hi"]),
    ).rejects.toBeInstanceOf(ContainerGone);
  });

  it("small stdin uses one shell exec with base64", async () => {
    execResponse = json({ stdout: "ok", stderr: "", exit_code: 0 });
    await digitalOceanMicroVmProvider.exec("ca-sess-test", ["cat"], { stdin: "abc" });
    const argv = execBodies.at(-1).argv as string[];
    expect(argv[0]).toBe("sh");
    expect(argv[1]).toBe("-c");
    expect(argv[2]).toContain("base64 -d");
    expect(argv[2]).toContain("YWJj");
  });

  it("readFile/writeFile use the files API", async () => {
    fileGet = (p) =>
      p === "/tmp/out.txt"
        ? new Response(Buffer.from("hello"), { status: 200 })
        : new Response(null, { status: 404 });

    const bytes = await digitalOceanMicroVmProvider.readFile!("ca-sess-test", "/tmp/out.txt");
    expect(Buffer.from(bytes!).toString()).toBe("hello");

    await digitalOceanMicroVmProvider.writeFile!("ca-sess-test", "/tmp/in.txt", "world", {
      mode: 0o600,
    });
    const upload = uploads.find((u) => u.path === "/tmp/in.txt");
    expect(upload?.body.toString()).toBe("world");
    const putCall = fetchMock.mock.calls.find(
      ([url, init]) => String(url).includes("/files") && init?.method === "PUT",
    );
    expect(String(putCall![0])).toContain("mode=0600");
  });

  it("startExec streams console output, discards the marker preamble, and resolves exit", async () => {
    execResponse = json({ stdout: "", stderr: "", exit_code: 0 });
    fileGet = (p) =>
      p.endsWith(".err") ? new Response("stderr text", { status: 200 }) : new Response(null, { status: 404 });

    const run = await digitalOceanMicroVmProvider.startExec("ca-sess-test", {
      argv: ["sh", "-c", "echo hi"],
      stdin: "prompt",
    });

    const ws = wsState.instances.at(-1)!;
    expect(ws.url).toContain("/console?rows=24&cols=80");
    expect(ws.opts.headers.Authorization).toBe("Bearer dop_v1_test");

    ws.emit("open");
    ws.emit("message", Buffer.from(JSON.stringify({ status: { state: "connected" } })), false);
    expect(ws.sent.some((b: Buffer) => b.toString().includes("stty -echo -opost"))).toBe(true);
    expect(ws.sent.some((b: Buffer) => b.toString().includes("exec sh "))).toBe(true);
    expect(ws.sent.some((b: Buffer) => b.toString().includes("/tmp/.agentstep-"))).toBe(true);

    const script = uploads.find((u) => u.path.endsWith(".sh"))!.body.toString("utf8");
    const marker = /__AGENTSTEP_[a-z0-9]+_START__/.exec(script)![0];

    ws.emit("message", Buffer.from(`noise\n${marker}\nhello`), true);
    const reader = run.stdout.getReader();
    const first = await reader.read();
    expect(Buffer.from(first.value!).toString()).toBe("hello");

    ws.emit("message", Buffer.from("world"), true);
    const second = await reader.read();
    expect(Buffer.from(second.value!).toString()).toBe("world");

    ws.emit("message", Buffer.from(JSON.stringify({ exit: { code: 7 } })), false);
    ws.emit("close", 1000, Buffer.alloc(0));

    await expect(run.exit).resolves.toEqual({ code: 7 });
    expect(ws.closed).toBe(true);
  });

  it("startExec kill closes the console and settles", async () => {
    execResponse = json({ stdout: "", stderr: "", exit_code: 0 });
    const run = await digitalOceanMicroVmProvider.startExec("ca-sess-test", {
      argv: ["sh", "-c", "sleep 30"],
    });
    const ws = wsState.instances.at(-1)!;
    ws.emit("open");
    ws.emit("message", Buffer.from(JSON.stringify({ status: { state: "connected" } })), false);

    await run.kill();
    expect(ws.closed).toBe(true);
    await expect(run.exit).resolves.toEqual({ code: 124 });
    expect(execBodies.some((body) => JSON.stringify(body).includes("kill -TERM"))).toBe(true);
  });
});
