// Tests for @orkestrate/agents (bun test): pure ACP + OpenTunnel core.
// (a) local ACP discovery + zero phone hardcoding
// (b) pairing + 5-strike lockout + inbound WS /join mock ACP peer
// (c) async taskId + tasks/cancel triggering ACP session/cancel
// (d) 3-hop trace guard + events cursor
import { afterAll, describe, expect, test } from "bun:test";
import { mkdirSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { basename, dirname, join } from "node:path";
import { createDaemon, loadConfigFile, loadOwnerToken, removeConfigPeer, type Daemon } from "../src/daemon";
import { createMcpHandler } from "../src/mcp";
import { AcpClient, HttpPullAcpTransport, StdioAcpTransport, getAcpClient, type AcpTransport } from "../src/acp";
import { createAcpServer, serveAcp } from "../src/adapter";
import { extractJsonPath, parseWrapArgs } from "../src/wrap";
import { parseBridgeArgs } from "../src/bridge";
import { verifyAcpClient, verifyTarget } from "../src/verify";

// All test artifacts (configs, scripts, marker files) live under one temp
// dir per file and are removed afterwards, so repeated runs don't
// accumulate files (some contain fixture tokens).
const TEST_TMP = join(
  process.env.TMPDIR ?? "/tmp",
  `agents-test-${Date.now()}-${Math.random().toString(36).slice(2)}`,
);
mkdirSync(TEST_TMP, { recursive: true });
afterAll(() => {
  try {
    rmSync(TEST_TMP, { recursive: true, force: true });
  } catch {}
});

function tmpPath(name: string): string {
  return join(TEST_TMP, name);
}

function tmpConfig(): string {
  return tmpPath(`cfg-${Date.now()}-${Math.random().toString(36).slice(2)}.json`);
}

function withToken(token?: string): Record<string, string> {
  return token ? { authorization: `Bearer ${token}` } : {};
}

async function post(d: Daemon, path: string, body: any, token?: string): Promise<{ status: number; json: any }> {
  const res = await d.handleFetch(
    new Request(`http://daemon${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", ...withToken(token) },
      body: JSON.stringify(body),
    }),
  );
  return { status: res.status, json: await res.json() };
}

async function get(d: Daemon, path: string, token?: string): Promise<{ status: number; json: any }> {
  const res = await d.handleFetch(new Request(`http://daemon${path}`, { headers: { ...withToken(token) } }));
  return { status: res.status, json: await res.json() };
}

async function waitFor(fn: () => Promise<boolean> | boolean, timeoutMs = 8000): Promise<void> {
  const t0 = Date.now();
  for (;;) {
    if (await fn()) return;
    if (Date.now() - t0 > timeoutMs) throw new Error("waitFor timeout");
    await new Promise((r) => setTimeout(r, 25));
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe("(a) local ACP discovery + zero phone hardcoding", () => {
  test("opencode/agy/fx discovered as ready; no phone peers or kinds", async () => {
    const d = createDaemon({
      autoDiscover: true,
      hasOpencode: true,
      hasAgy: true,
      hasFx: true,
      configPath: tmpConfig(),
    });
    const agents = await d.listAgents();
    const byId = Object.fromEntries(agents.map((a) => [a.id, a]));
    for (const id of ["opencode", "agy", "fx"]) {
      expect(byId[id]).toBeDefined();
      expect(byId[id].status).toBe("ready");
      expect(byId[id].kind).toBe("acp");
    }
    for (const a of agents) {
      expect(a.kind === ("phone" as any)).toBe(false);
      expect(a.id).not.toBe("phone");
    }
    expect(d.peers.has("phone")).toBe(false);
  });

  test("src + README contain zero phone hardcoding", async () => {
    const dir = fileURLToPath(new URL("../src/", import.meta.url));
    const files = ["daemon.ts", "index.ts", "acp.ts", "tunnel.ts", "mcp.ts", "adapter.ts", "wrap.ts", "bridge.ts", "verify.ts"];
    for (const f of files) {
      const text = await Bun.file(dir + f).text();
      expect(text).not.toMatch(/PHONE_SOCK/);
      expect(text).not.toMatch(/control\.sock/);
      expect(text).not.toMatch(/phoneCall/);
      expect(text).not.toMatch(/kind:\s*"phone"/);
    }
    const readme = await Bun.file(dir + "../README.md").text();
    expect(readme).not.toMatch(/PHONE_SOCK/);
    expect(readme).not.toMatch(/control\.sock/);
  });
});

describe("(b) pairing + 5-strike lockout + inbound WS /join", () => {
  test("5 wrong codes void the pending pairing", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-lock", configPath: tmpConfig() });
    const started = await post(d, "/pair/start", {}, "tok-lock");
    expect(started.status).toBe(200);
    const code: string = started.json.code;
    expect(code).toMatch(/^[0-9A-HJ-NP-TV-Z]{8}$/);
    expect(started.json.expiresAt).toBeGreaterThan(Date.now() + 9 * 60 * 1000);
    expect(typeof started.json.url).toBe("string");

    for (let i = 0; i < 5; i++) {
      const bad = await post(d, "/pair/WRONG-01", { id: "x" });
      expect(bad.status).toBe(404);
    }
    // The 5th strike voided the outstanding code.
    const after = await post(d, `/pair/${code}`, { id: "late" });
    expect(after.status).toBe(404);
    expect(String(after.json.error)).toMatch(/voided|unknown|expired/);
  });

  test("pair -> /join mock ACP peer: online -> ask -> offline on close", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-join", configPath: tmpConfig() });
    const started = await post(d, "/pair/start", {}, "tok-join");
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id: "field-agent" });
    expect(linked.status).toBe(200);
    const peerId: string = linked.json.peerId;
    const token: string = linked.json.token;
    expect(peerId).toBe("field-agent");
    expect(token).toMatch(/^[0-9a-f]{32}$/);
    const allowed = await post(d, "/allow", { id: peerId, agents: [peerId], allow: true }, "tok-join");
    expect(allowed.status).toBe(200);

    const server = d.serve(0);
    const port = server.port;
    try {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/join`, {
        headers: { authorization: `Bearer ${token}` },
      } as any);
      ws.onmessage = (ev) => {
        let m: any;
        try {
          m = JSON.parse(String((ev as MessageEvent).data));
        } catch {
          return;
        }
        if (m.id === undefined || m.id === null) return; // welcome / notifications
        if (m.method === "initialize") {
          ws.send(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { protocolVersion: 1 } }));
        } else if (m.method === "session/new") {
          ws.send(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { sessionId: "sess-join-1" } }));
        } else if (m.method === "session/prompt") {
          const sid = m.params?.sessionId ?? "sess-join-1";
          ws.send(
            JSON.stringify({
              jsonrpc: "2.0",
              method: "session/update",
              params: {
                sessionId: sid,
                update: { sessionUpdate: "agent_message_chunk", content: { text: "mock answer over ws" } },
              },
            }),
          );
          ws.send(JSON.stringify({ jsonrpc: "2.0", id: m.id, result: { stopReason: "end_turn" } }));
        } else {
          ws.send(JSON.stringify({ jsonrpc: "2.0", id: m.id, error: { code: -32601, message: "nope" } }));
        }
      };
      await new Promise<void>((resolve, reject) => {
        ws.onopen = () => {
          ws.send(JSON.stringify({ t: "hello", id: peerId, name: "mock-field" }));
          resolve();
        };
        ws.onerror = () => reject(new Error("ws open failed"));
      });

      await waitFor(async () => {
        const r = await get(d, "/agents", "tok-join");
        const a = (r.json.agents as any[]).find((x) => x.id === peerId);
        return a?.status === "online";
      });

      const asked = await post(d, "/ask", { to: peerId, prompt: "hello over ws", wait: true }, token);
      expect(asked.status).toBe(200);
      expect(asked.json.text).toBe("mock answer over ws");

      ws.close();
      await waitFor(async () => {
        const r = await get(d, "/agents", "tok-join");
        const a = (r.json.agents as any[]).find((x) => x.id === peerId);
        return a?.status === "offline";
      });
    } finally {
      server.stop();
    }
  });

  test("/join rejects bad bearer token at hello (4401)", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-guard", configPath: tmpConfig() });
    const server = d.serve(0);
    try {
      const port = server.port;
      // Headerless upgrade is allowed; auth is proven by hello.token.
      // A bad bearer header plus a bad hello token closes with 4401.
      const ws = new WebSocket(`ws://127.0.0.1:${port}/join`, {
        headers: { authorization: `Bearer wrong` },
      } as any);
      const code = await new Promise<number>((resolve) => {
        ws.onopen = () =>
          ws.send(JSON.stringify({ t: "hello", id: "intruder", name: "x", token: "deadbeef".repeat(8) }));
        ws.onclose = (ev) => resolve((ev as CloseEvent).code);
        ws.onerror = () => {};
        setTimeout(() => resolve(-1), 8000);
      });
      expect(code).toBe(4401);
      try {
        ws.close();
      } catch {}
    } finally {
      server.stop();
    }
  });
});

describe("(c) async taskId + tasks/cancel triggers ACP session/cancel", () => {
  /** In-memory ACP transport pair for tests (no sockets, no subprocesses). */
  class MemTransport implements AcpTransport {
    closed = false;
    peer: MemTransport | null = null;
    private listeners = new Set<(msg: any) => void>();
    send(msg: unknown): void {
      if (this.closed) throw new Error("closed");
      const p = this.peer;
      if (!p || p.closed) throw new Error("peer closed");
      const copy = JSON.parse(JSON.stringify(msg));
      queueMicrotask(() => {
        for (const cb of [...p.listeners]) {
          try {
            cb(copy);
          } catch {}
        }
      });
    }
    onMessage(cb: (msg: any) => void): () => void {
      this.listeners.add(cb);
      return () => {
        this.listeners.delete(cb);
      };
    }
    async close(): Promise<void> {
      this.closed = true;
      this.listeners.clear();
    }
  }

  test("wait:false returns taskId; cancel aborts and sends session/cancel", async () => {
    const [clientSide, serverSide] = [new MemTransport(), new MemTransport()];
    clientSide.peer = serverSide;
    serverSide.peer = clientSide;

    let cancelSeen = false;
    let promptSeen = false;
    let releaseMock!: () => void;
    const mockGate = new Promise<void>((r) => {
      releaseMock = r;
    });
    const safeSend = (msg: unknown) => {
      try {
        serverSide.send(msg);
      } catch {}
    };
    serverSide.onMessage(async (m: any) => {
      if (m.id === undefined || m.id === null) {
        if (m.method === "session/cancel") cancelSeen = true;
        return;
      }
      if (m.method === "initialize") {
        safeSend({ jsonrpc: "2.0", id: m.id, result: { protocolVersion: 1 } });
      } else if (m.method === "session/new") {
        safeSend({ jsonrpc: "2.0", id: m.id, result: { sessionId: "s-cancel-1" } });
      } else if (m.method === "session/prompt") {
        promptSeen = true;
        // Hold the reply until the test cancels: no fixed sleep that a
        // slow runner could outlast (reply-before-cancel would flip the
        // assertions below).
        await mockGate;
        safeSend({
          jsonrpc: "2.0",
          method: "session/update",
          params: {
            sessionId: "s-cancel-1",
            update: { sessionUpdate: "agent_message_chunk", content: { text: "too late" } },
          },
        });
        safeSend({ jsonrpc: "2.0", id: m.id, result: { stopReason: "end_turn" } });
      } else {
        safeSend({ jsonrpc: "2.0", id: m.id, error: { code: -32601, message: "nope" } });
      }
    });

    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-tasks",
      extraPeers: [{ id: "local", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_peer, prompt, o) => {
        const c = new AcpClient(clientSide);
        try {
          return await c.ask(prompt, { signal: o.signal, sessionId: o.sessionId });
        } finally {
          await c.close();
        }
      },
    });

    const started = await post(d, "/ask", { to: "local", prompt: "long job", wait: false }, "tok-tasks");
    expect(started.status).toBe(200);
    expect(typeof started.json.taskId).toBe("string");
    const taskId = started.json.taskId;

    const running = await get(d, `/tasks/${taskId}`, "tok-tasks");
    expect(running.json.task.status).toBe("running");

    // Wait until session/prompt is in-flight so a live session exists.
    await waitFor(() => promptSeen, 5000);
    expect(promptSeen).toBe(true);

    let cancelled: any;
    try {
      cancelled = await post(d, `/tasks/${taskId}/cancel`, {}, "tok-tasks");
    } finally {
      // Always release the mock so it cannot stay blocked on failure.
      releaseMock();
    }
    expect(cancelled.status).toBe(200);
    expect(cancelled.json.task.status).toBe("cancelled");

    await waitFor(() => cancelSeen, 5000);
    expect(cancelSeen).toBe(true);

    const listed = await get(d, "/tasks", "tok-tasks");
    expect(listed.json.tasks.find((t: any) => t.id === taskId)?.status).toBe("cancelled");
  });
});

describe("(d) 3-hop trace guard + events cursor", () => {
  function quickDaemon(): Daemon {
    return createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-trace",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } }],
      acpAsk: async (peer) => ({ text: `hello from ${peer.id}`, sessionId: "sess1" }),
    });
  }

  test("trace with >=3 hops is rejected (direct + HTTP)", async () => {
    const d = quickDaemon();
    const ok = await d.ask("opencode", "hi", { trace: [] });
    expect(ok.text).toBe("hello from opencode");
    expect(ok.trace).toEqual(["opencode"]);

    for (const trace of [["a", "b", "c"], ["a", "b", "c", "d"], ["x", "y", "z"]]) {
      let err: Error | null = null;
      try {
        await d.ask("opencode", "hi", { trace });
      } catch (e) {
        err = e as Error;
      }
      expect(err).not.toBeNull();
      expect(String(err?.message)).toMatch(/trace-depth/);
    }
    // 2 hops still allowed.
    const ok2 = await d.ask("opencode", "hi", { trace: ["cli", "tester"] });
    expect(ok2.text).toBe("hello from opencode");

    const http = await post(d, "/ask", { to: "opencode", prompt: "hi", trace: ["a", "b", "c"] }, "tok-trace");
    expect(http.status).toBe(400);
    expect(String(http.json.error)).toMatch(/trace-depth/);
  });

  test("events cursor returns only newer events", async () => {
    const d = quickDaemon();
    const health = await get(d, "/health");
    expect(health.json.ok).toBe(true);

    const base = await get(d, "/events", "tok-trace");
    const cursor = base.json.nextCursor;
    expect(Array.isArray(base.json.events)).toBe(true);

    await d.ask("opencode", "sync hello", { wait: true });

    const polled = await get(d, `/events?cursor=${cursor}&limit=100`, "tok-trace");
    expect(polled.json.events.length).toBeGreaterThan(0);
    expect(polled.json.nextCursor).toBeGreaterThan(cursor);
    expect(polled.json.events.every((e: any) => e.seq > cursor)).toBe(true);

    const after = await get(d, `/events?cursor=${polled.json.nextCursor}`, "tok-trace");
    expect(after.json.events.length).toBe(0);
    expect(after.json.nextCursor).toBe(polled.json.nextCursor);
  });
});

describe("(e) tool_call paragraph break", () => {
  class MemTransport implements AcpTransport {
    closed = false;
    peer: MemTransport | null = null;
    private listeners = new Set<(msg: any) => void>();
    send(msg: unknown): void {
      if (this.closed) throw new Error("closed");
      const p = this.peer;
      if (!p || p.closed) throw new Error("peer closed");
      const copy = JSON.parse(JSON.stringify(msg));
      queueMicrotask(() => {
        for (const cb of [...p.listeners]) {
          try {
            cb(copy);
          } catch {}
        }
      });
    }
    onMessage(cb: (msg: any) => void): () => void {
      this.listeners.add(cb);
      return () => {
        this.listeners.delete(cb);
      };
    }
    async close(): Promise<void> {
      this.closed = true;
      this.listeners.clear();
    }
  }

  test("tool_call after text inserts paragraph break between chunks", async () => {
    const [clientSide, serverSide] = [new MemTransport(), new MemTransport()];
    clientSide.peer = serverSide;
    serverSide.peer = clientSide;
    const safeSend = (msg: unknown) => {
      try {
        serverSide.send(msg);
      } catch {}
    };
    serverSide.onMessage((m: any) => {
      if (m.id === undefined || m.id === null) return;
      if (m.method === "initialize") {
        safeSend({ jsonrpc: "2.0", id: m.id, result: { protocolVersion: 1 } });
      } else if (m.method === "session/new") {
        safeSend({ jsonrpc: "2.0", id: m.id, result: { sessionId: "s-tool-1" } });
      } else if (m.method === "session/prompt") {
        const sid = m.params?.sessionId ?? "s-tool-1";
        safeSend({
          jsonrpc: "2.0",
          method: "session/update",
          params: {
            sessionId: sid,
            update: { sessionUpdate: "agent_message_chunk", content: { text: "First sentence." } },
          },
        });
        safeSend({
          jsonrpc: "2.0",
          method: "session/update",
          params: { sessionId: sid, update: { sessionUpdate: "tool_call", toolCallId: "t1" } },
        });
        safeSend({
          jsonrpc: "2.0",
          method: "session/update",
          params: {
            sessionId: sid,
            update: { sessionUpdate: "agent_message_chunk", content: { text: "Second sentence." } },
          },
        });
        safeSend({ jsonrpc: "2.0", id: m.id, result: { stopReason: "end_turn" } });
      } else {
        safeSend({ jsonrpc: "2.0", id: m.id, error: { code: -32601, message: "nope" } });
      }
    });

    const c = new AcpClient(clientSide);
    try {
      const ans = await c.ask("hi");
      expect(ans.text).toBe("First sentence.\n\nSecond sentence.");
    } finally {
      await c.close();
    }
  });
});

describe("(f) HTTP auth hardening: owner token, peer token, revoke", () => {
  test("unauthenticated sensitive routes -> 401; health + wrong pair code stay public", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-owner-401",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } }],
      acpAsk: async () => ({ text: "hi", sessionId: "s" }),
    });
    const unauth: Array<[string, string, any]> = [
      ["GET", "/agents", null],
      ["POST", "/ask", { to: "opencode", prompt: "hi" }],
      ["GET", "/tasks", null],
      ["GET", "/tasks/nope", null],
      ["POST", "/tasks/nope/cancel", {}],
      ["GET", "/events", null],
      ["GET", "/events/stream", null],
      ["POST", "/pair/start", {}],
      ["POST", "/revoke", { id: "x" }],
    ];
    for (const [method, path, body] of unauth) {
      const r = method === "GET" ? await get(d, path) : await post(d, path, body);
      expect(r.status).toBe(401);
      expect(r.json.error).toBe("unauthorized");
    }
    const bad = await get(d, "/agents", "wrong-token");
    expect(bad.status).toBe(401);
    expect(bad.json.error).toBe("unauthorized");

    const health = await get(d, "/health");
    expect(health.status).toBe(200);
    expect(health.json.ok).toBe(true);
    const wrong = await post(d, "/pair/NOPE1234", { id: "x" });
    expect(wrong.status).toBe(404);
  });

  test("owner /pair/start works; paired token is accepted on /agents and /ask", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-owner-pf",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } }],
      acpAsk: async (peer) => ({ text: `hello from ${peer.id}`, sessionId: "s" }),
    });
    const started = await post(d, "/pair/start", {}, "tok-owner-pf");
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id: "edge-full" });
    expect(linked.status).toBe(200);
    const peerTok: string = linked.json.token;
    expect(peerTok).toMatch(/^[0-9a-f]{32}$/);
    const agents = await get(d, "/agents", peerTok);
    expect(agents.status).toBe(200);
    // A fresh pairing may ask nothing until the owner allows it.
    const denied = await post(d, "/ask", { to: "opencode", prompt: "hi", wait: true }, peerTok);
    expect(denied.status).toBe(403);
    expect(denied.json.error).toBe("forbidden: edge-full may not ask opencode");
    const allowed = await post(d, "/allow", { id: "edge-full", agents: ["opencode"], allow: true }, "tok-owner-pf");
    expect(allowed.status).toBe(200);
    expect(allowed.json.allow).toEqual(["opencode"]);
    const asked = await post(d, "/ask", { to: "opencode", prompt: "hi", wait: true }, peerTok);
    expect(asked.status).toBe(200);
    expect(asked.json.text).toBe("hello from opencode");
  });

  test("peer token forbidden (403) on /pair/start and /revoke", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-owner-pp",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } }],
      acpAsk: async () => ({ text: "hi", sessionId: "s" }),
    });
    const started = await post(d, "/pair/start", {}, "tok-owner-pp");
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id: "edge-peer" });
    const peerTok: string = linked.json.token;
    const ps = await post(d, "/pair/start", {}, peerTok);
    expect(ps.status).toBe(403);
    const rev = await post(d, "/revoke", { id: "edge-peer" }, peerTok);
    expect(rev.status).toBe(403);
  });

  test("revoke kills token on HTTP + /join, closes socket, peer offline, config cleaned", async () => {
    const cfg = tmpConfig();
    const d = createDaemon({ autoDiscover: false, configPath: cfg, authToken: "tok-owner-r" });
    const started = await post(d, "/pair/start", {}, "tok-owner-r");
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id: "field-rev" });
    expect(linked.status).toBe(200);
    const peerTok: string = linked.json.token;

    const server = d.serve(0);
    const port = server.port;
    try {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/join`, {
        headers: { authorization: `Bearer ${peerTok}` },
      } as any);
      await new Promise<void>((resolve, reject) => {
        ws.onopen = () => {
          ws.send(JSON.stringify({ t: "hello", id: "field-rev", name: "rev-me" }));
          resolve();
        };
        ws.onerror = () => reject(new Error("ws open failed"));
      });
      await waitFor(async () => {
        const r = await get(d, "/agents", "tok-owner-r");
        return (r.json.agents as any[]).find((x) => x.id === "field-rev")?.status === "online";
      });

      const forbidden = await post(d, "/revoke", { id: "field-rev" }, peerTok);
      expect(forbidden.status).toBe(403);

      const revoked = await post(d, "/revoke", { id: "field-rev" }, "tok-owner-r");
      expect(revoked.status).toBe(200);
      expect(revoked.json.ok).toBe(true);
      expect(revoked.json.id).toBe("field-rev");

      const after = await get(d, "/agents", peerTok);
      expect(after.status).toBe(401);

      await waitFor(() => (ws as any).readyState >= 2, 5000);
      await waitFor(async () => {
        const r = await get(d, "/agents", "tok-owner-r");
        return (r.json.agents as any[]).find((x) => x.id === "field-rev")?.status === "offline";
      });

      const raw = JSON.parse(readFileSync(cfg, "utf8"));
      expect(((raw.paired ?? []) as any[]).find((p) => p.id === "field-rev")).toBeUndefined();

      const again = await post(d, "/revoke", { id: "field-rev" }, "tok-owner-r");
      expect(again.status).toBe(404);
      const unknown = await post(d, "/revoke", { id: "no-such-peer" }, "tok-owner-r");
      expect(unknown.status).toBe(404);

      // A revoked token fails hello auth: upgrade opens, hello closes with 4401.
      const ws2 = new WebSocket(`ws://127.0.0.1:${port}/join`, {
        headers: { authorization: `Bearer ${peerTok}` },
      } as any);
      const code2 = await new Promise<number>((resolve) => {
        ws2.onopen = () => ws2.send(JSON.stringify({ t: "hello", id: "field-rev", name: "rev-me", token: peerTok }));
        ws2.onclose = (ev) => resolve((ev as CloseEvent).code);
        ws2.onerror = () => {};
        setTimeout(() => resolve(-1), 8000);
      });
      expect(code2).toBe(4401);
      try {
        ws.close();
      } catch {}
      try {
        ws2.close();
      } catch {}
    } finally {
      server.stop();
    }
  });

  test("fresh daemon mints owner token, persists it, config file is 0600", async () => {
    const saved = process.env.AGENTS_TOKEN;
    delete process.env.AGENTS_TOKEN;
    try {
      const cfg = tmpConfig();
      createDaemon({ autoDiscover: false, configPath: cfg });
      const raw = JSON.parse(readFileSync(cfg, "utf8"));
      expect(typeof raw.serverToken).toBe("string");
      expect(raw.serverToken).toMatch(/^[0-9a-f]{32}$/);
      expect(loadOwnerToken(cfg)).toBe(raw.serverToken);
      expect(loadConfigFile(cfg).serverToken).toBe(raw.serverToken);
      expect(statSync(cfg).mode & 0o777).toBe(0o600);
    } finally {
      if (saved !== undefined) process.env.AGENTS_TOKEN = saved;
    }
  });

  test("no fail-open: fresh daemon rejects unauthenticated /agents", async () => {
    const saved = process.env.AGENTS_TOKEN;
    delete process.env.AGENTS_TOKEN;
    try {
      const d = createDaemon({ autoDiscover: false, configPath: tmpConfig() });
      const r = await get(d, "/agents");
      expect(r.status).toBe(401);
      expect(r.json.error).toBe("unauthorized");
    } finally {
      if (saved !== undefined) process.env.AGENTS_TOKEN = saved;
    }
  });
});

describe("(g) /join identity binding", () => {
  test("paired peer cannot join under another id or shadow a local agent", async () => {
    const d = createDaemon({
      autoDiscover: false,
      authToken: "tok-own",
      configPath: tmpConfig(),
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
    });
    const started = await post(d, "/pair/start", {}, "tok-own");
    const linked = await post(d, `/pair/${started.json.code}`, { id: "mallory" });
    const token: string = linked.json.token;
    const server = d.serve(0);
    try {
      const ws = new WebSocket(`ws://127.0.0.1:${server.port}/join`, {
        headers: { authorization: `Bearer ${token}` },
      } as any);
      const welcome = await new Promise<any>((resolve, reject) => {
        ws.onopen = () => ws.send(JSON.stringify({ t: "hello", id: "opencode" }));
        ws.onmessage = (ev) => resolve(JSON.parse(String((ev as MessageEvent).data)));
        ws.onerror = () => reject(new Error("ws failed"));
      });
      expect(welcome.id).toBe("mallory");
      const p = d.peers.get("opencode")!;
      expect(p.inbound).toBeFalsy();
      ws.close();
    } finally {
      server.stop();
    }
  });
});

describe("(h) per-peer allowlist", () => {
  function allowDaemon() {
    return createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-allow",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } }],
      acpAsk: async (peer) => ({ text: `hello from ${peer.id}`, sessionId: "s" }),
    });
  }

  async function pairPeer(d: Daemon, id: string): Promise<string> {
    const started = await post(d, "/pair/start", {}, "tok-allow");
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id });
    expect(linked.status).toBe(200);
    return linked.json.token;
  }

  test("fresh peer may ask nothing; allow/deny flips access with exact 403", async () => {
    const d = allowDaemon();
    const tok = await pairPeer(d, "edge-a");
    const denied = await post(d, "/ask", { to: "opencode", prompt: "hi" }, tok);
    expect(denied.status).toBe(403);
    expect(denied.json.error).toBe("forbidden: edge-a may not ask opencode");

    const allowed = await post(d, "/allow", { id: "edge-a", agents: ["opencode"], allow: true }, "tok-allow");
    expect(allowed.status).toBe(200);
    expect(allowed.json.allow).toEqual(["opencode"]);
    const ok = await post(d, "/ask", { to: "opencode", prompt: "hi" }, tok);
    expect(ok.status).toBe(200);

    const deniedAgain = await post(
      d,
      "/allow",
      { id: "edge-a", agents: ["opencode"], allow: false },
      "tok-allow",
    );
    expect(deniedAgain.status).toBe(200);
    expect(deniedAgain.json.allow).toEqual([]);
    const gone = await post(d, "/ask", { to: "opencode", prompt: "hi" }, tok);
    expect(gone.status).toBe(403);
  });

  test("POST /allow is owner-only; validates input; persists to config", async () => {
    const cfg = tmpConfig();
    const d = createDaemon({
      autoDiscover: false,
      configPath: cfg,
      authToken: "tok-allow-2",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
    });
    const started = await post(d, "/pair/start", {}, "tok-allow-2");
    const linked = await post(d, `/pair/${started.json.code}`, { id: "edge-b" });
    const tok: string = linked.json.token;

    const noAuth = await post(d, "/allow", { id: "edge-b", agents: ["opencode"], allow: true });
    expect(noAuth.status).toBe(401);
    const peerAuth = await post(d, "/allow", { id: "edge-b", agents: ["opencode"], allow: true }, tok);
    expect(peerAuth.status).toBe(403);
    const badBody = await post(d, "/allow", { id: "edge-b", agents: "opencode" }, "tok-allow-2");
    expect(badBody.status).toBe(400);
    const unknown = await post(d, "/allow", { id: "nope", agents: ["opencode"], allow: true }, "tok-allow-2");
    expect(unknown.status).toBe(404);

    await post(d, "/allow", { id: "edge-b", agents: ["opencode", "agy"], allow: true }, "tok-allow-2");
    const raw = JSON.parse(readFileSync(cfg, "utf8"));
    expect(raw.paired.find((p: any) => p.id === "edge-b")?.allow).toEqual(["agy", "opencode"]);

    // Owner roster shows allows; peers do not see the paired array.
    const ownerAgents = await get(d, "/agents", "tok-allow-2");
    expect(ownerAgents.json.paired).toEqual([{ id: "edge-b", allow: ["agy", "opencode"] }]);
    const peerAgents = await get(d, "/agents", tok);
    expect(peerAgents.status).toBe(200);
    expect(peerAgents.json.paired).toBeUndefined();
  });

  test("/acp WS upgrade honors the allow list", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-allow-3",
      extraPeers: [{ id: "t-agent", kind: "acp", acp: { command: "true", args: [] } }],
    });
    const started = await post(d, "/pair/start", {}, "tok-allow-3");
    const linked = await post(d, `/pair/${started.json.code}`, { id: "edge-c" });
    const tok: string = linked.json.token;

    const server = d.serve(0);
    const opens = (token: string, agent: string, ms = 2000): Promise<boolean> =>
      new Promise((resolve) => {
        const ws = new WebSocket(`ws://127.0.0.1:${server.port}/acp?agent=${agent}`, {
          headers: { authorization: `Bearer ${token}` },
        } as any);
        const timer = setTimeout(() => {
          try {
            ws.close();
          } catch {}
          resolve(false);
        }, ms);
        ws.onopen = () => {
          clearTimeout(timer);
          try {
            ws.close();
          } catch {}
          resolve(true);
        };
        ws.onerror = () => {};
      });

    try {
      expect(await opens(tok, "t-agent")).toBe(false);
      expect(await opens("tok-allow-3", "t-agent")).toBe(true);
      await post(d, "/allow", { id: "edge-c", agents: ["t-agent"], allow: true }, "tok-allow-3");
      expect(await opens(tok, "t-agent")).toBe(true);
    } finally {
      server.stop();
    }
  });
});

describe("(i) caller scoping: tasks, events, sessions", () => {
  test("peers see only their own tasks/events; sessions are caller-bound", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-scope",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (peer, _prompt, o) => ({ text: `hi from ${peer.id}`, sessionId: o.sessionId ?? `sess-${peer.id}` }),
    });
    const mk = async (id: string) => {
      const started = await post(d, "/pair/start", {}, "tok-scope");
      const linked = await post(d, `/pair/${started.json.code}`, { id });
      return linked.json.token as string;
    };
    const tokA = await mk("peer-a");
    const tokB = await mk("peer-b");
    await post(d, "/allow", { id: "peer-a", agents: ["opencode"], allow: true }, "tok-scope");
    await post(d, "/allow", { id: "peer-b", agents: ["opencode"], allow: true }, "tok-scope");

    const asked = await post(d, "/ask", { to: "opencode", prompt: "hello", wait: true }, tokA);
    expect(asked.status).toBe(200);
    const taskIdA: string = asked.json.taskId;
    const sessA: string = asked.json.sessionId;
    expect(typeof sessA).toBe("string");

    // Tasks: owner sees all, A sees its own, B sees none of A's.
    expect((await get(d, "/tasks", "tok-scope")).json.tasks.map((t: any) => t.id)).toContain(taskIdA);
    expect((await get(d, "/tasks", tokA)).json.tasks.map((t: any) => t.id)).toEqual([taskIdA]);
    expect((await get(d, "/tasks", tokB)).json.tasks).toEqual([]);
    const callerField = (await get(d, "/tasks", "tok-scope")).json.tasks.find((t: any) => t.id === taskIdA);
    expect(callerField.caller).toBe("peer-a");
    expect((await get(d, `/tasks/${taskIdA}`, tokB)).status).toBe(404);
    expect((await get(d, `/tasks/${taskIdA}`, tokA)).status).toBe(200);
    expect((await post(d, `/tasks/${taskIdA}/cancel`, {}, tokB)).status).toBe(404);

    // Events: B sees its own pair.completed, but none of A's task events.
    const evB = await get(d, "/events", tokB);
    expect(evB.status).toBe(200);
    expect(evB.json.events.every((e: any) => e.taskId !== taskIdA)).toBe(true);
    expect(evB.json.events.some((e: any) => e.type === "pair.completed" && e.peerId === "peer-b")).toBe(
      true,
    );
    const evA = await get(d, "/events", tokA);
    expect(evA.json.events.some((e: any) => e.taskId === taskIdA)).toBe(true);

    // Sessions: another non-owner caller is rejected; same caller and owner pass.
    const cross = await post(d, "/ask", { to: "opencode", prompt: "hi", sessionId: sessA }, tokB);
    expect(cross.status).toBe(403);
    expect(String(cross.json.error)).toMatch(/forbidden/);
    const same = await post(d, "/ask", { to: "opencode", prompt: "hi", sessionId: sessA }, tokA);
    expect(same.status).toBe(200);
    const owner = await post(d, "/ask", { to: "opencode", prompt: "hi", sessionId: sessA }, "tok-scope");
    expect(owner.status).toBe(200);
  });
});

describe("(j) header-only bearer tokens", () => {
  test("?token= query param is rejected with 401", async () => {
    const d = createDaemon({ autoDiscover: false, configPath: tmpConfig(), authToken: "tok-hdr" });
    const viaQuery = await d.handleFetch(new Request(`http://daemon/agents?token=tok-hdr`));
    expect(viaQuery.status).toBe(401);
    expect((await viaQuery.json()).error).toBe("unauthorized");
    const askQuery = await d.handleFetch(
      new Request(`http://daemon/ask?token=tok-hdr`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ to: "x", prompt: "hi" }),
      }),
    );
    expect(askQuery.status).toBe(401);
    const viaHeader = await get(d, "/agents", "tok-hdr");
    expect(viaHeader.status).toBe(200);
  });
});

describe("(k) dead ACP process fails fast", () => {
  test("ask rejects within 2s and the pooled client is discarded", async () => {
    const c1 = getAcpClient("sh", ["-c", "exit 1"]);
    const res = await Promise.race([
      c1.ask("hi").then(
        () => "resolved" as const,
        (e) => e as Error,
      ),
      sleep(2000).then(() => "timeout" as const),
    ]);
    expect(res).not.toBe("timeout");
    expect(res).not.toBe("resolved");
    expect(String((res as Error)?.message)).toMatch(/exited|closed|initialize failed/);
    expect(c1.closed).toBe(true);
    // Next lookup must create a fresh client, not return the dead one.
    const c2 = getAcpClient("sh", ["-c", "exit 1"]);
    expect(c2).not.toBe(c1);
    expect(c2.closed).toBe(false);
    await c2.close().catch(() => {});
  });
});

describe("(l) task history bounds", () => {
  test("finished tasks older than 1h are evicted on insert", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-bound",
      extraPeers: [{ id: "fast", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "x", sessionId: "s" }),
    });
    for (let i = 0; i < 3; i++) {
      const r = await post(d, "/ask", { to: "fast", prompt: "hi" }, "tok-bound");
      expect(r.status).toBe(200);
    }
    for (const t of d.tasks.values()) t.updatedAt = Date.now() - 2 * 3600_000;
    const r = await post(d, "/ask", { to: "fast", prompt: "hi" }, "tok-bound");
    expect(r.status).toBe(200);
    const listed = await get(d, "/tasks", "tok-bound");
    expect(listed.json.tasks.length).toBe(1);
  });

  test("finished tasks cap at 500 oldest-first; running tasks are kept", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-cap",
      extraPeers: [
        { id: "fast", kind: "acp", acp: { command: "true", args: [] } },
        { id: "slow", kind: "acp", acp: { command: "true", args: [] } },
      ],
      acpAsk: async (peer) => {
        if (peer.id === "slow") await gate;
        return { text: "x", sessionId: "s" };
      },
    });
    const running = await post(d, "/ask", { to: "slow", prompt: "bg", wait: false }, "tok-cap");
    expect(running.status).toBe(200);
    const runningId: string = running.json.taskId;
    const finishedIds: string[] = [];
    for (let i = 0; i < 505; i++) {
      const r = await post(d, "/ask", { to: "fast", prompt: `job ${i}` }, "tok-cap");
      expect(r.status).toBe(200);
      finishedIds.push(r.json.taskId as string);
    }
    const listed = await get(d, "/tasks", "tok-cap");
    const tasks = listed.json.tasks as any[];
    expect(tasks.filter((t) => t.status === "running").map((t) => t.id)).toEqual([runningId]);
    const kept = new Set(tasks.map((t) => t.id));
    // Oldest-first eviction: the newest 500 finished tasks survive, the
    // oldest five are gone (not merely "at most 500 remain").
    for (const id of finishedIds.slice(-500)) expect(kept.has(id)).toBe(true);
    for (const id of finishedIds.slice(0, 5)) expect(kept.has(id)).toBe(false);
    expect(tasks.filter((t) => t.status !== "running").length).toBeLessThanOrEqual(500);
    expect(tasks.length).toBeLessThanOrEqual(501);
    release();
    await waitFor(async () => {
      const cur = await get(d, `/tasks/${runningId}`, "tok-cap");
      return cur.json.task.status === "done";
    });
  });
});

describe("(m) corrupt config", () => {
  test("createDaemon throws without minting; loadOwnerToken returns empty", async () => {
    // Isolate from AGENTS_TOKEN: loadOwnerToken prefers env over the file.
    const saved = process.env.AGENTS_TOKEN;
    delete process.env.AGENTS_TOKEN;
    try {
      const cfg = tmpConfig();
      writeFileSync(cfg, "not json{{{");
      expect(() => createDaemon({ autoDiscover: false, configPath: cfg })).toThrow(/not valid JSON/);
      expect(readFileSync(cfg, "utf8")).toBe("not json{{{");
      expect(loadOwnerToken(cfg)).toBe("");
    } finally {
      if (saved === undefined) delete process.env.AGENTS_TOKEN;
      else process.env.AGENTS_TOKEN = saved;
    }
  });
});

describe("(n) atomic config writes", () => {
  test("no leftover tmp files after pairing/allow/ask", async () => {
    const cfg = tmpConfig();
    const d = createDaemon({
      autoDiscover: false,
      configPath: cfg,
      authToken: "tok-atom",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "x", sessionId: "s" }),
    });
    const started = await post(d, "/pair/start", {}, "tok-atom");
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id: "edge-tmp" });
    expect(linked.status).toBe(200);
    expect(typeof linked.json.token).toBe("string");
    const allowed = await post(d, "/allow", { id: "edge-tmp", agents: ["opencode"], allow: true }, "tok-atom");
    expect(allowed.status).toBe(200);
    const asked = await post(d, "/ask", { to: "opencode", prompt: "hi" }, linked.json.token);
    expect(asked.status).toBe(200);
    // Atomic writes stage next to the config file, so scan its directory.
    const leftovers = readdirSync(dirname(cfg)).filter((f) => f.startsWith(basename(cfg) + ".tmp-"));
    expect(leftovers).toEqual([]);
  });
});

describe("(o) request limits", () => {
  test("oversize prompt -> 400, oversize body -> 413, trace is capped", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-lim",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "x", sessionId: "s" }),
    });
    const bigPrompt = await post(d, "/ask", { to: "opencode", prompt: "x".repeat(200_001) }, "tok-lim");
    expect(bigPrompt.status).toBe(400);
    const bigBody = await post(d, "/ask", { to: "opencode", prompt: "y".repeat(1_100_000) }, "tok-lim");
    expect(bigBody.status).toBe(413);
    const longTrace = await post(
      d,
      "/ask",
      { to: "opencode", prompt: "hi", trace: ["a".repeat(100), "b".repeat(100), "c".repeat(100)] },
      "tok-lim",
    );
    expect(longTrace.status).toBe(400);
    expect(String(longTrace.json.error)).toMatch(/trace-depth/);
    expect(String(longTrace.json.error).length).toBeLessThan(500);
    const shortTrace = await post(
      d,
      "/ask",
      { to: "opencode", prompt: "hi", trace: ["x".repeat(100), "y"] },
      "tok-lim",
    );
    expect(shortTrace.status).toBe(200);
  });
});

describe("(p) MCP surface: 4 sharp tools", () => {
  interface McpTaskRecord {
    id: string;
    to: string;
    status: string;
    text?: string;
  }
  function mcpWith(
    routes: Record<string, (body: any, signal?: AbortSignal) => any>,
    tasks: Record<string, McpTaskRecord> = {},
  ) {
    return createMcpHandler({
      transport: async (path, init) => {
        const body = init?.body ? JSON.parse(String((init as any).body)) : {};
        for (const [prefix, fn] of Object.entries(routes)) {
          if (path === prefix || path.startsWith(prefix + "?")) return fn(body, init?.signal ?? undefined);
        }
        const m = path.match(/^\/tasks\/([^/]+)$/);
        if (m) {
          const t = tasks[decodeURIComponent(m[1])];
          if (!t) throw new Error(`unknown task: ${m[1]}`);
          return { task: t };
        }
        throw new Error(`unexpected path: ${path}`);
      },
    });
  }

  function stdRoutes(over: Record<string, (body: any) => any> = {}) {
    return {
      routes: {
        "/agents": () => ({ agents: [{ id: "a", status: "ready", description: "demo", capabilities: ["chat"] }] }),
        "/agents/a": () => ({
          agent: { id: "a", status: "ready", description: "demo", agentCapabilities: { chat: {} }, authMethods: [], configOptions: {} },
        }),
        "/sessions/new": (b: any) => ({ sessionId: "s-new-1" }),
        "/sessions/list": () => ({ sessions: [{ sessionId: "s-new-1" }] }),
        "/sessions/load": () => ({ sessionId: "s-new-1", messages: [{ role: "user" }], totalMessages: 1 }),
        "/ask": (b: any) => {
          if (b.prompt === "need-input") return { status: "needs_input", taskId: "t_ni", pendingInput: { kind: "permission" } };
          if (b.wait === false) return { taskId: "t_bg", trace: ["a"] };
          return { text: "hello", sessionId: "s1", taskId: "t_sync", toolCalls: [{ title: "read", kind: "tool_call", status: "ok" }] };
        },
        "/tasks/wait": (b: any) => ({ tasks: (b.taskIds as string[]).map((id) => ({ id, status: "done", text: "t" })) }),
        ...over,
      },
      tasks: {
        t_run: { id: "t_run", to: "a", status: "running" },
        t_done: { id: "t_done", to: "a", status: "done", text: "hello" },
      } as Record<string, McpTaskRecord>,
    };
  }
  const mcpStd = () => {
    const { routes, tasks } = stdRoutes();
    return mcpWith(routes, tasks);
  };
  const mcpStdOver = (over: Record<string, (body: any) => any>) => {
    const { routes, tasks } = stdRoutes(over);
    return mcpWith(routes, tasks);
  };

  test("initialize advertises only tools; tools/list has exactly 4 tools with readOnlyHint", async () => {
    const h = mcpStd();
    const init = await h.dispatch("initialize", { clientInfo: { name: "tester" } });
    expect(init.capabilities).toEqual({ tools: {} });
    const listed: any = await h.dispatch("tools/list", {});
    expect(listed.tools.map((t: any) => t.name).sort()).toEqual(["agents_list", "agents_send", "agents_session", "agents_task"]);
    const list = listed.tools.find((t: any) => t.name === "agents_list");
    expect(list.annotations).toMatchObject({ readOnlyHint: true });
  });

  test("removed tasks/* and events/* methods return -32601", async () => {
    const h = mcpStd();
    for (const m of [
      "tasks/list",
      "tasks/get",
      "tasks/result",
      "tasks/cancel",
      "events/list",
      "events/poll",
      "events/stream",
      "io.modelcontextprotocol/tasks/list",
      "io.modelcontextprotocol/events/list",
    ]) {
      await expect(h.dispatch(m, {})).rejects.toMatchObject({ code: -32601 });
    }
  });

  test("agents_list roster + drill-down with sessions", async () => {
    const h = mcpStd();
    const r: any = await h.dispatch("tools/call", { name: "agents_list", arguments: {} });
    expect(JSON.parse(r.content[0].text).agents[0].id).toBe("a");
    const d: any = await h.dispatch("tools/call", { name: "agents_list", arguments: { agent: "a", sessions: true } });
    const agent = JSON.parse(d.content[0].text);
    expect(agent.id).toBe("a");
    expect(agent.sessions).toBeDefined();
  });

  test("agents_session new/load + validation", async () => {
    const h = mcpStd();
    const n: any = await h.dispatch("tools/call", { name: "agents_session", arguments: { agent: "a", action: "new" } });
    expect(JSON.parse(n.content[0].text).sessionId).toBe("s-new-1");
    const l: any = await h.dispatch("tools/call", {
      name: "agents_session",
      arguments: { agent: "a", action: "load", sessionId: "s-new-1", tail: 20 },
    });
    expect(JSON.parse(l.content[0].text).totalMessages).toBe(1);
    await expect(h.dispatch("tools/call", { name: "agents_session", arguments: { agent: "a" } })).rejects.toMatchObject({
      code: -32602,
    });
    await expect(
      h.dispatch("tools/call", { name: "agents_session", arguments: { agent: "a", action: "explode" } }),
    ).rejects.toMatchObject({ code: -32602 });
  });

  test("agents_send sync/async/needs_input/taskId-check + image blocks", async () => {
    const h = mcpStdOver({
        "/ask": (b: any) => {
          if (b.wait === false) return { taskId: "t_bg", trace: ["a"] };
          return { text: "hi", sessionId: "s1", taskId: "t_sync", images: [{ data: "aGk=", mimeType: "image/png" }] };
        },
    });
    const sync: any = await h.dispatch("tools/call", {
      name: "agents_send",
      arguments: { to: "a", prompt: "hi" },
    });
    expect(sync.content[0].type).toBe("image");
    expect(sync.content[1].text).toContain("hi");
    const bg: any = await h.dispatch("tools/call", {
      name: "agents_send",
      arguments: { to: "a", prompt: "long", wait: false },
    });
    const bgText = bg.content.map((c: any) => c.text ?? "").join("\n");
    expect(bgText).toContain("t_bg");
    expect(bgText).toContain("agents_task");
    const check: any = await h.dispatch("tools/call", { name: "agents_send", arguments: { taskId: "t_done" } });
    expect(JSON.parse(check.content[0].text).status).toBe("done");
    await expect(h.dispatch("tools/call", { name: "agents_send", arguments: {} })).rejects.toMatchObject({
      code: -32602,
    });
  });

  test("agents_send surfaces needs_input with respond hint", async () => {
    const h = mcpStd();
    const r: any = await h.dispatch("tools/call", { name: "agents_send", arguments: { to: "a", prompt: "need-input" } });
    const rText = r.content.map((c: any) => c.text ?? "").join("\n");
    expect(rText).toContain("needs_input");
    expect(rText).toContain("agents_task");
  });

  test("agents_task check/wait/respond/cancel", async () => {
    const seen: string[] = [];
    const h = mcpStdOver({
        "/tasks/t_run/cancel": () => {
          seen.push("cancel");
          return { task: { id: "t_run", status: "cancelled" } };
        },
        "/tasks/t_ni/respond": () => {
          seen.push("respond");
          return { task: { id: "t_ni", status: "done", text: "go" } };
        },
    });
    const check: any = await h.dispatch("tools/call", { name: "agents_task", arguments: { taskId: "t_run" } });
    expect(JSON.parse(check.content[0].text).status).toBe("running");
    const waited: any = await h.dispatch("tools/call", {
      name: "agents_task",
      arguments: { taskIds: ["t_run", "t_done"], wait: "any", timeoutMs: 100 },
    });
    expect(JSON.parse(waited.content[0].text).tasks.length).toBe(2);
    const resp: any = await h.dispatch("tools/call", {
      name: "agents_task",
      arguments: { taskId: "t_ni", respond: "go" },
    });
    expect(JSON.parse(resp.content[0].text).status).toBe("done");
    const canc: any = await h.dispatch("tools/call", {
      name: "agents_task",
      arguments: { taskId: "t_run", cancel: true },
    });
    expect(JSON.parse(canc.content[0].text).status).toBe("cancelled");
    expect(seen).toEqual(["respond", "cancel"]);
    await expect(h.dispatch("tools/call", { name: "agents_task", arguments: {} })).rejects.toMatchObject({
      code: -32602,
    });
  });

  test("notifications/progress is accepted; cancelled aborts inflight", async () => {
    const h = mcpStd();
    expect(await h.dispatch("notifications/progress", {})).toBeNull();
    // Cancelling an unknown id is a no-op.
    expect(await h.dispatch("notifications/cancelled", { requestId: "nope" })).toBeNull();
  });

  test("notifications/cancelled rejects a known in-flight request with -32800", async () => {
    let releaseWait!: () => void;
    const waitGate = new Promise<void>((r) => {
      releaseWait = r;
    });
    const h = mcpWith({
      "/tasks/wait": async (_body, signal) => {
        await new Promise<void>((resolve, reject) => {
          if (signal?.aborted) {
            reject(new DOMException("Aborted", "AbortError"));
            return;
          }
          const onAbort = () => reject(new DOMException("Aborted", "AbortError"));
          signal?.addEventListener("abort", onAbort, { once: true });
          waitGate.then(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
          });
        });
        return { tasks: [] };
      },
    });
    try {
      const pending = h.dispatch(
        "tools/call",
        { name: "agents_task", arguments: { taskIds: ["t1"], wait: "any" } },
        4242,
      );
      await waitFor(() => h.inflight.has(4242));
      await h.dispatch("notifications/cancelled", { requestId: 4242 });
      await expect(pending).rejects.toMatchObject({ code: -32800 });
      expect(h.inflight.has(4242)).toBe(false);
    } finally {
      releaseWait();
    }
  });
});

describe("(q) trace inheritance for paired peers", () => {
  async function pairPhone(d: Daemon, ownerTok: string, allowTok = ownerTok): Promise<string> {
    const started = await post(d, "/pair/start", {}, ownerTok);
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id: "phone" });
    expect(linked.status).toBe(200);
    expect(linked.json.peerId).toBe("phone");
    const allow = await post(d, "/allow", { id: "phone", agents: ["opencode"], allow: true }, allowTok);
    expect(allow.status).toBe(200);
    return linked.json.token as string;
  }

  test("phone inherits most-recent running inbound trace; nested ask exceeds MAX_TRACE_HOPS", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-inherit",
      extraPeers: [
        { id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } },
        { id: "phone", kind: "acp", acp: { command: "true", args: [] } },
      ],
      acpAsk: async (peer) => {
        if (peer.id === "phone") {
          await gate;
          return { text: "phone-answer", sessionId: "s-phone" };
        }
        return { text: `hello from ${peer.id}`, sessionId: "s" };
      },
    });
    const phoneTok = await pairPhone(d, "tok-inherit");

    try {
      // Owner asks phone (long-running). Outgoing trace is ["opencode","phone"].
      const t1 = await post(d, "/ask", { to: "phone", prompt: "go", wait: false, trace: ["opencode"] }, "tok-inherit");
      expect(t1.status).toBe(200);
      expect(t1.json.trace).toEqual(["opencode", "phone"]);
      const t1Id: string = t1.json.taskId;
      await waitFor(async () => {
        const cur = await get(d, `/tasks/${t1Id}`, "tok-inherit");
        return cur.json.task.status === "running";
      });

      // A second, newer running task to phone wins inheritance.
      const t1b = await post(d, "/ask", { to: "phone", prompt: "go again", wait: false, trace: ["b"] }, "tok-inherit");
      expect(t1b.status).toBe(200);
      expect(t1b.json.trace).toEqual(["b", "phone"]);

      // While both run, phone asks opencode with an empty caller trace.
      // Inheritance prepends the most recent inbound trace (["b","phone"]).
      const t2 = await post(d, "/ask", { to: "opencode", prompt: "help", wait: true }, phoneTok);
      expect(t2.status).toBe(200);
      expect(t2.json.trace).toEqual(["b", "phone", "opencode"]);
      const rec = await get(d, `/tasks/${t2.json.taskId}`, phoneTok);
      expect(rec.json.task.trace).toEqual(["b", "phone", "opencode"]);
      expect(rec.json.task.caller).toBe("phone");

      // A further nested hop no longer fits: inherited (2) + caller (1) = 3.
      const t3 = await post(d, "/ask", { to: "opencode", prompt: "deeper", wait: true, trace: ["x"] }, phoneTok);
      expect(t3.status).toBe(400);
      expect(String(t3.json.error)).toMatch(/trace-depth-exceeded/);
      expect(String(t3.json.error).length).toBeLessThan(500);

      // Long caller entries are capped before they are echoed.
      const t4 = await post(
        d,
        "/ask",
        { to: "opencode", prompt: "deep", wait: true, trace: ["y".repeat(100)] },
        phoneTok,
      );
      expect(t4.status).toBe(400);
      expect(String(t4.json.error)).toMatch(/trace-depth-exceeded/);
      expect(String(t4.json.error).length).toBeLessThan(500);
    } finally {
      release();
    }
  });

  test("no running inbound task -> unchanged trace; owner never inherits", async () => {
    let releaseBg!: () => void;
    const bgGate = new Promise<void>((r) => {
      releaseBg = r;
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-inherit-2",
      extraPeers: [
        { id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } },
        { id: "phone", kind: "acp", acp: { command: "true", args: [] } },
      ],
      acpAsk: async (peer, prompt) => {
        // Hold the background turn open so the owner check below really
        // runs against a live turn.
        if (String(prompt) === "bg") await bgGate;
        return { text: `hello from ${peer.id}`, sessionId: "s" };
      },
    });
    const phoneTok = await pairPhone(d, "tok-inherit-2");

    // No task addressed to phone is running: caller trace passes through.
    const direct = await post(d, "/ask", { to: "opencode", prompt: "hi", wait: true, trace: ["a"] }, phoneTok);
    expect(direct.status).toBe(200);
    expect(direct.json.trace).toEqual(["a", "opencode"]);

    // A finished inbound task does not trigger inheritance either.
    const done = await post(
      d,
      "/ask",
      { to: "phone", prompt: "quick", wait: true, trace: ["opencode"] },
      "tok-inherit-2",
    );
    expect(done.status).toBe(200);
    expect(done.json.trace).toEqual(["opencode", "phone"]);
    await waitFor(async () => {
      const cur = await get(d, `/tasks/${done.json.taskId}`, "tok-inherit-2");
      return cur.json.task.status === "done";
    });
    const after = await post(d, "/ask", { to: "opencode", prompt: "hi again", wait: true }, phoneTok);
    expect(after.status).toBe(200);
    expect(after.json.trace).toEqual(["opencode"]);

    // Owner never inherits, even with a running task addressed to phone.
    const bg = await post(d, "/ask", { to: "phone", prompt: "bg", wait: false, trace: ["opencode"] }, "tok-inherit-2");
    expect(bg.status).toBe(200);
    try {
      const ownerAsk = await post(
        d,
        "/ask",
        { to: "opencode", prompt: "owner hi", wait: true, trace: ["a", "b"] },
        "tok-inherit-2",
      );
      expect(ownerAsk.status).toBe(200);
      // No inherited ["opencode","phone",...] prefix: just caller trace + target.
      expect(ownerAsk.json.trace).toEqual(["a", "b", "opencode"]);
    } finally {
      releaseBg();
      await post(d, `/tasks/${bg.json.taskId}/cancel`, {}, "tok-inherit-2");
    }
  });

  test("owner inherits by name: opencode -> phone -> opencode -> phone hits the hop limit", async () => {
    let releasePhone!: () => void;
    const phoneGate = new Promise<void>((r) => {
      releasePhone = r;
    });
    let releaseOpencode!: () => void;
    const opencodeGate = new Promise<void>((r) => {
      releaseOpencode = r;
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-inherit-owner",
      extraPeers: [
        { id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } },
        { id: "phone", kind: "acp", acp: { command: "true", args: [] } },
      ],
      acpAsk: async (peer) => {
        if (peer.id === "phone") await phoneGate;
        else await opencodeGate;
        return { text: `hello from ${peer.id}`, sessionId: "s" };
      },
    });
    const phoneTok = await pairPhone(d, "tok-inherit-owner");

    // Owner asks phone (long-running). Outgoing trace is ["phone"].
    const t1 = await post(d, "/ask", { to: "phone", prompt: "go", wait: false }, "tok-inherit-owner");
    expect(t1.status).toBe(200);
    expect(t1.json.trace).toEqual(["phone"]);
    await waitFor(async () => {
      const cur = await get(d, `/tasks/${t1.json.taskId}`, "tok-inherit-owner");
      return cur.json.task.status === "running";
    });

    // While that runs, phone asks opencode. Inherits ["phone"], outgoing is ["phone","opencode"].
    const t2 = await post(d, "/ask", { to: "opencode", prompt: "help", wait: false }, phoneTok);
    expect(t2.status).toBe(200);
    expect(t2.json.trace).toEqual(["phone", "opencode"]);
    await waitFor(async () => {
      const cur = await get(d, `/tasks/${t2.json.taskId}`, "tok-inherit-owner");
      return cur.json.task.status === "running";
    });

    try {
      // While THAT runs, an owner call with from "opencode" asking phone
      // inherits ["phone","opencode"] + ["opencode"] = 3 hops -> rejected.
      const t3 = await post(
        d,
        "/ask",
        { to: "phone", prompt: "loop", wait: true, from: "opencode", trace: ["opencode"] },
        "tok-inherit-owner",
      );
      expect(t3.status).toBe(400);
      expect(String(t3.json.error)).toMatch(/trace-depth-exceeded/);

      // Same shape but via first trace entry (no `from`).
      const t3b = await post(
        d,
        "/ask",
        { to: "phone", prompt: "loop", wait: true, trace: ["opencode"] },
        "tok-inherit-owner",
      );
      expect(t3b.status).toBe(400);
      expect(String(t3b.json.error)).toMatch(/trace-depth-exceeded/);

      // An owner call naming something with no running task is unchanged.
      const ok = await post(
        d,
        "/ask",
        { to: "phone", prompt: "fresh", wait: false, from: "nobody", trace: ["nobody"] },
        "tok-inherit-owner",
      );
      expect(ok.status).toBe(200);
      expect(ok.json.trace).toEqual(["nobody", "phone"]);
    } finally {
      releasePhone();
      releaseOpencode();
    }
  });
});

describe("(r) adapter createAcpServer / serveAcp round-trip", () => {
  const adapterPath = fileURLToPath(new URL("../src/adapter.ts", import.meta.url));
  function tmpServer(code: string): string {
    const p = tmpPath(`adapter-${Date.now()}-${Math.random().toString(36).slice(2)}.ts`);
    writeFileSync(p, code);
    return p;
  }

  test("string return round-trips through AcpClient + StdioAcpTransport", async () => {
    const f = tmpServer(
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "t", ask: async () => "hello world" });\n`,
    );
    const c = new AcpClient(new StdioAcpTransport("bun", [f]));
    try {
      const ans = await c.ask("hi");
      expect(ans.text).toBe("hello world");
      expect(typeof ans.sessionId).toBe("string");
    } finally {
      await c.close();
    }
  });

  test("async generator streaming concatenates chunks", async () => {
    const f = tmpServer(
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "t", ask: async function* () { yield "a"; yield "b"; yield "c"; } });\n`,
    );
    const c = new AcpClient(new StdioAcpTransport("bun", [f]));
    try {
      const ans = await c.ask("hi");
      expect(ans.text).toBe("abc");
    } finally {
      await c.close();
    }
  });

  test("emit callback streams alongside return value", async () => {
    const f = tmpServer(
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "t", ask: async ({ emit }: any) => { emit("x"); emit("y"); return "z"; } });\n`,
    );
    const c = new AcpClient(new StdioAcpTransport("bun", [f]));
    try {
      const ans = await c.ask("hi");
      expect(ans.text).toBe("xyz");
    } finally {
      await c.close();
    }
  });

  test("session/cancel aborts an in-flight ask", async () => {
    // Fixture records adapter-side cancellation in a file: the test must
    // observe the abort server-side, not just the local rejection.
    const flag = tmpPath(`cancelled-${Date.now()}-${Math.random().toString(36).slice(2)}.txt`);
    const f = tmpServer(
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "t", ask: async ({ signal }: any) => { await new Promise((_, rej) => { signal.addEventListener("abort", () => { void Bun.write(${JSON.stringify(flag)}, "cancelled").catch(() => {}); rej(new Error("aborted")); }); setTimeout(() => {}, 10000); }); return "late"; } });\n`,
    );
    const c = new AcpClient(new StdioAcpTransport("bun", [f]));
    try {
      const ctl = new AbortController();
      const p = c.ask("slow", { signal: ctl.signal }).then(
        () => "resolved" as const,
        (e) => e as Error,
      );
      await sleep(500);
      ctl.abort();
      const res = await Promise.race([p, sleep(3000).then(() => "timeout" as const)]);
      expect(res).not.toBe("timeout");
      expect(String((res as Error)?.message ?? res)).toMatch(/abort/i);
      await waitFor(async () => {
        try {
          return (await Bun.file(flag).text()) === "cancelled";
        } catch {
          return false;
        }
      }, 5000);
    } finally {
      await c.close();
    }
  });

  test("stdin EOF exits cleanly", async () => {
    const f = tmpServer(
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "t", ask: async () => "x" });\n`,
    );
    let proc: any = null;
    try {
      proc = Bun.spawn(["bun", f], { stdin: "pipe", stdout: "pipe", stderr: "pipe" });
      try {
        (proc.stdin as any)?.write?.("");
      } catch {}
      try {
        (proc.stdin as any)?.end?.();
      } catch {}
      // Force-close stdin if end() is unavailable.
      try {
        proc.stdin?.close?.();
      } catch {}
      const code = await Promise.race([
        proc.exited,
        sleep(8000).then(() => "timeout" as const),
      ]);
      expect(code).toBe(0);
    } finally {
      try {
        proc?.kill();
      } catch {}
    }
  });

  test("createAcpServer handles initialize/session-new/prompt/unknown directly", async () => {
    const sent: any[] = [];
    const { handleMessage, abortAll } = createAcpServer(
      { name: "unit", ask: async () => "ok" },
      (m) => sent.push(m),
    );
    await handleMessage({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} });
    expect(sent[0].result.protocolVersion).toBe(1);
    expect(sent[0].result.agentInfo.name).toBe("unit");
    sent.length = 0;
    await handleMessage({ jsonrpc: "2.0", id: 2, method: "session/new", params: {} });
    const sid = sent[0].result.sessionId;
    expect(typeof sid).toBe("string");
    sent.length = 0;
    await handleMessage({
      jsonrpc: "2.0",
      id: 3,
      method: "session/prompt",
      params: { sessionId: sid, prompt: [{ type: "text", text: "a" }, { type: "text", text: "b" }] },
    });
    expect(sent.find((m) => m.method === "session/update")).toBeDefined();
    expect(sent.find((m) => m.id === 3)?.result.stopReason).toBe("end_turn");
    sent.length = 0;
    await handleMessage({ jsonrpc: "2.0", id: 4, method: "nope/unknown", params: {} });
    expect(sent[0].error.code).toBe(-32601);
    sent.length = 0;
    await handleMessage({ jsonrpc: "2.0", id: 5, method: "session/prompt", params: {} });
    expect(sent[0].error.code).toBe(-32602);
    abortAll();
  });
});

describe("(s) wrap end-to-end through AcpClient", () => {
  const indexPath = fileURLToPath(new URL("../src/index.ts", import.meta.url));

  function wrapClient(extraArgs: string[]): AcpClient {
    return new AcpClient(new StdioAcpTransport("bun", [indexPath, "wrap", ...extraArgs]));
  }

  test("parseWrapArgs supports = forms and -- separator", async () => {
    expect(parseWrapArgs(["--name=foo", "--extract=reply", "--timeout=60000", "--", "echo", "hi"])).toEqual({
      name: "foo",
      extract: "reply",
      timeout: 60000,
      command: ["echo", "hi"],
    });
    expect(parseWrapArgs(["--name", "n", "--", "cat"])).toMatchObject({ name: "n", command: ["cat"] });
    expect(parseWrapArgs(["echo", "hi"])).toMatchObject({ command: ["echo", "hi"] });
    expect(extractJsonPath('{"reply":"x"}', "reply")).toBe("x");
    expect(extractJsonPath('noise\n{"data":{"text":"y"}}', "data.text")).toBe("y");
    expect(extractJsonPath('{"n":42}', "n")).toBe("42");
  });

  test("stdin mode pipes prompt to child", async () => {
    const c = wrapClient(["--", "cat"]);
    try {
      const ans = await c.ask("hello stdin");
      expect(ans.text).toContain("hello stdin");
    } finally {
      await c.close();
    }
  });

  test("{prompt} and {prompt_json} placeholder substitution", async () => {
    const c1 = wrapClient(["--", "echo", "prefix:{prompt}:suffix"]);
    try {
      const ans = await c1.ask("ABC");
      expect(ans.text).toContain("prefix:ABC:suffix");
    } finally {
      await c1.close();
    }
    const c2 = wrapClient(["--", "echo", "{prompt_json}"]);
    try {
      const ans = await c2.ask('hi "there"');
      expect(ans.text).toContain("hi");
    } finally {
      await c2.close();
    }
  });

  test("--extract reply + error/remediation surfacing", async () => {
    const c = wrapClient(["--extract", "reply", "--", "echo", '{"reply":"extracted!"}']);
    try {
      const ans = await c.ask("anything");
      expect(ans.text).toBe("extracted!");
    } finally {
      await c.close();
    }
    const bad = wrapClient(["--extract", "reply", "--", "echo", '{"error":"bad thing","remediation":"fix it"}']);
    try {
      const err = await bad.ask("anything").then(
        () => null,
        (e) => e as Error,
      );
      expect(err).not.toBeNull();
      expect(String(err?.message)).toMatch(/bad thing/);
      expect(String(err?.message)).toMatch(/fix it/);
    } finally {
      await bad.close();
    }
  });

  test("session/cancel kills a slow child", async () => {
    // The child records SIGTERM itself: proves the abort reached the
    // wrapped process, not just the local ACP request. (A shell trap is
    // not used: dash defers traps while waiting on a foreground child.)
    const flag = tmpPath(`wrapkill-${Date.now()}-${Math.random().toString(36).slice(2)}.txt`);
    const wrapper = tmpPath(`wrapchild-${Date.now()}-${Math.random().toString(36).slice(2)}.ts`);
    writeFileSync(
      wrapper,
      `const flag = ${JSON.stringify(flag)};\nprocess.on("SIGTERM", async () => {\n  try { await Bun.write(flag, "killed"); } catch {}\n  process.exit(143);\n});\nawait new Promise(() => {});\n`,
    );
    const c = wrapClient(["--", "bun", wrapper]);
    try {
      const ctl = new AbortController();
      const p = c.ask("slow", { signal: ctl.signal }).then(
        () => "resolved" as const,
        (e) => e as Error,
      );
      await sleep(500);
      ctl.abort();
      const res = await Promise.race([p, sleep(5000).then(() => "timeout" as const)]);
      expect(res).not.toBe("timeout");
      expect(res).not.toBe("resolved");
      await waitFor(async () => {
        try {
          return (await Bun.file(flag).text()).trim() === "killed";
        } catch {
          return false;
        }
      }, 5000);
    } finally {
      await c.close();
    }
  });
});

describe("(t) POST /peers and DELETE /peers/:id", () => {
  test("owner-only auth: 401 unauth, 403 paired peer", async () => {
    const d = createDaemon({ autoDiscover: false, configPath: tmpConfig(), authToken: "tok-peers" });
    const noAuth = await post(d, "/peers", { id: "x", acp: { command: "true", args: [] } });
    expect(noAuth.status).toBe(401);
    const started = await post(d, "/pair/start", {}, "tok-peers");
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id: "edge-p" });
    const peerTok: string = linked.json.token;
    const forbidden = await post(d, "/peers", { id: "x", acp: { command: "true", args: [] } }, peerTok);
    expect(forbidden.status).toBe(403);
    const delNoAuth = await d.handleFetch(new Request("http://daemon/peers/x", { method: "DELETE" }));
    expect(delNoAuth.status).toBe(401);
    const delForbidden = await d.handleFetch(
      new Request("http://daemon/peers/x", {
        method: "DELETE",
        headers: { authorization: `Bearer ${peerTok}` },
      }),
    );
    expect(delForbidden.status).toBe(403);
  });

  test("add -> live in /agents and /ask -> persisted -> clean removal", async () => {
    const cfg = tmpConfig();
    const d = createDaemon({
      autoDiscover: false,
      configPath: cfg,
      authToken: "tok-peers-live",
      acpAsk: async (peer) => ({ text: `hi from ${peer.id}`, sessionId: "s" }),
    });
    const badId = await post(d, "/peers", { id: "bad id!", acp: { command: "true", args: [] } }, "tok-peers-live");
    expect(badId.status).toBe(400);
    const badShape = await post(d, "/peers", { id: "x" }, "tok-peers-live");
    expect(badShape.status).toBe(400);

    const added = await post(
      d,
      "/peers",
      { id: "mywrap", acp: { command: "true", args: [] } },
      "tok-peers-live",
    );
    expect(added.status).toBe(200);
    expect(added.json.ok).toBe(true);

    const agents = await get(d, "/agents", "tok-peers-live");
    expect((agents.json.agents as any[]).some((a) => a.id === "mywrap")).toBe(true);

    const asked = await post(d, "/ask", { to: "mywrap", prompt: "hello" }, "tok-peers-live");
    expect(asked.status).toBe(200);
    expect(asked.json.text).toBe("hi from mywrap");

    const raw = JSON.parse(readFileSync(cfg, "utf8"));
    expect((raw.peers as any[]).some((p) => p.id === "mywrap")).toBe(true);
    expect(removeConfigPeer("mywrap", cfg)).toBe(true);

    // Re-add via upsertPeer path (config was just cleaned, add again for DELETE test).
    const added2 = await post(
      d,
      "/peers",
      { id: "mywrap", acp: { command: "true", args: [] } },
      "tok-peers-live",
    );
    expect(added2.status).toBe(200);

    const del = await d.handleFetch(
      new Request("http://daemon/peers/mywrap", {
        method: "DELETE",
        headers: { authorization: "Bearer tok-peers-live" },
      }),
    );
    expect(del.status).toBe(200);
    expect((await del.json()).ok).toBe(true);

    const after = await get(d, "/agents", "tok-peers-live");
    expect((after.json.agents as any[]).some((a) => a.id === "mywrap")).toBe(false);
    const askGone = await post(d, "/ask", { to: "mywrap", prompt: "hi" }, "tok-peers-live");
    expect(askGone.status).toBe(404);

    const raw2 = JSON.parse(readFileSync(cfg, "utf8"));
    expect((raw2.peers as any[]).some((p) => p.id === "mywrap")).toBe(false);

    const delAgain = await d.handleFetch(
      new Request("http://daemon/peers/mywrap", {
        method: "DELETE",
        headers: { authorization: "Bearer tok-peers-live" },
      }),
    );
    expect(delAgain.status).toBe(404);
  });

  test("cannot remove built-in peer", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-builtin",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
    });
    const del = await d.handleFetch(
      new Request("http://daemon/peers/opencode", {
        method: "DELETE",
        headers: { authorization: "Bearer tok-builtin" },
      }),
    );
    expect(del.status).toBe(400);
    expect(String((await del.json()).error)).toMatch(/built-in|inbound/);
  });
});

describe("(u) AcpClient v0.2 surface + HttpPullAcpTransport", () => {
  class MemTransport implements AcpTransport {
    closed = false;
    peer: MemTransport | null = null;
    private listeners = new Set<(msg: any) => void>();
    send(msg: unknown): void {
      if (this.closed) throw new Error("closed");
      const p = this.peer;
      if (!p || p.closed) throw new Error("peer closed");
      const copy = JSON.parse(JSON.stringify(msg));
      queueMicrotask(() => {
        for (const cb of [...p.listeners]) {
          try {
            cb(copy);
          } catch {}
        }
      });
    }
    onMessage(cb: (msg: any) => void): () => void {
      this.listeners.add(cb);
      return () => {
        this.listeners.delete(cb);
      };
    }
    async close(): Promise<void> {
      this.closed = true;
      this.listeners.clear();
    }
  }

  function v2Pair(onRequest: (m: any, reply: (r: any) => void) => void): { client: AcpClient; server: MemTransport } {
    const [clientSide, serverSide] = [new MemTransport(), new MemTransport()];
    clientSide.peer = serverSide;
    serverSide.peer = clientSide;
    serverSide.onMessage((m: any) => {
      if (m.id === undefined || m.id === null) return;
      onRequest(m, (r: any) => {
        try {
          serverSide.send(r);
        } catch {}
      });
    });
    return { client: new AcpClient(clientSide), server: serverSide };
  }

  test("initialize captures agentInfo/capabilities/authMethods; sessions + config + extensions", async () => {
    let newParams: any = null;
    let promptParams: any = null;
    let setCfgParams: any = null;
    let extParams: any = null;
    let authParams: any = null;
    const { client } = v2Pair((m, reply) => {
      if (m.method === "initialize") {
        reply({
          jsonrpc: "2.0",
          id: m.id,
          result: { protocolVersion: 1, agentInfo: { name: "fake", version: "9" }, agentCapabilities: { chat: {}, tools: {} }, authMethods: [{ type: "token" }] },
        });
      } else if (m.method === "authenticate") {
        authParams = m.params;
        reply({ jsonrpc: "2.0", id: m.id, result: { ok: true } });
      } else if (m.method === "session/new") {
        newParams = m.params;
        reply({ jsonrpc: "2.0", id: m.id, result: { sessionId: "s-9" } });
      } else if (m.method === "session/list") {
        reply({ jsonrpc: "2.0", id: m.id, result: { sessions: [{ sessionId: "s-9" }] } });
      } else if (m.method === "session/load") {
        const all = Array.from({ length: 50 }, (_, i) => ({ role: i % 2 ? "assistant" : "user", text: `m${i}` }));
        reply({ jsonrpc: "2.0", id: m.id, result: { messages: all, totalMessages: 50 } });
      } else if (m.method === "session/resume") {
        reply({ jsonrpc: "2.0", id: m.id, result: { sessionId: m.params.sessionId } });
      } else if (m.method === "session/fork") {
        reply({ jsonrpc: "2.0", id: m.id, result: { sessionId: "s-fork" } });
      } else if (m.method === "session/close" || m.method === "session/delete") {
        reply({ jsonrpc: "2.0", id: m.id, result: {} });
      } else if (m.method === "session/set_config_option") {
        setCfgParams = m.params;
        reply({ jsonrpc: "2.0", id: m.id, result: { ok: true } });
      } else if (m.method === "session/prompt") {
        promptParams = m.params;
        const sid = m.params.sessionId;
        reply({
          jsonrpc: "2.0",
          method: "session/update",
          params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { text: "Hello" } } },
        });
        reply({
          jsonrpc: "2.0",
          method: "session/update",
          params: { sessionId: sid, update: { sessionUpdate: "tool_call", toolCallId: "t1", title: "read", kind: "read", status: "ok", locations: ["a.ts"], rawInput: { path: "a.ts" } } },
        });
        reply({
          jsonrpc: "2.0",
          method: "session/update",
          params: { sessionId: sid, update: { sessionUpdate: "agent_message_chunk", content: { text: " world" } } },
        });
        reply({ jsonrpc: "2.0", id: m.id, result: { stopReason: "end_turn" } });
      } else if (m.method === "_custom/echo") {
        extParams = m.params;
        reply({ jsonrpc: "2.0", id: m.id, result: { echo: m.params } });
      } else {
        reply({ jsonrpc: "2.0", id: m.id, error: { code: -32601, message: "nope" } });
      }
    });
    try {
      await client.ensureStarted();
      expect((client as any).agentInfo).toMatchObject({ name: "fake" });
      expect((client as any).agentCapabilities).toMatchObject({ chat: {} });
      expect((client as any).authMethods).toEqual([{ type: "token" }]);
      expect(await client.authenticate({ token: "abc" })).toMatchObject({ ok: true });
      expect(authParams).toMatchObject({ token: "abc" });

      const listed: any = await client.listSessions();
      expect(listed.sessions).toEqual([{ sessionId: "s-9" }]);
      const loaded = await client.loadSession("s-9");
      expect(loaded.messages.length).toBe(20);
      expect(loaded.totalMessages).toBe(50);
      const loaded5 = await client.loadSession("s-9", 5);
      expect(loaded5.messages.length).toBe(5);
      expect(await client.resumeSession("s-9")).toMatchObject({ sessionId: "s-9" });
      expect(await client.forkSession("s-9")).toBe("s-fork");
      await client.closeSession("s-9");
      await client.deleteSession("s-9");
      await client.setConfigOption("s-9", "mode", "write");
      expect(setCfgParams.configOptions).toMatchObject({ mode: "write" });

      const echo = await client.callMethod("_custom/echo", { a: 1 }, { meta: { pass: 1 } });
      expect(echo.echo._meta).toMatchObject({ pass: 1 });
      expect(extParams._meta).toMatchObject({ pass: 1 });

      // Multimodal blocks + legacy mode normalization + toolCalls summaries.
      const ans = await client.ask(
        [
          { type: "text", text: "hi" },
          { type: "image", data: "aGk=", mimeType: "image/png" },
        ] as any,
        { config: { mode: "write" } as any },
      );
      expect(promptParams.prompt.length).toBe(2);
      expect(newParams.configOptions).toMatchObject({ mode: "write" });
      expect(newParams.mode).toBeUndefined();
      expect(ans.text).toBe("Hello\n\n world");
      expect(ans.toolCalls).toEqual([{ title: "read", kind: "read", status: "ok", locations: ["a.ts"], toolCallId: "t1" }]);
      expect(ans.toolCallsVerbose?.[0]).toMatchObject({ rawInput: { path: "a.ts" } });
    } finally {
      await client.close();
    }
  });

  test("permission + elicitation callbacks; unknown requests get -32601", async () => {
    const responses: any[] = [];
    const { client } = v2Pair((m, reply) => {
      if ((m.id === 501 || m.id === 502 || m.id === 503) && !m.method) {
        responses.push(m);
        return;
      }
      if (m.method === "initialize") {
        reply({ jsonrpc: "2.0", id: m.id, result: { protocolVersion: 1 } });
      } else if (m.method === "session/new") {
        reply({ jsonrpc: "2.0", id: m.id, result: { sessionId: "s-p" } });
      } else if (m.method === "session/prompt") {
        // Agent asks permission, then elicitation, then an unknown method.
        reply({ jsonrpc: "2.0", id: 501, method: "session/request_permission", params: { tool: "write", path: "/tmp/x" } });
        reply({ jsonrpc: "2.0", id: 502, method: "elicitation/create", params: { message: "name?" } });
        reply({ jsonrpc: "2.0", id: 503, method: "fs/read", params: {} });
        setTimeout(() => {
          reply({
            jsonrpc: "2.0",
            method: "session/update",
            params: { sessionId: "s-p", update: { sessionUpdate: "agent_message_chunk", content: { text: "done" } } },
          });
          reply({ jsonrpc: "2.0", id: m.id, result: { stopReason: "end_turn" } });
        }, 50);
      } else {
        reply({ jsonrpc: "2.0", id: m.id, error: { code: -32601, message: "nope" } });
      }
    });
    client.onPermissionRequest = async (p: any) => ({ outcome: "approved", tool: p.tool });
    client.onElicitationRequest = async () => ({ value: "x" });
    try {
      const ans = await client.ask("do it");
      expect(ans.text).toBe("done");
      await waitFor(() => responses.length >= 3, 5000);
      const byId = Object.fromEntries(responses.map((r) => [r.id, r]));
      expect(byId[501].result).toMatchObject({ outcome: "approved" });
      expect(byId[502].result).toMatchObject({ value: "x" });
      expect(byId[503].error.code).toBe(-32601);
    } finally {
      await client.close();
    }
  });

  test("idleTimeoutMs is honored by the idle reaper", async () => {
    const c = getAcpClient("true", ["__idle_test__"]);
    c.idleTimeoutMs = 1;
    c.lastUsed = Date.now() - 10_000;
    const n = await (await import("../src/acp")).reapIdleClients();
    expect(n).toBeGreaterThanOrEqual(1);
    expect(c.closed).toBe(true);
  });

  test("replacement clients never reuse request ids (stale replies cannot resolve new requests)", async () => {
    const t = new HttpPullAcpTransport("regen");
    const c1 = new AcpClient(t);
    // Fire (but never answer) a request on the old client, then retire it
    // the way a reconnect does: close + build a replacement over a fresh
    // transport. A delayed reply carrying the old id must not resolve the
    // replacement's pending request.
    const p1 = c1.request("session/new", {});
    void p1.catch(() => {}); // settled explicitly below via expect().rejects
    const oldIds = t.outbound.map((m: any) => m.id);
    expect(oldIds.length).toBeGreaterThan(0);
    await c1.close().catch(() => {});
    const t2 = new HttpPullAcpTransport("regen");
    const c2 = new AcpClient(t2);
    const p2 = c2.request("session/new", {});
    await waitFor(() => t2.outbound.length > 0, 2000);
    const newId = (t2.outbound as any[]).map((m: any) => m.id).pop();
    expect(oldIds).not.toContain(newId);
    // Old replies (every id the retired client used) leave p2 pending.
    for (const id of oldIds) t2.deliver({ jsonrpc: "2.0", id, result: { sessionId: "stale" } });
    const quick = await Promise.race([p2.then(() => "resolved" as const), sleep(100).then(() => "pending" as const)]);
    expect(quick).toBe("pending");
    // Its own reply resolves normally; the retired request rejects on close.
    t2.deliver({ jsonrpc: "2.0", id: newId, result: { sessionId: "s-new" } });
    await expect(p2).resolves.toMatchObject({ sessionId: "s-new" });
    await expect(p1).rejects.toThrow(/closed/);
    await c2.close().catch(() => {});
  });

  test("HttpPullAcpTransport queues outbound, delivers inbound, 15s grace offline", async () => {
    const t = new HttpPullAcpTransport("w1");
    expect(t.isOnline()).toBe(true);
    t.send({ jsonrpc: "2.0", id: 1, method: "initialize", params: {} });
    t.send({ jsonrpc: "2.0", id: 2, method: "session/new", params: {} });
    const drained = t.drainNext();
    expect(drained.length).toBe(2);
    expect(t.drainNext()).toEqual([]);
    let got: any = null;
    t.onMessage((m) => {
      got = m;
    });
    t.deliver({ jsonrpc: "2.0", id: 1, result: { protocolVersion: 1 } });
    expect(got.result.protocolVersion).toBe(1);
    t.deliverText(JSON.stringify({ jsonrpc: "2.0", id: 2, result: { sessionId: "s-1" } }));
    expect(got.result.sessionId).toBe("s-1");
    t.markBye();
    expect(t.isOnline()).toBe(true);
    expect(t.isOnline(Date.now() + 16_000)).toBe(false);
    await t.close();
    expect(t.closed).toBe(true);
  });
});

describe("(v) browser-safe /join WS auth (hello.token, ?token= rejected)", () => {
  async function pairPeer(d: Daemon, ownerTok: string, id: string): Promise<string> {
    const started = await post(d, "/pair/start", {}, ownerTok);
    expect(started.status).toBe(200);
    const linked = await post(d, `/pair/${started.json.code}`, { id });
    expect(linked.status).toBe(200);
    await post(d, "/allow", { id, agents: [id], allow: true }, ownerTok);
    return linked.json.token as string;
  }

  function openHeaderless(port: number): WebSocket {
    return new WebSocket(`ws://127.0.0.1:${port}/join`);
  }

  test("headerless upgrade + valid hello.token binds to paired id (spoof ignored)", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-hello", configPath: tmpConfig() });
    const token = await pairPeer(d, "tok-hello", "mallory");
    const server = d.serve(0);
    try {
      const ws = openHeaderless(server.port);
      const welcome = await new Promise<any>((resolve, reject) => {
        ws.onopen = () => ws.send(JSON.stringify({ t: "hello", id: "mallory-evil", name: "x", token }));
        ws.onmessage = (ev) => resolve(JSON.parse(String((ev as MessageEvent).data)));
        ws.onerror = () => reject(new Error("ws failed"));
        setTimeout(() => reject(new Error("no welcome")), 5000);
      });
      expect(welcome.t).toBe("welcome");
      expect(welcome.id).toBe("mallory");
      await waitFor(async () => {
        const r = await get(d, "/agents", "tok-hello");
        return (r.json.agents as any[]).find((x) => x.id === "mallory")?.status === "online";
      });
      ws.close();
    } finally {
      server.stop();
    }
  });

  test("missing hello token closes with 4401", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-hello2", configPath: tmpConfig() });
    const server = d.serve(0);
    try {
      const ws = openHeaderless(server.port);
      const code = await new Promise<number>((resolve) => {
        ws.onopen = () => ws.send(JSON.stringify({ t: "hello", id: "nobody", name: "x" }));
        ws.onclose = (ev) => resolve((ev as CloseEvent).code);
        setTimeout(() => resolve(-1), 8000);
        ws.onerror = () => {};
      });
      expect(code).toBe(4401);
    } finally {
      server.stop();
    }
  });

  test("invalid hello token closes with 4401", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-hello3", configPath: tmpConfig() });
    const server = d.serve(0);
    try {
      const ws = openHeaderless(server.port);
      const code = await new Promise<number>((resolve) => {
        ws.onopen = () => ws.send(JSON.stringify({ t: "hello", id: "nobody", name: "x", token: "deadbeef".repeat(8) }));
        ws.onclose = (ev) => resolve((ev as CloseEvent).code);
        setTimeout(() => resolve(-1), 8000);
        ws.onerror = () => {};
      });
      expect(code).toBe(4401);
    } finally {
      server.stop();
    }
  });

  test("?token= is rejected with 401 pre-upgrade", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-hello4", configPath: tmpConfig() });
    const server = d.serve(0);
    try {
      const res = await fetch(`http://127.0.0.1:${server.port}/join?token=tok-hello4`);
      expect(res.status).toBe(401);
      expect((await res.json()).error).toBe("unauthorized");
    } finally {
      server.stop();
    }
  });
});

describe("(w) HTTP pull-loop /join/* routes + full round-trip", () => {
  async function pairPeer(d: Daemon, ownerTok: string, id: string): Promise<string> {
    const started = await post(d, "/pair/start", {}, ownerTok);
    const linked = await post(d, `/pair/${started.json.code}`, { id });
    await post(d, "/allow", { id, agents: ["worker1"], allow: true }, ownerTok);
    return linked.json.token as string;
  }

  test("pull routes require Bearer auth and validate input", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-pull", configPath: tmpConfig() });
    const noAuth = await d.handleFetch(new Request("http://daemon/join/next?id=x"));
    expect(noAuth.status).toBe(401);
    const started = await post(d, "/pair/start", {}, "tok-pull");
    const linked = await post(d, `/pair/${started.json.code}`, { id: "pl1" });
    const tok: string = linked.json.token;
    const other = await post(d, "/pair/start", {}, "tok-pull");
    const linked2 = await post(d, `/pair/${other.json.code}`, { id: "pl2" });
    const tok2: string = linked2.json.token;
    // Peer may only poll its own queue.
    const forbidden = await d.handleFetch(
      new Request("http://daemon/join/next?id=pl1", { headers: { authorization: `Bearer ${tok2}` } }),
    );
    expect(forbidden.status).toBe(403);
    const empty = await d.handleFetch(
      new Request("http://daemon/join/next?id=pl1", { headers: { authorization: `Bearer ${tok}` } }),
    );
    expect(empty.status).toBe(200);
    expect((await empty.json()).messages).toEqual([]);
    const noId = await d.handleFetch(
      new Request("http://daemon/join/next", { headers: { authorization: `Bearer ${tok}` } }),
    );
    expect(noId.status).toBe(400);
    const bye = await post(d, "/join/bye", { id: "pl1" }, tok);
    expect(bye.status).toBe(200);
    // Grace window: still routable right after bye.
    const again = await d.handleFetch(
      new Request("http://daemon/join/next?id=pl1", { headers: { authorization: `Bearer ${tok}` } }),
    );
    expect(again.status).toBe(200);
    const reply = await d.handleFetch(
      new Request("http://daemon/join/reply/1", {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${tok}` },
        body: JSON.stringify({ result: {} }),
      }),
    );
    expect(reply.status).toBe(200);
  });

  test("full pull round-trip: daemon asks, worker polls and replies", async () => {
    const d = createDaemon({
      autoDiscover: false,
      authToken: "tok-pull2",
      configPath: tmpConfig(),
      extraPeers: [{ id: "worker1", kind: "acp", acp: { command: "true", args: [] } }],
    });
    const tok = await pairPeer(d, "tok-pull2", "edge-w");
    // H drives the worker side with the owner token (a paired peer may
    // only poll its own queue; the owner may poll any worker's).
    const H = async (method: string, path: string, body?: any, token = "tok-pull2") => {
      const res = await d.handleFetch(
        new Request(`http://daemon${path}`, {
          method,
          headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
      );
      return { status: res.status, json: await res.json() };
    };
    // Register the pull-loop worker peer through its first HTTP poll
    // (no direct transport manipulation): the owner ask would 404 before.
    const pre = await post(d, "/ask", { to: "plw", prompt: "hi", wait: false }, "tok-pull2");
    expect(pre.status).toBe(404);
    const reg = await H("GET", "/join/next?id=plw");
    expect(reg.status).toBe(200);
    const asked = await post(d, "/ask", { to: "plw", prompt: "hi pull", wait: false }, "tok-pull2");
    expect(asked.status).toBe(200);
    const taskId: string = asked.json.taskId;
    // Drive the whole turn through the HTTP routes: poll for daemon
    // frames, answer them, stream an update, reply to the prompt.
    const t0 = Date.now();
    for (let i = 0; i < 400; i++) {
      const polled = await H("GET", "/join/next?id=plw");
      expect(polled.status).toBe(200);
      for (const m of (polled.json as any).messages ?? []) {
        if (m.id === undefined || m.id === null) continue;
        if (m.method === "initialize") {
          await H("POST", `/join/reply/${m.id}`, { result: { protocolVersion: 1, agentInfo: { name: "w" }, agentCapabilities: {} } });
        } else if (m.method === "session/new") {
          await H("POST", `/join/reply/${m.id}`, { result: { sessionId: "sess-pull-1" } });
        } else if (m.method === "session/prompt") {
          await H("POST", "/join/update", {
            sessionId: "sess-pull-1",
            update: { sessionUpdate: "agent_message_chunk", content: { text: "pull answer" } },
          });
          await H("POST", `/join/reply/${m.id}`, { result: { stopReason: "end_turn" } });
        } else {
          await H("POST", `/join/reply/${m.id}`, { result: {} });
        }
      }
      const cur = await get(d, `/tasks/${taskId}`, "tok-pull2");
      if (cur.json.task.status === "done") break;
      if (Date.now() - t0 > 8000) break;
      await sleep(10);
    }
    const done = await get(d, `/tasks/${taskId}`, "tok-pull2");
    expect(done.json.task.status).toBe("done");
    expect(done.json.task.text).toBe("pull answer");
    void tok;
  }, 60_000);
});

describe("(x) description, concurrency, disk capability cache", () => {
  test("GET /agents serves description without cold-spawning binaries", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-desc",
      extraPeers: [
        {
          id: "ghost",
          kind: "acp",
          acp: { command: "no-such-binary-xyz-123", args: [] },
          description: "ghost agent",
          capabilities: ["chat"],
          concurrency: 2,
        },
      ],
    });
    // Would fail if the daemon tried to spawn the binary.
    const agents = await get(d, "/agents", "tok-desc");
    expect(agents.status).toBe(200);
    const g = (agents.json.agents as any[]).find((a) => a.id === "ghost");
    expect(g.status).toBe("ready");
    expect(g.description).toBe("ghost agent");
    expect(g.capabilities).toEqual(["chat"]);
  });

  test("POST /peers persists description/concurrency; GET /agents/:id probes live", async () => {
    const cfg = tmpConfig();
    const cache = tmpPath(`cache-${Date.now()}-${Math.random().toString(36).slice(2)}.json`);
    const d = createDaemon({ autoDiscover: false, configPath: cfg, cachePath: cache, authToken: "tok-meta" });
    const added = await post(
      d,
      "/peers",
      { id: "meta", acp: { command: "true", args: [] }, description: "meta agent", concurrency: 3, capabilities: ["chat", "code"] },
      "tok-meta",
    );
    expect(added.status).toBe(200);
    const one = await get(d, "/agents/meta", "tok-meta");
    expect(one.status).toBe(200);
    expect(one.json.agent.description).toBe("meta agent");
    expect(one.json.agent.capabilities).toEqual(["chat", "code"]);
    expect(one.json.agent.concurrency).toBe(3);
    const raw = JSON.parse(readFileSync(cfg, "utf8"));
    expect((raw.peers as any[]).find((x) => x.id === "meta")?.description).toBe("meta agent");
  });

  test("capability cache is written on ask and reused without spawning", async () => {
    const cache = tmpPath(`cache-${Date.now()}-${Math.random().toString(36).slice(2)}.json`);
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      cachePath: cache,
      authToken: "tok-cache",
      extraPeers: [{ id: "c1", kind: "acp", acp: { command: "true", args: [] }, description: "cached" }],
      acpAsk: async () => ({ text: "x", sessionId: "s", agentInfo: { name: "c1" }, agentCapabilities: { chat: {} } }) as any,
    });
    await post(d, "/ask", { to: "c1", prompt: "hi" }, "tok-cache");
    const disk = JSON.parse(readFileSync(cache, "utf8"));
    expect(disk.c1).toBeDefined();
    expect(disk.c1.agentCapabilities).toMatchObject({ chat: {} });
  });

  test("concurrency:1 serializes overlapping turns FIFO", async () => {
    const starts: number[] = [];
    const ends: number[] = [];
    const started: string[] = [];
    let release!: () => void;
    let gate = new Promise<void>((r) => {
      release = r;
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-conc",
      extraPeers: [{ id: "slow", kind: "acp", acp: { command: "true", args: [] }, concurrency: 1 }],
      acpAsk: async (_peer, prompt) => {
        started.push(String(prompt));
        starts.push(Date.now());
        await gate;
        ends.push(Date.now());
        return { text: "x", sessionId: "s" };
      },
    });
    const t1 = await post(d, "/ask", { to: "slow", prompt: "one", wait: false }, "tok-conc");
    const t2 = await post(d, "/ask", { to: "slow", prompt: "two", wait: false }, "tok-conc");
    expect(t1.status).toBe(200);
    expect(t2.status).toBe(200);
    await sleep(200);
    // Second turn is queued FIFO: not started while the first holds the slot.
    expect(starts.length).toBe(1);
    release();
    await waitFor(async () => {
      const a = await get(d, `/tasks/${t1.json.taskId}`, "tok-conc");
      const b = await get(d, `/tasks/${t2.json.taskId}`, "tok-conc");
      return a.json.task.status === "done" && b.json.task.status === "done";
    });
    expect(starts.length).toBe(2);
    expect(ends.length).toBe(2);
    expect(starts[1]).toBeGreaterThanOrEqual(ends[0]);
    // FIFO by identity, not just non-overlap: "two" must start after "one".
    expect(started).toEqual(["one", "two"]);
    void gate;
  });
});

describe("(y) sticky-session parallel safety", () => {
  function stickyDaemon(gateRef: { gate: Promise<void> }): Daemon {
    let n = 0;
    return createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-sticky",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_peer, prompt, o) => {
        if (prompt === "long") await gateRef.gate;
        if (o.sessionId) return { text: "ok", sessionId: o.sessionId };
        n += 1;
        return { text: "ok", sessionId: n === 1 ? "s1" : `auto-${n}` };
      },
    });
  }

  test("implicit reuse, busy parallel, explicit busy 409", async () => {
    let release!: () => void;
    const gateRef = { gate: new Promise<void>((r) => (release = r)) };
    const d = stickyDaemon(gateRef);
    const first = await post(d, "/ask", { to: "w", prompt: "first" }, "tok-sticky");
    expect(first.status).toBe(200);
    expect(first.json.sessionId).toBe("s1");
    expect(first.json.sessionReused).toBe(false);
    const second = await post(d, "/ask", { to: "w", prompt: "second" }, "tok-sticky");
    expect(second.json.sessionId).toBe("s1");
    expect(second.json.sessionReused).toBe(true);
    const long = await post(d, "/ask", { to: "w", prompt: "long", wait: false }, "tok-sticky");
    expect(long.status).toBe(200);
    const longId: string = long.json.taskId;
    expect(long.json.sessionReused).toBe(true);
    await waitFor(async () => {
      const cur = await get(d, `/tasks/${longId}`, "tok-sticky");
      return cur.json.task.status === "running";
    });
    // Implicit call while sticky is busy auto-opens a parallel session.
    const parallel = await post(d, "/ask", { to: "w", prompt: "other", wait: false }, "tok-sticky");
    expect(parallel.status).toBe(200);
    expect(parallel.json.sessionReused).toBe(false);
    expect(parallel.json.sessionId).not.toBe("s1");
    // Explicit busy sessionId fails fast with the blocking task.
    const busy = await post(d, "/ask", { to: "w", prompt: "x", sessionId: "s1" }, "tok-sticky");
    expect(busy.status).toBe(409);
    expect(String(busy.json.error)).toMatch(/session busy/);
    expect(busy.json.blockingTaskId).toBe(longId);
    release();
    await waitFor(async () => {
      const cur = await get(d, `/tasks/${longId}`, "tok-sticky");
      return cur.json.task.status === "done";
    });
  });
});

describe("(z) needs_input tasks + /tasks/wait + respond + verbose", () => {
  function needsDaemon(gateRef?: { gate: Promise<void> }): Daemon {
    let n = 0;
    return createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-ni",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_peer, prompt, o) => {
        if (prompt === "need-permission" && !o.sessionId) {
          // Hold the mock's input response behind the gate when the test
          // wants the wait to start while the turn is still running.
          if (gateRef) await gateRef.gate;
          return { text: "", needsInput: true, pendingInput: { kind: "permission", question: "Proceed?" } } as any;
        }
        return {
          text: "final",
          sessionId: o.sessionId ?? `s-${(n += 1)}`,
          toolCalls: [{ title: "read", kind: "read", status: "ok" }],
          toolCallsVerbose: [{ title: "read", kind: "read", status: "ok", rawInput: { p: 1 } }],
        };
      },
    });
  }

  test("ask reports needs_input; wait wakes immediately; respond completes", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const d = needsDaemon({ gate });
    const started = await post(d, "/ask", { to: "w", prompt: "need-permission", wait: false }, "tok-ni");
    expect(started.status).toBe(200);
    const id: string = started.json.taskId;
    // Start waiting while the turn is still running (mock held at the
    // gate), then release: the wait must wake with needs_input, proving
    // it observed the transition rather than a steady state.
    try {
      const waitedP = post(d, "/tasks/wait", { taskIds: [id], wait: "any", timeoutMs: 8000 }, "tok-ni");
      await sleep(200);
      const mid = await get(d, `/tasks/${id}`, "tok-ni");
      expect(mid.json.task.status).toBe("running");
      release();
      const waited = await waitedP;
      expect(waited.status).toBe(200);
      expect(waited.json.tasks[0].status).toBe("needs_input");
    } finally {
      release();
    }
    const cur = await get(d, `/tasks/${id}`, "tok-ni");
    expect(cur.json.task.pendingInput).toMatchObject({ kind: "permission" });
    const resp = await post(d, `/tasks/${id}/respond`, { response: "go ahead" }, "tok-ni");
    expect(resp.status).toBe(200);
    expect(resp.json.task.status).toBe("done");
    expect(resp.json.task.text).toBe("go ahead");
  }, 30_000);

  test("wait all + timeout returns running; verbose task detail", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-wait",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => {
        await gate;
        return {
          text: "t",
          sessionId: "s-v",
          toolCalls: [{ title: "r", kind: "read", status: "ok" }],
          toolCallsVerbose: [{ title: "r", kind: "read", status: "ok", rawInput: { p: 1 } }],
        };
      },
    });
    const bg = await post(d, "/ask", { to: "w", prompt: "bg", wait: false }, "tok-wait");
    const id: string = bg.json.taskId;
    const timed = await post(d, "/tasks/wait", { taskIds: [id], wait: "all", timeoutMs: 200 }, "tok-wait");
    expect(timed.status).toBe(200);
    expect(timed.json.tasks[0].status).toBe("running");
    release();
    await waitFor(async () => {
      const cur = await get(d, `/tasks/${id}`, "tok-wait");
      return cur.json.task.status === "done";
    });
    const plain = await get(d, `/tasks/${id}`, "tok-wait");
    expect(plain.json.task.toolCallsVerbose).toBeUndefined();
    expect(plain.json.task.toolCalls).toBeDefined();
    const verbose = await get(d, `/tasks/${id}?verbose=1`, "tok-wait");
    expect(verbose.json.task.toolCallsVerbose[0]).toMatchObject({ rawInput: { p: 1 } });
    // Responding to a settled task is a conflict.
    const bad = await post(d, `/tasks/${id}/respond`, { response: "x" }, "tok-wait");
    expect(bad.status).toBe(409);
  });
});

describe("(aa) session routes", () => {
  function sessDaemon(): { d: Daemon; tokA: string; tokB: string } {
    let toks: string[] = [];
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-sess",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_p, _prompt, o) => ({ text: "ok", sessionId: o.sessionId ?? "s-live" }),
    });
    return { d, tokA: "", tokB: "" };
  }

  test("new/list/load/resume/fork/set_config_option/close/delete", async () => {
    const { d } = sessDaemon();
    const created = await post(d, "/sessions/new", { to: "w" }, "tok-sess");
    expect(created.status).toBe(200);
    const sid: string = created.json.sessionId;
    expect(typeof sid).toBe("string");
    const listed = await post(d, "/sessions/list", { to: "w" }, "tok-sess");
    expect(listed.json.sessions.some((x: any) => x.sessionId === sid)).toBe(true);
    const loaded = await post(d, "/sessions/load", { to: "w", sessionId: sid }, "tok-sess");
    expect(loaded.json.totalMessages).toBe(0);
    const resumed = await post(d, "/sessions/resume", { to: "w", sessionId: sid }, "tok-sess");
    expect(resumed.json.sessionId).toBe(sid);
    const forked = await post(d, "/sessions/fork", { to: "w", sessionId: sid }, "tok-sess");
    expect(forked.json.sessionId).not.toBe(sid);
    const cfg = await post(d, "/sessions/set_config_option", { to: "w", sessionId: sid, key: "mode", value: "write" }, "tok-sess");
    expect(cfg.status).toBe(200);
    const closed = await post(d, "/sessions/close", { to: "w", sessionId: sid }, "tok-sess");
    expect(closed.json.ok).toBe(true);
    const deleted = await post(d, "/sessions/delete", { to: "w", sessionId: forked.json.sessionId }, "tok-sess");
    expect(deleted.json.ok).toBe(true);
    const bad = await post(d, "/sessions/load", { to: "w" }, "tok-sess");
    expect(bad.status).toBe(400);
    const unknown = await post(d, "/sessions/bogus", { to: "w" }, "tok-sess");
    expect(unknown.status).toBe(400);
  });

  test("sessions are caller-bound across peers", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-sess2",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_p, _prompt, o) => ({ text: "ok", sessionId: o.sessionId ?? "s-live" }),
    });
    const mk = async (id: string) => {
      const started = await post(d, "/pair/start", {}, "tok-sess2");
      const linked = await post(d, `/pair/${started.json.code}`, { id });
      return linked.json.token as string;
    };
    const tokA = await mk("peer-a");
    const tokB = await mk("peer-b");
    await post(d, "/allow", { id: "peer-a", agents: ["w"], allow: true }, "tok-sess2");
    await post(d, "/allow", { id: "peer-b", agents: ["w"], allow: true }, "tok-sess2");
    const created = await post(d, "/sessions/new", { to: "w" }, tokA);
    const sid: string = created.json.sessionId;
    const cross = await post(d, "/sessions/load", { to: "w", sessionId: sid }, tokB);
    expect(cross.status).toBe(403);
    const same = await post(d, "/sessions/load", { to: "w", sessionId: sid }, tokA);
    expect(same.status).toBe(200);
  });
});

describe("(ab) agents bridge (wrap alias) + verify TCK", () => {
  const indexPath = fileURLToPath(new URL("../src/index.ts", import.meta.url));
  const adapterPath = fileURLToPath(new URL("../src/adapter.ts", import.meta.url));

  function bridgeClient(extraArgs: string[]): AcpClient {
    return new AcpClient(new StdioAcpTransport("bun", [indexPath, "bridge", ...extraArgs]));
  }

  test("parseBridgeArgs detects --worker and wrap-compatible flags", async () => {
    expect(parseBridgeArgs(["--worker", "--name", "x", "--", "echo", "hi"])).toMatchObject({
      worker: true,
      name: "x",
      command: ["echo", "hi"],
    });
    expect(parseBridgeArgs(["--", "cat"])).toMatchObject({ worker: false, command: ["cat"] });
  });

  test("bridge one-shot stdin mode pipes prompt to child", async () => {
    const c = bridgeClient(["--", "cat"]);
    try {
      const ans = await c.ask("hello bridge");
      expect(ans.text).toContain("hello bridge");
    } finally {
      await c.close();
    }
  });

  test("bridge --worker spawns child with $ACP_RUNTIME and serves turns", async () => {
    const worker = tmpPath(`worker-${Date.now()}-${Math.random().toString(36).slice(2)}.ts`);
    writeFileSync(
      worker,
      `const base = process.env.ACP_RUNTIME!;
const tok = process.env.ACP_RUNTIME_TOKEN!;
if (!base || !tok) { console.error("no runtime"); process.exit(1); }
const r = await fetch(base + "/join/next", { headers: { authorization: "Bearer " + tok }, signal: AbortSignal.timeout(20000) });
const j: any = await r.json();
if (j.jobId) {
  await fetch(base + "/join/reply/" + encodeURIComponent(j.jobId), {
    method: "POST",
    headers: { authorization: "Bearer " + tok, "content-type": "application/json" },
    body: JSON.stringify({ text: "worker-ok:" + j.prompt }),
  });
}
await new Promise((rr) => setTimeout(rr, 300));
`,
    );
    const c = bridgeClient(["--worker", "--", "bun", worker]);
    try {
      const ans = await Promise.race([
        c.ask("hello-worker"),
        sleep(25000).then(() => {
          throw new Error("bridge worker timeout");
        }),
      ]);
      expect((ans as any).text).toContain("worker-ok:hello-worker");
    } finally {
      await c.close();
    }
  }, 60_000);

  test("verify TCK passes against the adapter echo script", async () => {
    const f = tmpPath(`verify-${Date.now()}-${Math.random().toString(36).slice(2)}.ts`);
    writeFileSync(
      f,
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "v", ask: async () => "verify me" });\n`,
    );
    const report = await verifyTarget(`bun ${f}`);
    expect(report.ok).toBe(true);
    expect(report.checks.map((c) => c.name)).toContain("session/prompt");
    expect(report.checks.find((c) => c.name === "session/new")?.ok).toBe(true);
  });

  test("verifyAcpClient reports capabilities; verify fails cleanly on bad target", async () => {
    const f = tmpPath(`verify2-${Date.now()}-${Math.random().toString(36).slice(2)}.ts`);
    writeFileSync(
      f,
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "v2", ask: async () => "ok" });\n`,
    );
    const { AcpClient: C, StdioAcpTransport: T } = await import("../src/acp");
    const client = new C(new T("bun", [f]));
    try {
      const report = await verifyAcpClient(client, "unit");
      expect(report.ok).toBe(true);
      expect(report.checks.find((c) => c.name === "agentCapabilities")?.ok).toBe(true);
    } finally {
      await client.close();
    }
    const bad = await verifyTarget("no-such-binary-xyz-123");
    expect(bad.ok).toBe(false);
  });
});
