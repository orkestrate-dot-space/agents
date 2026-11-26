// Tests for @orkestrate/agents (bun test): pure ACP + OpenTunnel core.
// (a) local ACP discovery + zero phone hardcoding
// (b) pairing + 5-strike lockout + inbound WS /join mock ACP peer
// (c) async taskId + tasks/cancel triggering ACP session/cancel
// (d) 3-hop trace guard + events cursor
import { describe, expect, test } from "bun:test";
import { readFileSync, readdirSync, statSync, writeFileSync } from "node:fs";
import { basename } from "node:path";
import { createDaemon, loadConfigFile, loadOwnerToken, removeConfigPeer, type Daemon } from "./daemon";
import { createMcpHandler } from "./mcp";
import { AcpClient, StdioAcpTransport, getAcpClient, type AcpTransport } from "./acp";
import { createAcpServer, serveAcp } from "./adapter";
import { extractJsonPath, parseWrapArgs } from "./wrap";

function tmpConfig(): string {
  return `/tmp/agents-test-${Date.now()}-${Math.random().toString(36).slice(2)}.json`;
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
    const dir = new URL("./", import.meta.url).pathname;
    const files = ["daemon.ts", "index.ts", "acp.ts", "tunnel.ts", "mcp.ts", "adapter.ts", "wrap.ts"];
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

  test("/join rejects bad bearer token", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-guard", configPath: tmpConfig() });
    const server = d.serve(0);
    try {
      const port = server.port;
      let failed = false;
      const ws = new WebSocket(`ws://127.0.0.1:${port}/join`, {
        headers: { authorization: `Bearer wrong` },
      } as any);
      await new Promise<void>((resolve) => {
        ws.onerror = () => {
          failed = true;
          resolve();
        };
        ws.onclose = () => resolve();
        setTimeout(resolve, 2000);
      });
      expect(failed || (ws as any).readyState === WebSocket.CLOSED || (ws as any).readyState === WebSocket.CLOSING).toBe(
        true,
      );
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
        await sleep(300); // slow agent: cancel must win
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

    const cancelled = await post(d, `/tasks/${taskId}/cancel`, {}, "tok-tasks");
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

      let failed = false;
      const ws2 = new WebSocket(`ws://127.0.0.1:${port}/join`, {
        headers: { authorization: `Bearer ${peerTok}` },
      } as any);
      await new Promise<void>((resolve) => {
        ws2.onerror = () => {
          failed = true;
          resolve();
        };
        ws2.onclose = () => resolve();
        setTimeout(resolve, 2000);
      });
      expect(failed || (ws2 as any).readyState !== WebSocket.OPEN).toBe(true);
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
    for (let i = 0; i < 505; i++) {
      const r = await post(d, "/ask", { to: "fast", prompt: `job ${i}` }, "tok-cap");
      expect(r.status).toBe(200);
    }
    const listed = await get(d, "/tasks", "tok-cap");
    const tasks = listed.json.tasks as any[];
    expect(tasks.filter((t) => t.status === "running").map((t) => t.id)).toEqual([runningId]);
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
    const cfg = tmpConfig();
    writeFileSync(cfg, "not json{{{");
    expect(() => createDaemon({ autoDiscover: false, configPath: cfg })).toThrow(/not valid JSON/);
    expect(readFileSync(cfg, "utf8")).toBe("not json{{{");
    expect(loadOwnerToken(cfg)).toBe("");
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
    const linked = await post(d, `/pair/${started.json.code}`, { id: "edge-tmp" });
    await post(d, "/allow", { id: "edge-tmp", agents: ["opencode"], allow: true }, "tok-atom");
    await post(d, "/ask", { to: "opencode", prompt: "hi" }, linked.json.token);
    const leftovers = readdirSync("/tmp").filter((f) => f.startsWith(basename(cfg) + ".tmp-"));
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

describe("(p) MCP surface: 2 tools + taskId check", () => {
  function mcpWith(tasks: Record<string, any>, onAsk?: (body: any) => any) {
    return createMcpHandler({
      transport: async (path, init) => {
        if (path === "/agents") return { agents: [] };
        if (path === "/ask") {
          const body = JSON.parse(String((init as any)?.body ?? "{}"));
          return onAsk ? onAsk(body) : { taskId: "task_new", trace: ["x"] };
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

  test("removed tasks/* and events/* methods return -32601", async () => {
    const h = mcpWith({});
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

  test("initialize advertises only tools; tools/list has exactly 2 tools", async () => {
    const h = mcpWith({});
    const init = await h.dispatch("initialize", { clientInfo: { name: "tester" } });
    expect(init.capabilities).toEqual({ tools: {} });
    const listed: any = await h.dispatch("tools/list", {});
    expect(listed.tools.map((t: any) => t.name).sort()).toEqual(["agents_ask", "agents_list"]);
    const ask = listed.tools.find((t: any) => t.name === "agents_ask");
    expect(ask.inputSchema.required).toEqual([]);
    expect(ask.inputSchema.properties.taskId).toBeDefined();
  });

  test("agents_ask {taskId} returns status for a running and a finished task", async () => {
    const h = mcpWith({
      t_run: { id: "t_run", to: "opencode", status: "running" },
      t_done: { id: "t_done", to: "opencode", status: "done", text: "hello" },
    });
    const running: any = await h.dispatch("tools/call", {
      name: "agents_ask",
      arguments: { taskId: "t_run" },
    });
    expect(JSON.parse(running.content[0].text).status).toBe("running");
    const done: any = await h.dispatch("tools/call", {
      name: "agents_ask",
      arguments: { taskId: "t_done" },
    });
    const rec = JSON.parse(done.content[0].text);
    expect(rec.status).toBe("done");
    expect(rec.text).toBe("hello");
  });

  test("agents_ask with neither taskId nor to+prompt returns -32602", async () => {
    const h = mcpWith({});
    for (const args of [{}, { to: "opencode" }, { prompt: "hi" }, { taskId: "" , to: "x" }]) {
      await expect(
        h.dispatch("tools/call", { name: "agents_ask", arguments: args }),
      ).rejects.toMatchObject({ code: -32602 });
    }
  });

  test("wait:false result tells the model to check with taskId", async () => {
    const h = mcpWith({}, () => ({ taskId: "task_bg_1", trace: ["opencode"] }));
    const r: any = await h.dispatch("tools/call", {
      name: "agents_ask",
      arguments: { to: "opencode", prompt: "long job", wait: false },
    });
    expect(r.content[0].text).toContain("task_bg_1");
    expect(r.content[0].text).toContain("agents_ask");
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
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-inherit-2",
      extraPeers: [
        { id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } },
        { id: "phone", kind: "acp", acp: { command: "true", args: [] } },
      ],
      acpAsk: async (peer) => ({ text: `hello from ${peer.id}`, sessionId: "s" }),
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
  const adapterPath = new URL("./adapter.ts", import.meta.url).pathname;
  function tmpServer(code: string): string {
    const p = `/tmp/agents-adapter-${Date.now()}-${Math.random().toString(36).slice(2)}.ts`;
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
    const f = tmpServer(
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "t", ask: async ({ signal }: any) => { await new Promise((_, rej) => { signal.addEventListener("abort", () => rej(new Error("aborted"))); setTimeout(() => {}, 10000); }); return "late"; } });\n`,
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
    } finally {
      await c.close();
    }
  });

  test("stdin EOF exits cleanly", async () => {
    const f = tmpServer(
      `import { serveAcp } from ${JSON.stringify(adapterPath)};\nawait serveAcp({ name: "t", ask: async () => "x" });\n`,
    );
    const proc: any = Bun.spawn(["bun", f], { stdin: "pipe", stdout: "pipe", stderr: "pipe" });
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
    expect(code).not.toBe("timeout");
    try {
      proc.kill();
    } catch {}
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
  const indexPath = new URL("./index.ts", import.meta.url).pathname;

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
    const c = wrapClient(["--", "sh", "-c", "sleep 10"]);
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
