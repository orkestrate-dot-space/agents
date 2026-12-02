// Stress + edge-case tests for @orkestrate/agents (kept separate from index.test.ts).
// Covers: MCP stdio lifecycle, agents_task edges, bridge --worker, daemon
// concurrency/sticky/needs_input storms, pull-loop permission/elicit +
// crash recovery, and security/fuzz isolation.
import { afterAll, describe, expect, test } from "bun:test";
import { mkdirSync, rmSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { join } from "node:path";
import { createDaemon, type Daemon } from "../src/daemon";
import { createMcpHandler } from "../src/mcp";
import { AcpClient, HttpPullAcpTransport, StdioAcpTransport } from "../src/acp";

// All test artifacts (configs, scripts, marker files) live under one temp
// dir and are removed afterwards, so repeated runs don't accumulate files.
const TEST_TMP = join(
  process.env.TMPDIR ?? "/tmp",
  `agents-stress-${Date.now()}-${Math.random().toString(36).slice(2)}`,
);
mkdirSync(TEST_TMP, { recursive: true });
afterAll(() => {
  try {
    rmSync(TEST_TMP, { recursive: true, force: true });
  } catch {}
});

function tmpConfig(): string {
  return join(TEST_TMP, `cfg-${Date.now()}-${Math.random().toString(36).slice(2)}.json`);
}
function tmpFile(suffix: string, code: string): string {
  const p = join(TEST_TMP, `f-${Date.now()}-${Math.random().toString(36).slice(2)}${suffix}`);
  writeFileSync(p, code);
  return p;
}
async function post(d: Daemon, path: string, body: any, token?: string) {
  const res = await d.handleFetch(
    new Request(`http://daemon${path}`, {
      method: "POST",
      headers: { "content-type": "application/json", ...(token ? { authorization: `Bearer ${token}` } : {}) },
      body: JSON.stringify(body),
    }),
  );
  return { status: res.status, json: await res.json() };
}
async function get(d: Daemon, path: string, token?: string) {
  const res = await d.handleFetch(new Request(`http://daemon${path}`, { headers: { ...(token ? { authorization: `Bearer ${token}` } : {}) } }));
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

// ---------------------------------------------------------------- MCP stdio
describe("stress: mcp stdio subprocess lifecycle", () => {
  test("real subprocess exits cleanly on stdin EOF within 2s", async () => {
    const cfg = tmpConfig();
    const tok = "tok-mcp-eof";
    const d = createDaemon({ autoDiscover: false, configPath: cfg, authToken: tok });
    const server = d.serve(0);
    const port = server.port;
    let proc: any = null;
    try {
      proc = Bun.spawn(["bun", fileURLToPath(new URL("../src/index.ts", import.meta.url)), "mcp", "--as", "tester"], {
        stdin: "pipe",
        stdout: "pipe",
        stderr: "pipe",
        env: { ...process.env, AGENTS_PORT: String(port), AGENTS_CONFIG: cfg, AGENTS_TOKEN: tok },
      });
      const dec = new TextDecoder();
      let outBuf = "";
      const lines: string[] = [];
      void (async () => {
        try {
          const r = (proc.stdout as ReadableStream<Uint8Array>).getReader();
          for (;;) {
            const { done, value } = await r.read();
            if (done) break;
            outBuf += dec.decode(value, { stream: true });
            let i: number;
            while ((i = outBuf.indexOf("\n")) >= 0) {
              lines.push(outBuf.slice(0, i));
              outBuf = outBuf.slice(i + 1);
            }
          }
        } catch {}
      })();
      const send = (obj: unknown) => {
        try {
          (proc.stdin as any)?.write?.(JSON.stringify(obj) + "\n");
        } catch {}
      };
      send({ jsonrpc: "2.0", id: 1, method: "initialize", params: { clientInfo: { name: "tester" } } });
      send({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} });
      await waitFor(() => lines.length >= 2, 5000);
      expect(JSON.parse(lines[0]).result.protocolVersion).toBe("2024-11-05");
      // Close stdin: child must abort in-flight and exit, not zombie-hang.
      try {
        (proc.stdin as any)?.end?.();
      } catch {}
      try {
        (proc.stdin as any)?.close?.();
      } catch {}
      const code = await Promise.race([proc.exited, sleep(2000).then(() => "timeout" as const)]);
      expect(code).toBe(0);
    } finally {
      try {
        proc?.kill();
      } catch {}
      server.stop();
    }
  });

  test("invalid JSON line through the real stdio pipe does not break the reader", async () => {
    const cfg = tmpConfig();
    const tok = "tok-mcp-badframe";
    const d = createDaemon({ autoDiscover: false, configPath: cfg, authToken: tok });
    const server = d.serve(0);
    const port = server.port;
    let proc: any = null;
    try {
      proc = Bun.spawn(["bun", fileURLToPath(new URL("../src/index.ts", import.meta.url)), "mcp", "--as", "tester"], {
        stdin: "pipe",
        stdout: "pipe",
        stderr: "pipe",
        env: { ...process.env, AGENTS_PORT: String(port), AGENTS_CONFIG: cfg, AGENTS_TOKEN: tok },
      });
      const dec = new TextDecoder();
      let outBuf = "";
      const lines: string[] = [];
      void (async () => {
        try {
          const r = (proc.stdout as ReadableStream<Uint8Array>).getReader();
          for (;;) {
            const { done, value } = await r.read();
            if (done) break;
            outBuf += dec.decode(value, { stream: true });
            let i: number;
            while ((i = outBuf.indexOf("\n")) >= 0) {
              lines.push(outBuf.slice(0, i));
              outBuf = outBuf.slice(i + 1);
            }
          }
        } catch {}
      })();
      const raw = (s: string) => {
        try {
          (proc.stdin as any)?.write?.(s + "\n");
        } catch {}
      };
      // Garbage line first: the reader must answer it with -32700 and keep
      // serving the next valid request on the same pipe.
      raw("this is not json{{{");
      raw(JSON.stringify({ jsonrpc: "2.0", id: 7, method: "initialize", params: { clientInfo: { name: "tester" } } }));
      await waitFor(() => lines.length >= 2, 5000);
      const byId = Object.fromEntries(lines.map((l) => {
        try {
          const j = JSON.parse(l);
          return [j.id, j];
        } catch {
          return ["?", null];
        }
      }));
      expect(byId["null"]?.error?.code ?? byId[null as any]?.error?.code).toBe(-32700);
      expect(byId[7]?.result?.protocolVersion).toBe("2024-11-05");
    } finally {
      try {
        proc?.kill();
      } catch {}
      server.stop();
    }
  });

  test("stdin EOF during a daemon-backed request exits promptly (busy EOF)", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const cfg = tmpConfig();
    const tok = "tok-mcp-busyeof";
    const d = createDaemon({
      autoDiscover: false,
      configPath: cfg,
      authToken: tok,
      extraPeers: [{ id: "solo", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => {
        await gate;
        return { text: "never", sessionId: "s" };
      },
    });
    const server = d.serve(0);
    const port = server.port;
    let proc: any = null;
    try {
      proc = Bun.spawn(["bun", fileURLToPath(new URL("../src/index.ts", import.meta.url)), "mcp", "--as", "tester"], {
        stdin: "pipe",
        stdout: "pipe",
        stderr: "pipe",
        env: { ...process.env, AGENTS_PORT: String(port), AGENTS_CONFIG: cfg, AGENTS_TOKEN: tok },
      });
      const dec = new TextDecoder();
      let outBuf = "";
      const lines: string[] = [];
      void (async () => {
        try {
          const r = (proc.stdout as ReadableStream<Uint8Array>).getReader();
          for (;;) {
            const { done, value } = await r.read();
            if (done) break;
            outBuf += dec.decode(value, { stream: true });
            let i: number;
            while ((i = outBuf.indexOf("\n")) >= 0) {
              lines.push(outBuf.slice(0, i));
              outBuf = outBuf.slice(i + 1);
            }
          }
        } catch {}
      })();
      const send = (obj: unknown) => {
        try {
          (proc.stdin as any)?.write?.(JSON.stringify(obj) + "\n");
        } catch {}
      };
      send({ jsonrpc: "2.0", id: 1, method: "initialize", params: { clientInfo: { name: "tester" } } });
      await waitFor(() => lines.length >= 1, 5000);
      // Daemon-backed turn, still in flight: the fixture confirms entry by
      // holding the daemon task in running.
      send({ jsonrpc: "2.0", id: 3, method: "tools/call", params: { name: "agents_send", arguments: { to: "solo", prompt: "hang" } } });
      await waitFor(async () => {
        const l = await get(d, "/tasks", tok);
        return (l.json.tasks as any[]).some((t) => t.status === "running");
      }, 5000);
      // Close stdin mid-turn: the pending daemon request must be released
      // (aborted) and the child must exit instead of hanging on it.
      try {
        (proc.stdin as any)?.end?.();
      } catch {}
      try {
        (proc.stdin as any)?.close?.();
      } catch {}
      const code = await Promise.race([proc.exited, sleep(3000).then(() => "timeout" as const)]);
      expect(code).toBe(0);
    } finally {
      release();
      try {
        proc?.kill();
      } catch {}
      server.stop();
    }
  });

  test("malformed frames + unknown methods/tools over one pipe, 25 parallel calls", async () => {
    const seen: string[] = [];
    const h = createMcpHandler({
      transport: async (path, init) => {
        seen.push(path);
        if (init?.signal) {
          // Honor abort for cancellation tests.
          if ((init.signal as AbortSignal).aborted) {
            const e: any = new Error("aborted");
            e.code = -32800;
            throw e;
          }
        }
        await sleep(10);
        if (path.startsWith("/tasks/wait")) return { tasks: [{ id: "t1", status: "done" }] };
        if (path === "/agents") return { agents: [] };
        throw new Error("unexpected " + path);
      },
    });
    // Unknown method / unknown tool.
    await expect(h.dispatch("nope/method", {})).rejects.toMatchObject({ code: -32601 });
    await expect(h.dispatch("tools/call", { name: "nope_tool", arguments: {} })).rejects.toMatchObject({ code: -32601 });
    // Empty taskIds rejected without transport call.
    const before = seen.length;
    await expect(h.dispatch("tools/call", { name: "agents_task", arguments: { taskIds: [] } })).rejects.toMatchObject({ code: -32602 });
    await expect(h.dispatch("tools/call", { name: "agents_task", arguments: {} })).rejects.toMatchObject({ code: -32602 });
    expect(seen.length).toBe(before);
    // Burst of 25 parallel calls over one handler.
    const results = await Promise.all(
      Array.from({ length: 25 }, (_, i) =>
        h.dispatch("tools/call", { name: "agents_task", arguments: { taskIds: ["t1"], wait: "any", timeoutMs: 100 } }, i),
      ),
    );
    expect(results.length).toBe(25);
    expect(h.inflight.size).toBe(0);
  });
});

describe("stress: agents_task edges + cancellation", () => {
  function recDaemon() {
    const calls: any[] = [];
    const h = createMcpHandler({
      transport: async (path, init) => {
        calls.push({ path, body: init?.body ? JSON.parse(String((init as any).body)) : {}, signal: (init as any)?.signal });
        const sig = (init as any)?.signal as AbortSignal | undefined;
        if (path === "/tasks/wait") {
          // Block until abort so cancellation can be tested.
          await new Promise<void>((resolve, reject) => {
            if (sig?.aborted) {
              reject(new Error("aborted"));
              return;
            }
            sig?.addEventListener("abort", () => reject(new Error("aborted")), { once: true });
            setTimeout(resolve, 5000);
          });
          return { tasks: [] };
        }
        if (path.startsWith("/tasks/")) throw new Error("unknown task: x");
        throw new Error("unexpected " + path);
      },
    });
    return { h, calls };
  }

  test("single taskId wait:true uses /tasks/wait; timeoutMs clamped", async () => {
    const { h, calls } = recDaemon();
    // wait:true with single id must go to /tasks/wait (background-friendly).
    const p = h.dispatch("tools/call", { name: "agents_task", arguments: { taskId: "t1", wait: true, timeoutMs: -5 } }, 101);
    // Give it a tick to hit transport, then cancel to avoid 5s block.
    await sleep(50);
    await h.dispatch("notifications/cancelled", { requestId: 101 });
    await expect(p).rejects.toMatchObject({ code: -32800 });
    expect(calls.length).toBe(1);
    expect(calls[0].path).toBe("/tasks/wait");
    expect(calls[0].body.taskIds).toEqual(["t1"]);
    expect(calls[0].body.timeoutMs).toBe(0);

    const { h: h2, calls: c2 } = recDaemon();
    const p2 = h2.dispatch("tools/call", { name: "agents_task", arguments: { taskIds: ["a"], wait: "any", timeoutMs: NaN } }, 102);
    await sleep(50);
    await h2.dispatch("notifications/cancelled", { requestId: 102 });
    await expect(p2).rejects.toMatchObject({ code: -32800 });
    expect(c2[0].body.timeoutMs).toBe(30_000);

    const { h: h3, calls: c3 } = recDaemon();
    const p3 = h3.dispatch("tools/call", { name: "agents_task", arguments: { taskIds: ["a"], wait: "all", timeoutMs: 9_999_999 } }, 103);
    await sleep(50);
    await h3.dispatch("notifications/cancelled", { requestId: 103 });
    await expect(p3).rejects.toMatchObject({ code: -32800 });
    expect(c3[0].body.timeoutMs).toBe(120_000);
  });

  test("notifications/cancelled aborts blocking agents_task wait", async () => {
    const { h } = recDaemon();
    const p = h.dispatch("tools/call", { name: "agents_task", arguments: { taskIds: ["t1"], wait: "any", timeoutMs: 5000 } }, 77);
    await sleep(50);
    expect(h.inflight.has(77)).toBe(true);
    await h.dispatch("notifications/cancelled", { requestId: 77 });
    await expect(p).rejects.toMatchObject({ code: -32800 });
    expect(h.inflight.has(77)).toBe(false);
  });

  test("non-existent task surfaces daemon error, unknown tool -32601", async () => {
    const h = createMcpHandler({
      transport: async () => {
        throw new Error("unknown task: nope");
      },
    });
    await expect(h.dispatch("tools/call", { name: "agents_task", arguments: { taskId: "nope" } })).rejects.toBeDefined();
    await expect(h.dispatch("tools/call", { name: "agents_task", arguments: { taskIds: ["nope"], wait: "any" } })).rejects.toBeDefined();
    await expect(h.dispatch("bogus/method", {})).rejects.toMatchObject({ code: -32601 });
  });
});

// ---------------------------------------------------------------- bridge --
describe("stress: bridge --worker", () => {
  const indexPath = fileURLToPath(new URL("../src/index.ts", import.meta.url));
  function bridgeClient(extraArgs: string[]): AcpClient {
    return new AcpClient(new StdioAcpTransport("bun", [indexPath, "bridge", ...extraArgs]));
  }

  test("streaming updates via POST /join/update/:jobId fan out through emit", async () => {
    const worker = tmpFile(".ts", `const base = process.env.ACP_RUNTIME!;
const tok = process.env.ACP_RUNTIME_TOKEN!;
for (;;) {
  const r = await fetch(base + "/join/next", { headers: { authorization: "Bearer " + tok }, signal: AbortSignal.timeout(20000) });
  const j: any = await r.json();
  if (j.jobId) {
    await fetch(base + "/join/update/" + encodeURIComponent(j.jobId), {
      method: "POST", headers: { authorization: "Bearer " + tok, "content-type": "application/json" },
      body: JSON.stringify({ text: "chunk-a-" }),
    });
    await fetch(base + "/join/update/" + encodeURIComponent(j.jobId), {
      method: "POST", headers: { authorization: "Bearer " + tok, "content-type": "application/json" },
      body: JSON.stringify({ text: "chunk-b-" }),
    });
    await fetch(base + "/join/reply/" + encodeURIComponent(j.jobId), {
      method: "POST", headers: { authorization: "Bearer " + tok, "content-type": "application/json" },
      body: JSON.stringify({ text: "final" }),
    });
  } else { await new Promise((rr) => setTimeout(rr, 50)); }
}
`);
    const c = bridgeClient(["--worker", "--", "bun", worker]);
    try {
      const ans = await Promise.race([
        c.ask("stream-me"),
        sleep(15000).then(() => {
          throw new Error("bridge stream timeout");
        }),
      ]);
      const text = (ans as any).text as string;
      // Exact order and uniqueness: chunks stream in order, then the reply.
      expect(text).toBe("chunk-a-chunk-b-final");
    } finally {
      await c.close();
    }
  }, 30_000);

  test(
    "25 sequential turns stay in order",
    async () => {
      // Echo worker for sequential turns.
      const echo = tmpFile(".ts", `const base = process.env.ACP_RUNTIME!;
const tok = process.env.ACP_RUNTIME_TOKEN!;
for (;;) {
  const r = await fetch(base + "/join/next", { headers: { authorization: "Bearer " + tok }, signal: AbortSignal.timeout(20000) });
  const j: any = await r.json();
  if (j.jobId) {
    await fetch(base + "/join/reply/" + encodeURIComponent(j.jobId), {
      method: "POST", headers: { authorization: "Bearer " + tok, "content-type": "application/json" },
      body: JSON.stringify({ text: "ok:" + j.prompt }),
    });
  } else { await new Promise((rr) => setTimeout(rr, 20)); }
}
`);
      const c = bridgeClient(["--worker", "--", "bun", echo]);
      try {
        for (let i = 0; i < 25; i++) {
          const ans: any = await Promise.race([
            c.ask(`turn-${i}`),
            sleep(10000).then(() => {
              throw new Error(`turn ${i} hung (leak?)`);
            }),
          ]);
          expect(ans.text).toContain(`turn-${i}`);
        }
      } finally {
        await c.close();
      }
    },
    60_000,
  );

  test(
    "mid-turn crash fails fast with a worker-exit error",
    async () => {
      // Crash worker: accepts the dispatched turn, then exits without
      // replying. The exit monitor must fail the in-flight turn (not hang).
      const crasher = tmpFile(".ts", `const base = process.env.ACP_RUNTIME!;
const tok = process.env.ACP_RUNTIME_TOKEN!;
const r = await fetch(base + "/join/next", { headers: { authorization: "Bearer " + tok }, signal: AbortSignal.timeout(20000) });
const j: any = await r.json();
if (!j.jobId) { console.error("no job dispatched"); process.exit(2); }
process.exit(1);
`);
      const c2 = bridgeClient(["--worker", "--", "bun", crasher]);
      try {
        const err = await Promise.race([
          c2.ask("will-crash").then(
            () => null,
            (e) => e as Error,
          ),
          sleep(8000).then(() => "timeout" as const),
        ]);
        expect(err).not.toBe("timeout");
        expect(err).not.toBeNull();
        // Code 1 proves the worker accepted the turn before crashing (the
        // fixture exits 2 when no job is dispatched).
        expect(String((err as Error)?.message ?? err)).toMatch(/exited \(code 1\)|worker exited \(code 1\)/);
      } finally {
        await c2.close();
      }
    },
    30_000,
  );

  test(
    "mid-turn abort recovers: next turn on the same bridge succeeds",
    async () => {
      // Abort worker: slow reply, abort mid-turn, next turn still works.
      // The worker signals job acceptance through a file so the test aborts
      // a turn the bridge actually dispatched (no fixed startup delay).
      const acceptFlag = join(TEST_TMP, `abort-sync-${Date.now()}-${Math.random().toString(36).slice(2)}.txt`);
      const slow = tmpFile(".ts", `const base = process.env.ACP_RUNTIME!;
const tok = process.env.ACP_RUNTIME_TOKEN!;
const flag = process.env.ABORT_SYNC!;
for (;;) {
  const r = await fetch(base + "/join/next", { headers: { authorization: "Bearer " + tok }, signal: AbortSignal.timeout(20000) });
  const j: any = await r.json();
  if (j.jobId) {
    await Bun.write(flag, j.prompt);
    await new Promise((rr) => setTimeout(rr, 3000));
    await fetch(base + "/join/reply/" + encodeURIComponent(j.jobId), {
      method: "POST", headers: { authorization: "Bearer " + tok, "content-type": "application/json" },
      body: JSON.stringify({ text: "late:" + j.prompt }),
    }).catch(() => {});
  } else { await new Promise((rr) => setTimeout(rr, 20)); }
}
`);
      // The transport spawns eagerly: export the sync flag before creating
      // the client so the worker child inherits it.
      process.env.ABORT_SYNC = acceptFlag;
      const c3 = bridgeClient(["--worker", "--", "bun", slow]);
      try {
        const ctl = new AbortController();
        const p = c3.ask("slow-turn", { signal: ctl.signal }).then(
          () => "resolved" as const,
          (e) => e as Error,
        );
        // Abort only after the worker accepted this exact turn.
        await waitFor(async () => {
          try {
            return (await Bun.file(acceptFlag).text()) === "slow-turn";
          } catch {
            return false;
          }
        }, 10000);
        ctl.abort();
        const res = await Promise.race([p, sleep(5000).then(() => "timeout" as const)]);
        expect(res).not.toBe("timeout");
        expect(String((res as Error)?.message ?? res)).toMatch(/abort/i);
        // The same bridge serves the next turn (no wedge/leak): the slow
        // worker answers it after its delay with the new turn's prompt.
        const ans2: any = await Promise.race([
          c3.ask("after-abort"),
          sleep(15000).then(() => {
            throw new Error("recovery turn hung (wedge?)");
          }),
        ]);
        expect(ans2.text).toContain("after-abort");
        expect(ans2.text).not.toContain("slow-turn");
      } finally {
        delete process.env.ABORT_SYNC;
        await c3.close();
      }
    },
    60_000,
  );
});

// ------------------------------------------------- daemon concurrency storm
describe("stress: concurrency=1 storm keeps FIFO, abort wedges nothing", () => {
  test("20 concurrent sends serialize FIFO; middle abort rejects fast; busy returns to 0", async () => {
    const order: string[] = [];
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    let active = 0;
    let maxActive = 0;
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-storm",
      extraPeers: [{ id: "solo", kind: "acp", acp: { command: "true", args: [] }, concurrency: 1 }],
      acpAsk: async (_peer, prompt) => {
        active += 1;
        maxActive = Math.max(maxActive, active);
        order.push(prompt);
        try {
          await gate;
        } finally {
          active -= 1;
        }
        return { text: `done:${prompt}`, sessionId: `s-${prompt}` };
      },
    });
    const promises = Array.from({ length: 20 }, (_, i) => post(d, "/ask", { to: "solo", prompt: `job${i}`, wait: false }, "tok-storm"));
    const started = await Promise.all(promises);
    for (const s of started) expect(s.status).toBe(200);
    const ids = started.map((s) => s.json.taskId as string);
    await sleep(300);
    // Only the first holds the slot; the rest queue FIFO.
    expect(order).toEqual(["job0"]);
    expect(maxActive).toBe(1);
    // Abort a few queued middle tasks: they must reject immediately.
    const cancels = await Promise.all([post(d, `/tasks/${ids[5]}/cancel`, {}, "tok-storm"), post(d, `/tasks/${ids[10]}/cancel`, {}, "tok-storm")]);
    expect(cancels[0].json.task.status).toBe("cancelled");
    expect(cancels[1].json.task.status).toBe("cancelled");
    release();
    await waitFor(async () => {
      const l = await get(d, "/tasks", "tok-storm");
      return (l.json.tasks as any[]).filter((t) => t.status === "running").length === 0;
    }, 10000);
    const listed = await get(d, "/tasks", "tok-storm");
    const byId = Object.fromEntries((listed.json.tasks as any[]).map((t) => [t.id, t]));
    expect(byId[ids[5]].status).toBe("cancelled");
    expect(byId[ids[10]].status).toBe("cancelled");
    expect(byId[ids[0]].status).toBe("done");
    expect(byId[ids[19]].status).toBe("done");
    // Every non-cancelled job ran exactly once and completed.
    const expected = Array.from({ length: 20 }, (_, i) => `job${i}`).filter((j) => j !== "job5" && j !== "job10");
    expect(order).toEqual(expected);
    for (let i = 0; i < 20; i++) {
      if (i === 5 || i === 10) continue;
      expect(byId[ids[i]].status).toBe("done");
    }
    // FIFO: cancelled jobs never started; every started job ran in order.
    expect(order[0]).toBe("job0");
    const startedPrompts = order;
    expect(startedPrompts).not.toContain("job5");
    expect(startedPrompts).not.toContain("job10");
    for (let i = 1; i < startedPrompts.length; i++) {
      const a = Number(startedPrompts[i - 1].slice(3));
      const b = Number(startedPrompts[i].slice(3));
      expect(b).toBeGreaterThan(a);
    }
    // Busy drained back to zero.
    expect((d.peers.get("solo") as any).busy).toBe(0);
    expect((d.peers.get("solo") as any).semActive).toBe(0);
  });
});

// ------------------------------------------------- sticky-session race storm
describe("stress: sticky-session race storm", () => {
  test("10 simultaneous implicit sends: 1 reuses sticky, 9 parallel; busy 409 then succeeds", async () => {
    let release!: () => void;
    const gateRef = { gate: new Promise<void>((r) => (release = r)) };
    let n = 0;
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-sticky-storm",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_peer, prompt, o) => {
        if (String(prompt).startsWith("storm")) await gateRef.gate;
        if (o.sessionId) return { text: "ok", sessionId: o.sessionId };
        n += 1;
        return { text: "ok", sessionId: n === 1 ? "s1" : `auto-${n}` };
      },
    });
    const first = await post(d, "/ask", { to: "w", prompt: "first" }, "tok-sticky-storm");
    expect(first.json.sessionId).toBe("s1");
    // 10 simultaneous implicit sends while sticky is idle.
    const batch = await Promise.all(Array.from({ length: 10 }, (_, i) => d.ask("w", `storm${i}`, { wait: false })));
    const reused = batch.filter((r: any) => (r as any).sessionReused);
    const parallel = batch.filter((r: any) => !(r as any).sessionReused);
    expect(reused.length).toBe(1);
    expect(parallel.length).toBe(9);
    expect((reused[0] as any).sessionId).toBe("s1");
    release();
    await waitFor(async () => {
      const l = await get(d, "/tasks", "tok-sticky-storm");
      return (l.json.tasks as any[]).filter((t) => t.status === "running").length === 0;
    }, 10000);
    // Parallel turns open distinct sessions (checked after completion,
    // since wait:false returns before the session is assigned).
    const allTasks = (await get(d, "/tasks", "tok-sticky-storm")).json.tasks as any[];
    const batchIds = new Set(batch.map((r: any) => (r as any).taskId));
    const batchTasks = allTasks.filter((t) => batchIds.has(t.id));
    const parSessions = new Set(batchTasks.filter((t) => t.sessionId !== "s1").map((t) => t.sessionId));
    expect(parSessions.size).toBe(9);
    expect(parSessions.has("s1")).toBe(false);

    // Busy sticky: explicit sessionId fails fast with 409, then succeeds.
    let release2!: () => void;
    const gate2 = new Promise<void>((r) => (release2 = r));
    const d2 = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-sticky-busy",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_p, prompt, o) => {
        if (prompt === "long") await gate2;
        return { text: "ok", sessionId: o.sessionId ?? "s1" };
      },
    });
    await post(d2, "/ask", { to: "w", prompt: "first" }, "tok-sticky-busy");
    const long = await post(d2, "/ask", { to: "w", prompt: "long", wait: false }, "tok-sticky-busy");
    const longId = long.json.taskId as string;
    await waitFor(async () => (await get(d2, `/tasks/${longId}`, "tok-sticky-busy")).json.task.status === "running");
    const busy = await post(d2, "/ask", { to: "w", prompt: "x", sessionId: "s1" }, "tok-sticky-busy");
    expect(busy.status).toBe(409);
    expect(busy.json.blockingTaskId).toBe(longId);
    release2();
    await waitFor(async () => (await get(d2, `/tasks/${longId}`, "tok-sticky-busy")).json.task.status === "done");
    const after = await post(d2, "/ask", { to: "w", prompt: "y", sessionId: "s1" }, "tok-sticky-busy");
    expect(after.status).toBe(200);
  });
});

// ------------------------------------------------- needs_input edges
describe("stress: needs_input double-respond + cancel cleanup", () => {
  function needsDaemon() {
    return createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-ni-stress",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async (_p, prompt) => {
        if (String(prompt).startsWith("need")) return { text: "", needsInput: true, pendingInput: { kind: "permission" } } as any;
        return { text: "final", sessionId: "s1" };
      },
    });
  }
  test("double respond / respond to running+done -> 409; cancel needs_input cleans waiters", async () => {
    const d = needsDaemon();
    const s = await post(d, "/ask", { to: "w", prompt: "need-x", wait: false }, "tok-ni-stress");
    const id = s.json.taskId as string;
    await waitFor(async () => (await get(d, `/tasks/${id}`, "tok-ni-stress")).json.task.status === "needs_input");
    // wait:any wakes immediately on needs_input.
    const w = await post(d, "/tasks/wait", { taskIds: [id], wait: "any", timeoutMs: 1000 }, "tok-ni-stress");
    expect(w.json.tasks[0].status).toBe("needs_input");
    const r1 = await post(d, `/tasks/${id}/respond`, { response: "ok" }, "tok-ni-stress");
    expect(r1.status).toBe(200);
    expect(r1.json.task.status).toBe("done");
    const r2 = await post(d, `/tasks/${id}/respond`, { response: "again" }, "tok-ni-stress");
    expect(r2.status).toBe(409);
    // Respond to a running task -> 409.
    let rel!: () => void;
    const gate = new Promise<void>((r) => (rel = r));
    const d2 = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-ni-run",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => {
        await gate;
        return { text: "t", sessionId: "s" };
      },
    });
    const bg = await post(d2, "/ask", { to: "w", prompt: "bg", wait: false }, "tok-ni-run");
    const bgId = bg.json.taskId as string;
    await waitFor(async () => (await get(d2, `/tasks/${bgId}`, "tok-ni-run")).json.task.status === "running");
    const bad = await post(d2, `/tasks/${bgId}/respond`, { response: "x" }, "tok-ni-run");
    expect(bad.status).toBe(409);
    rel();
    await waitFor(async () => (await get(d2, `/tasks/${bgId}`, "tok-ni-run")).json.task.status === "done");
    const doneResp = await post(d2, `/tasks/${bgId}/respond`, { response: "x" }, "tok-ni-run");
    expect(doneResp.status).toBe(409);

    // Cancel a needs_input task with a live waiter: the original wait:true
    // ask settles (rejects) instead of hanging on a cleaned-up waiter.
    const d3 = needsDaemon();
    const askP = d3.ask("w", "need-y", { wait: true });
    const settledP = askP.then(
      () => "resolved" as const,
      (e) => e as Error,
    );
    await waitFor(async () => [...d3.tasks.values()].some((t) => t.status === "needs_input"), 5000);
    const id3 = [...d3.tasks.values()].find((t) => t.status === "needs_input")!.id;
    const c1 = await post(d3, `/tasks/${id3}/cancel`, {}, "tok-ni-stress");
    expect(c1.json.task.status).toBe("cancelled");
    const settled = await Promise.race([settledP, sleep(5000).then(() => "timeout" as const)]);
    expect(settled).not.toBe("timeout");
    expect(String((settled as Error)?.message ?? settled)).toMatch(/abort|cancel/i);
    const wAfter = await post(d3, "/tasks/wait", { taskIds: [id3], wait: "any", timeoutMs: 500 }, "tok-ni-stress");
    expect(wAfter.json.tasks[0].status).toBe("cancelled");
    const rAfter = await post(d3, `/tasks/${id3}/respond`, { response: "x" }, "tok-ni-stress");
    expect(rAfter.status).toBe(409);
  });
});

// ------------------------------------- pull-loop permission/elicit + crash
describe("stress: pull-loop permission/elicit e2e + crash recovery", () => {
  test("peer POST /join/permission blocks -> owner respond -> worker gets decision, turn finishes", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-pull-e2e", configPath: tmpConfig() });
    const transport = new HttpPullAcpTransport("worker1");
    (d.peers as any).set("worker1", {
      id: "worker1",
      kind: "acp",
      inbound: true,
      pull: true,
      busy: 0,
      semActive: 0,
      semQueue: [],
      pullTransport: transport,
      inboundOpen: true,
    });
    const clientP = (async () => {
      const c = new AcpClient(transport);
      (d.peers.get("worker1") as any).client = c;
      return c;
    })();
    void clientP;
    // Worker simulator: answer daemon outbound frames.
    let promptSeen = false;
    const worker = (async () => {
      const t0 = Date.now();
      for (let i = 0; i < 800; i++) {
        for (const m of transport.outbound.splice(0)) {
          const msg: any = m;
          if (msg.id === undefined || msg.id === null) continue;
          if (msg.method === "initialize") {
            transport.deliver({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: 1 } });
          } else if (msg.method === "session/new") {
            transport.deliver({ jsonrpc: "2.0", id: msg.id, result: { sessionId: "sess-e2e" } });
          } else if (msg.method === "session/prompt") {
            promptSeen = true;
            // Ask for permission via blocking HTTP POST (peer-initiated).
            const permP = d.handleFetch(
              new Request("http://daemon/join/permission/req-1", {
                method: "POST",
                headers: { "content-type": "application/json", authorization: "Bearer tok-pull-e2e" },
                body: JSON.stringify({ peerId: "worker1", tool: "write", path: "/tmp/x" }),
              }),
            );
            const permRes = await permP;
            expect(permRes.status).toBe(200);
            const decision: any = await permRes.json();
            expect(decision.result).toBe("go-ahead");
            transport.deliver({
              jsonrpc: "2.0",
              method: "session/update",
              params: { sessionId: "sess-e2e", update: { sessionUpdate: "agent_message_chunk", content: { text: "did-it" } } },
            });
            transport.deliver({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } });
          } else {
            transport.deliver({ jsonrpc: "2.0", id: msg.id, result: {} });
          }
        }
        if (Date.now() - t0 > 12000) break;
        await sleep(10);
        const cur = d.tasks.size ? [...d.tasks.values()][0] : undefined;
        if (cur && cur.status === "done") break;
      }
    })();
    void worker.catch(() => {});
    const asked = await post(d, "/ask", { to: "worker1", prompt: "do work", wait: false }, "tok-pull-e2e");
    expect(asked.status).toBe(200);
    const taskId = asked.json.taskId as string;
    try {
      await waitFor(async () => promptSeen, 5000);
      await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-pull-e2e")).json.task.status === "needs_input", 8000);
      const waited = await post(d, "/tasks/wait", { taskIds: [taskId], wait: "any", timeoutMs: 1000 }, "tok-pull-e2e");
      expect(waited.json.tasks[0].status).toBe("needs_input");
      const resp = await post(d, `/tasks/${taskId}/respond`, { response: "go-ahead" }, "tok-pull-e2e");
      expect(resp.status).toBe(200);
      await worker;
      await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-pull-e2e")).json.task.status === "done", 8000);
      const done = await get(d, `/tasks/${taskId}`, "tok-pull-e2e");
      expect(done.json.task.text).toBe("did-it");
    } finally {
      // Release a still-blocked join POST on failure: cancelling settles
      // the pending waiter; the worker rejection stays suppressed here.
      await post(d, `/tasks/${taskId}/cancel`, {}, "tok-pull-e2e").catch(() => {});
      await worker.catch(() => {});
    }
  }, 60_000);

  test("elicit variant resolves the same way", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-elicit", configPath: tmpConfig() });
    const transport = new HttpPullAcpTransport("workerE");
    (d.peers as any).set("workerE", {
      id: "workerE",
      kind: "acp",
      inbound: true,
      pull: true,
      busy: 0,
      semActive: 0,
      semQueue: [],
      pullTransport: transport,
      inboundOpen: true,
    });
    (d.peers.get("workerE") as any).client = new AcpClient(transport);
    const worker = (async () => {
      for (let i = 0; i < 800; i++) {
        for (const m of transport.outbound.splice(0)) {
          const msg: any = m;
          if (msg.id === undefined || msg.id === null) continue;
          if (msg.method === "initialize") transport.deliver({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: 1 } });
          else if (msg.method === "session/new") transport.deliver({ jsonrpc: "2.0", id: msg.id, result: { sessionId: "sess-el" } });
          else if (msg.method === "session/prompt") {
            const p = await d.handleFetch(
              new Request("http://daemon/join/elicit/req-el", {
                method: "POST",
                headers: { "content-type": "application/json", authorization: "Bearer tok-elicit" },
                body: JSON.stringify({ peerId: "workerE", message: "name?" }),
              }),
            );
            expect(p.status).toBe(200);
            expect((await p.json()).result).toBe("bob");
            transport.deliver({
              jsonrpc: "2.0",
              method: "session/update",
              params: { sessionId: "sess-el", update: { sessionUpdate: "agent_message_chunk", content: { text: "hi bob" } } },
            });
            transport.deliver({ jsonrpc: "2.0", id: msg.id, result: { stopReason: "end_turn" } });
          } else transport.deliver({ jsonrpc: "2.0", id: msg.id, result: {} });
        }
        await sleep(10);
        const cur = [...d.tasks.values()][0];
        if (cur && cur.status === "done") break;
      }
    })();
    void worker.catch(() => {});
    const asked = await post(d, "/ask", { to: "workerE", prompt: "greet", wait: false }, "tok-elicit");
    const taskId = asked.json.taskId as string;
    try {
      await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-elicit")).json.task.status === "needs_input", 8000);
      const resp = await post(d, `/tasks/${taskId}/respond`, { response: "bob" }, "tok-elicit");
      expect(resp.status).toBe(200);
      await worker;
      await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-elicit")).json.task.status === "done", 8000);
    } finally {
      // Same failure-path cleanup as the permission test above.
      await post(d, `/tasks/${taskId}/cancel`, {}, "tok-elicit").catch(() => {});
      await worker.catch(() => {});
    }
  }, 60_000);

  test("disconnect fails in-flight fast; bye + re-poll reconnects and the next turn completes", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-re", configPath: tmpConfig() });
    const H = async (method: string, path: string, body?: any) => {
      const res = await d.handleFetch(
        new Request(`http://daemon${path}`, {
          method,
          headers: { "content-type": "application/json", authorization: "Bearer tok-re" },
          body: body === undefined ? undefined : JSON.stringify(body),
        }),
      );
      return { status: res.status, json: await res.json() };
    };
    // Unknown pull worker: the owner ask 404s before its first poll.
    const pre = await post(d, "/ask", { to: "w", prompt: "hi", wait: false }, "tok-re");
    expect(pre.status).toBe(404);
    // First authorized poll registers the pull peer (no d.peers writes) and
    // shows it online in the roster.
    const poll0 = await H("GET", "/join/next?id=w");
    expect(poll0.status).toBe(200);
    const agents = await get(d, "/agents", "tok-re");
    expect((agents.json.agents as any[]).some((x) => x.id === "w")).toBe(true);

    // Phase 1: a hung turn fails fast on bye (no manual state resets).
    const hung = await post(d, "/ask", { to: "w", prompt: "hang", wait: false }, "tok-re");
    expect(hung.status).toBe(200);
    const hungId = hung.json.taskId as string;
    await sleep(300); // let the turn reach the (unanswered) worker
    const bye = await H("POST", "/join/bye", { id: "w" });
    expect(bye.status).toBe(200);
    await waitFor(async () => (await get(d, `/tasks/${hungId}`, "tok-re")).json.task.status === "cancelled", 5000);
    // The pending turn settled immediately, while presence still shows the
    // worker online through the grace window (no re-poll yet).
    expect((await get(d, "/agents", "tok-re")).json.agents.find((x: any) => x.id === "w")?.status).toBe("online");

    // Phase 2: re-poll reconnects through daemon state (fresh poll proves
    // liveness and swaps in a live transport); then drive a full turn over
    // HTTP only and assert the old turn stayed settled.
    const re = await H("GET", "/join/next?id=w");
    expect(re.status).toBe(200);
    const asked = await post(d, "/ask", { to: "w", prompt: "again", wait: false }, "tok-re");
    expect(asked.status).toBe(200);
    const taskId = asked.json.taskId as string;
    const worker = (async () => {
      for (let i = 0; i < 400; i++) {
        const r = await H("GET", "/join/next?id=w");
        for (const m of (r.json as any).messages ?? []) {
          if (m.id === undefined || m.id === null) continue;
          if (m.method === "initialize") await H("POST", `/join/reply/${m.id}`, { result: { protocolVersion: 1 } });
          else if (m.method === "session/new") await H("POST", `/join/reply/${m.id}`, { result: { sessionId: "s-re" } });
          else if (m.method === "session/prompt") {
            await H("POST", "/join/update", {
              sessionId: "s-re",
              update: { sessionUpdate: "agent_message_chunk", content: { text: "back" } },
            });
            await H("POST", `/join/reply/${m.id}`, { result: { stopReason: "end_turn" } });
          } else await H("POST", `/join/reply/${m.id}`, { result: {} });
        }
        const cur = await get(d, `/tasks/${taskId}`, "tok-re");
        if (cur.json.task.status === "done") break;
        await sleep(10);
      }
    })();
    await worker;
    await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-re")).json.task.status === "done", 10000);
    const done = await get(d, `/tasks/${taskId}`, "tok-re");
    expect(done.json.task.text).toBe("back");
    // The old turn stayed settled (not resurrected by the reconnect).
    expect((await get(d, `/tasks/${hungId}`, "tok-re")).json.task.status).toBe("cancelled");
  }, 30_000);
});

// ------------------------------------------------- security & fuzz
describe("stress: paired isolation + browser WS + fuzz", () => {
  async function paired(): Promise<{ d: Daemon; tokA: string; tokB: string; taskA: string }> {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-iso",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "hi", sessionId: "s" }),
    });
    const mk = async (id: string) => {
      const s = await post(d, "/pair/start", {}, "tok-iso");
      const l = await post(d, `/pair/${s.json.code}`, { id });
      return l.json.token as string;
    };
    const tokA = await mk("peer-a");
    const tokB = await mk("peer-b");
    await post(d, "/allow", { id: "peer-a", agents: ["opencode"], allow: true }, "tok-iso");
    await post(d, "/allow", { id: "peer-b", agents: ["opencode"], allow: true }, "tok-iso");
    const asked = await post(d, "/ask", { to: "opencode", prompt: "hi" }, tokA);
    return { d, tokA, tokB, taskA: asked.json.taskId as string };
  }

  test("peer B cannot wait/respond/cancel/touch peer A tasks+sessions", async () => {
    const { d, tokA, tokB, taskA } = await paired();
    expect((await post(d, "/tasks/wait", { taskIds: [taskA], wait: "any", timeoutMs: 200 }, tokB)).status).toBe(404);
    expect((await post(d, `/tasks/${taskA}/respond`, { response: "x" }, tokB)).status).toBe(404);
    expect((await post(d, `/tasks/${taskA}/cancel`, {}, tokB)).status).toBe(404);
    expect((await get(d, `/tasks/${taskA}`, tokB)).status).toBe(404);
    expect((await get(d, `/tasks/${taskA}`, tokA)).status).toBe(200);
    // Sessions are caller-bound too.
    const created = await post(d, "/sessions/new", { to: "opencode" }, tokA);
    const sid = created.json.sessionId as string;
    expect((await post(d, "/sessions/load", { to: "opencode", sessionId: sid }, tokB)).status).toBe(403);
    expect((await post(d, "/sessions/load", { to: "opencode", sessionId: sid }, tokA)).status).toBe(200);
  });

  test("browser-safe /join: no-hello 4401 fast, malformed 4400, ?token= 401", async () => {
    const d = createDaemon({ autoDiscover: false, authToken: "tok-ws", configPath: tmpConfig(), helloTimeoutMs: 200 });
    const server = d.serve(0);
    try {
      const ws1 = new WebSocket(`ws://127.0.0.1:${server.port}/join`);
      const code1 = await new Promise<number>((resolve) => {
        ws1.onclose = (ev) => resolve((ev as CloseEvent).code);
        ws1.onerror = () => {};
        setTimeout(() => resolve(-1), 3000);
      });
      expect(code1).toBe(4401);
      const ws2 = new WebSocket(`ws://127.0.0.1:${server.port}/join`);
      const code2 = await new Promise<number>((resolve) => {
        ws2.onopen = () => ws2.send("this is not json{{{");
        ws2.onclose = (ev) => resolve((ev as CloseEvent).code);
        ws2.onerror = () => {};
        setTimeout(() => resolve(-1), 3000);
      });
      expect(code2).toBe(4400);
      const res = await fetch(`http://127.0.0.1:${server.port}/join?token=tok-ws`);
      expect(res.status).toBe(401);
    } finally {
      server.stop();
    }
  });

  test("fuzz: traversal, weird ids, huge bodies/prompts, invalid JSON", async () => {
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-fuzz",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "x", sessionId: "s" }),
    });
    // Weird IDs never 500.
    for (const id of ["..", "../peers", "%2F", "%2e%2e%2fpeers", "", " ", "a/b", "a%2Fb"]) {
      const r = await get(d, `/tasks/${encodeURIComponent(id)}`, "tok-fuzz");
      expect([400, 404]).toContain(r.status);
      const s = await post(d, `/tasks/${encodeURIComponent(id)}/cancel`, {}, "tok-fuzz");
      expect([400, 404]).toContain(s.status);
    }
    // Traversal via normalized path stays auth-gated, never 500.
    const trav = await d.handleFetch(new Request("http://daemon/tasks/../peers"));
    expect([401, 404]).toContain(trav.status);
    // Huge body -> 413.
    const bigBody = await d.handleFetch(
      new Request("http://daemon/ask", {
        method: "POST",
        headers: { "content-type": "application/json", authorization: "Bearer tok-fuzz" },
        body: JSON.stringify({ to: "opencode", prompt: "y".repeat(1_100_000) }),
      }),
    );
    expect(bigBody.status).toBe(413);
    // Huge prompt -> 400.
    const bigPrompt = await post(d, "/ask", { to: "opencode", prompt: "x".repeat(200_001) }, "tok-fuzz");
    expect(bigPrompt.status).toBe(400);
    // Invalid JSON -> 400.
    const badJson = await d.handleFetch(
      new Request("http://daemon/ask", {
        method: "POST",
        headers: { "content-type": "application/json", authorization: "Bearer tok-fuzz" },
        body: "{not json",
      }),
    );
    expect(badJson.status).toBe(400);
    // Unknown paths with/without auth.
    expect((await d.handleFetch(new Request("http://daemon/nope"))).status).toBe(401);
    expect((await get(d, "/nope", "tok-fuzz")).status).toBe(404);
  });
});
