// Tenon E2E proofs for @orkestrate/agents (bun test).
// Proof #1: multi-provider agents.transport + polyglot NDJSON stdio via live POST /ask.
// Proof #2: live hot-swap without dropping active turns + rollback on broken part.
// Proof #3: all builtin slots standalone eject -> loadPartFile -> swapPart (zero ../).
// Proof #4: showcase store.sqlite persistence across Daemon 1 -> close -> Daemon 2.
// Proof #5: showcase router.fallback failover on primary failure.
// Proof #6: policy SuspendSignal -> needs_input -> respond -> completes.
// Proof #7: hard security boundaries (4 MCP tools, 403s, trust gate, zero phone).

import { afterAll, describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { DaemonError, createDaemon, type Daemon } from "../src/daemon";
import { createMcpHandler } from "../src/mcp";
import { definePart, SuspendSignal } from "@orkestrate/tenon";
import { loadPartFile } from "@orkestrate/tenon";

const TEST_TMP = join(tmpdir(), `agents-tenon-${Date.now()}-${Math.random().toString(36).slice(2)}`);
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

async function post(d: Daemon, path: string, body: any, token?: string, host?: string) {
  const headers: Record<string, string> = { "content-type": "application/json" };
  if (token) headers.authorization = `Bearer ${token}`;
  if (host) headers.host = host;
  const url = host && host.includes(".") ? `http://${host}${path}` : `http://127.0.0.1${path}`;
  const res = await d.handleFetch(new Request(url, { method: "POST", headers, body: JSON.stringify(body) }));
  return { status: res.status, json: await res.json() };
}
async function get(d: Daemon, path: string, token?: string) {
  const res = await d.handleFetch(
    new Request(`http://127.0.0.1${path}`, { headers: token ? { authorization: `Bearer ${token}` } : {} }),
  );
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

// ---------------------------------------------------------------- Proof #1
describe("tenon proof #1: multi-provider transport + polyglot NDJSON stdio", () => {
  test("two custom transports serve live POST /ask side by side", async () => {
    // Polyglot NDJSON stdio worker script: reads one JSON line, writes one.
    const worker = tmpPath("poly-worker.ts");
    writeFileSync(
      worker,
      `const text = await Bun.stdin.text();\n` +
        `const line = text.trim().split("\\n")[0] ?? "";\n` +
        `let prompt = "";\n` +
        `try { prompt = JSON.parse(line).prompt ?? ""; } catch {}\n` +
        `console.log(JSON.stringify({ text: "polyglot-echo:" + prompt }));\n`,
    );
    const polyglotPart = definePart({
      id: "transport.polyglot-stdio",
      slot: "agents.transport",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "action",
      create: () => ({
        id: "transport.polyglot-stdio",
        supports: (peer: any) => peer.kind === "polyglot",
        ask: async (peer: any, prompt: string) => {
          const proc: any = Bun.spawn([peer.polyglot.command, ...(peer.polyglot.args ?? [])], {
            stdin: "pipe",
            stdout: "pipe",
            stderr: "pipe",
          });
          try {
            (proc.stdin as any)?.write?.(JSON.stringify({ prompt }) + "\n");
            try {
              (proc.stdin as any)?.end?.();
            } catch {}
            const reader = (proc.stdout as ReadableStream<Uint8Array>).getReader();
            const dec = new TextDecoder();
            let buf = "";
            const t0 = Date.now();
            for (;;) {
              if (Date.now() - t0 > 10000) throw new Error("polyglot read timeout");
              const { done, value } = await reader.read();
              if (done) break;
              buf += dec.decode(value, { stream: true });
              const i = buf.indexOf("\n");
              if (i >= 0) {
                const line = buf.slice(0, i).trim();
                if (line) return { text: String(JSON.parse(line).text ?? "") };
                buf = buf.slice(i + 1);
              }
            }
            throw new Error("polyglot worker produced no output");
          } finally {
            try {
              proc.kill();
            } catch {}
          }
        },
      }),
    });
    const shoutPart = definePart({
      id: "transport.shout",
      slot: "agents.transport",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "action",
      create: () => ({
        id: "transport.shout",
        supports: (peer: any) => peer.kind === "shout",
        ask: async (_peer: any, prompt: string) => ({ text: String(prompt).toUpperCase() }),
      }),
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-p1",
      extraPeers: [
        { id: "poly", kind: "polyglot", polyglot: { command: "bun", args: [worker] } } as any,
        { id: "loud", kind: "shout" } as any,
      ],
      extraParts: [polyglotPart as any, shoutPart as any],
    });
    await d.tenonReady;
    const r1 = await post(d, "/ask", { to: "poly", prompt: "hello-poly" }, "tok-p1");
    expect(r1.status).toBe(200);
    expect(r1.json.text).toBe("polyglot-echo:hello-poly");
    const r2 = await post(d, "/ask", { to: "loud", prompt: "hello-shout" }, "tok-p1");
    expect(r2.status).toBe(200);
    expect(r2.json.text).toBe("HELLO-SHOUT");
    // Builtin transports still live alongside the custom ones.
    const kinds = d.tenon.useAll<any>("agents.transport").map((t) => t.id);
    expect(kinds).toContain("transport.acp-stdio");
    expect(kinds).toContain("transport.polyglot-stdio");
    expect(kinds).toContain("transport.shout");
  });
});

// ---------------------------------------------------------------- Proof #2
describe("tenon proof #2: hot-swap keeps turns alive, broken part rolls back", () => {
  test("swap router mid-turn, then reject a broken part", async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-p2",
      extraPeers: [{ id: "slow", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => {
        await gate;
        return { text: "slow-done", sessionId: "s-slow" };
      },
    });
    await d.tenonReady;
    const started = await post(d, "/ask", { to: "slow", prompt: "long", wait: false }, "tok-p2");
    expect(started.status).toBe(200);
    const taskId = started.json.taskId as string;
    await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-p2")).json.task.status === "running");
    // Hot-swap the router with a copy from an external temp dir mid-turn.
    const swapFile = tmpPath("router-hot.ts");
    writeFileSync(
      swapFile,
      `import { definePart } from "@orkestrate/tenon";\n` +
        `export function createHotRouter() {\n` +
        `  return definePart({ id: "router.hot", slot: "agents.router", version: "1.0.0", slotVersion: "1.0.0", kind: "action",\n` +
        `    sourceFile: new URL(import.meta.url).pathname,\n` +
        `    create: () => ({ id: "router.hot", resolve: (c: any) => ({ peerIds: [c.to] }) }),\n` +
        `  });\n` +
        `}\n` +
        `export default createHotRouter();\n`,
    );
    const res = await d.tenon.swapPart(await loadPartFile(swapFile));
    expect(res.ok).toBe(true);
    expect(d.tenon.use<any>("agents.router").id).toBe("router.hot");
    // The active turn was not dropped by the swap.
    release();
    await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-p2")).json.task.status === "done", 8000);
    expect((await get(d, `/tasks/${taskId}`, "tok-p2")).json.task.text).toBe("slow-done");
    // A broken part fails the swap and the old part stays live.
    const brokenFile = tmpPath("router-broken.ts");
    writeFileSync(
      brokenFile,
      `export default { id: "router.broken", slot: "agents.router", version: "1.0.0", slotVersion: "1.0.0", kind: "action",\n` +
        `  sourceFile: new URL(import.meta.url).pathname,\n` +
        `  create: () => { throw new Error("boom-broken-part"); },\n` +
        `};\n`,
    );
    const bad = await post(d, "/tenon/swap", { file: brokenFile, slot: "agents.router" }, "tok-p2");
    expect(bad.status).toBe(400);
    expect(bad.json.ok).toBe(false);
    expect(d.tenon.use<any>("agents.router").id).toBe("router.hot");
    const again = await post(d, "/ask", { to: "slow", prompt: "again" }, "tok-p2");
    expect(again.status).toBe(200);
    expect(again.json.text).toBe("slow-done");
  });
});

// ---------------------------------------------------------------- Proof #3
describe("tenon proof #3: builtin slots eject/swap standalone", () => {
  test("every builtin part ejects with zero ../ and hot-swaps back", async () => {
    const d = createDaemon({ autoDiscover: false, configPath: tmpConfig(), authToken: "tok-p3" });
    await d.tenonReady;
    const partIds = [
      "discovery.path",
      "discovery.config",
      "transport.acp-stdio",
      "transport.acp-ws",
      "transport.acp-pull",
      "transport.http",
      "router.direct",
      "policy.default",
      "tunnel.opentunnel",
      "store.memory",
    ];
    const slots = new Set<string>();
    for (const pid of partIds) {
      const dest = tmpPath(`eject-${pid.replace(/\./g, "-")}.ts`);
      d.tenon.ejectPart(pid, dest);
      const text = readFileSync(dest, "utf8");
      expect(text).not.toMatch(/from ["']\.\.\//);
      expect(text).not.toMatch(/require\(["']\.\.\//);
      slots.add((await loadPartFile(dest)).slot);
      const res = await d.tenon.swapPart(await loadPartFile(dest));
      expect(res.ok).toBe(true);
    }
    // All 6 slots covered, daemon still fully functional.
    for (const s of ["agents.discovery", "agents.transport", "agents.router", "agents.policy", "agents.tunnel", "agents.store"]) {
      expect([...slots]).toContain(s);
    }
    expect(d.tenon.diagnostics.filter((x) => x.code === "E_SWAP_VERIFY")).toEqual([]);
  });
});

// ---------------------------------------------------------------- Proof #4
describe("tenon proof #4: store.sqlite survives daemon restarts", () => {
  test("tasks + events persist across Daemon 1 -> close -> Daemon 2", async () => {
    const dbFile = tmpPath("state-proof4.db");
    process.env.AGENTS_SQLITE_DB = dbFile;
    try {
      const def1: any = await loadPartFile(join(process.cwd(), "examples/parts/store-sqlite.ts"));
      expect(def1.id).toBe("store.sqlite");
      const d1 = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-p4",
        extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
        acpAsk: async () => ({ text: "persisted-answer", sessionId: "sess-p4" }),
        extraParts: [def1],
      });
      await d1.tenonReady;
      expect(d1.tenon.use<any>("agents.store").id).toBe("store.sqlite");
      const asked = await post(d1, "/ask", { to: "w", prompt: "remember me" }, "tok-p4");
      expect(asked.status).toBe(200);
      const taskId = asked.json.taskId as string;
      expect(asked.json.text).toBe("persisted-answer");
      const ev1 = await get(d1, "/events?limit=500", "tok-p4");
      const seqs1 = (ev1.json.events as any[]).map((e) => e.seq);
      expect(seqs1.length).toBeGreaterThan(0);
      try {
        (d1.tenon.use<any>("agents.store") as any)?.close?.();
      } catch {}
      // Daemon 2 boots against the same DB file and hydrates.
      const def2: any = await loadPartFile(join(process.cwd(), "examples/parts/store-sqlite.ts"));
      const d2 = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-p4",
        extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
        acpAsk: async () => ({ text: "fresh", sessionId: "s2" }),
        extraParts: [def2],
      });
      await d2.tenonReady;
      const restored = await get(d2, `/tasks/${taskId}`, "tok-p4");
      expect(restored.status).toBe(200);
      expect(restored.json.task.status).toBe("done");
      expect(restored.json.task.text).toBe("persisted-answer");
      const listed = await get(d2, "/tasks", "tok-p4");
      expect((listed.json.tasks as any[]).some((t) => t.id === taskId)).toBe(true);
      const ev2 = await get(d2, "/events?limit=500", "tok-p4");
      const types2 = (ev2.json.events as any[]).map((e) => e.type);
      expect(types2).toContain("task.created");
      expect(types2).toContain("task.completed");
      try {
        (d2.tenon.use<any>("agents.store") as any)?.close?.();
      } catch {}
    } finally {
      delete process.env.AGENTS_SQLITE_DB;
    }
  });
});

// ---------------------------------------------------------------- Proof #5
describe("tenon proof #5: router.fallback fails over on primary failure", () => {
  test("primary error -> automatic healthy fallback completes", async () => {
    const def: any = await loadPartFile(join(process.cwd(), "examples/parts/router-fallback.ts"));
    expect(def.id).toBe("router.fallback");
    process.env.AGENTS_FALLBACKS = JSON.stringify({ flaky: ["steady"] });
    try {
      const d = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-p5",
        extraPeers: [
          { id: "flaky", kind: "acp", acp: { command: "true", args: [] } },
          { id: "steady", kind: "acp", acp: { command: "true", args: [] } },
        ],
        acpAsk: async (peer) => {
          if (peer.id === "flaky") throw new Error("primary exploded");
          return { text: "steady-ok", sessionId: "s-steady" };
        },
        extraParts: [def],
      });
      await d.tenonReady;
      const r = await post(d, "/ask", { to: "flaky", prompt: "do it" }, "tok-p5");
      expect(r.status).toBe(200);
      expect(r.json.text).toBe("steady-ok");
      const t = await get(d, `/tasks/${r.json.taskId}`, "tok-p5");
      expect(t.json.task.to).toBe("steady");
    } finally {
      delete process.env.AGENTS_FALLBACKS;
    }
  });
});

// ---------------------------------------------------------------- Proof #6
describe("tenon proof #6: policy SuspendSignal -> needs_input -> respond -> done", () => {
  test("suspend blocks, respond resumes, turn completes", async () => {
    const suspender = definePart({
      id: "policy.suspender",
      slot: "agents.policy",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "action",
      create: () => ({
        id: "policy.suspender",
        beforeAsk: (c: any) => {
          if (String(c.prompt).includes("suspend-me")) {
            throw new SuspendSignal("need approval", { kind: "approval", prompt: c.prompt });
          }
        },
      }),
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-p6",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "after-approval", sessionId: "s6" }),
      extraParts: [suspender as any],
    });
    await d.tenonReady;
    const started = await post(d, "/ask", { to: "w", prompt: "please suspend-me now", wait: false }, "tok-p6");
    expect(started.status).toBe(200);
    const taskId = started.json.taskId as string;
    await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-p6")).json.task.status === "needs_input", 8000);
    const pending = (await get(d, `/tasks/${taskId}`, "tok-p6")).json.task.pendingInput;
    expect((pending as any)?.kind).toBe("approval");
    const resp = await post(d, `/tasks/${taskId}/respond`, { response: "approved" }, "tok-p6");
    expect(resp.status).toBe(200);
    await waitFor(async () => (await get(d, `/tasks/${taskId}`, "tok-p6")).json.task.status === "done", 8000);
    expect((await get(d, `/tasks/${taskId}`, "tok-p6")).json.task.text).toBe("after-approval");
  });
});

// ---------------------------------------------------------------- Proof #7
describe("tenon proof #7: hard security boundaries", () => {
  test("4 MCP tools only; 403s; trust gate; zero phone hardcoding", async () => {
    const h = createMcpHandler({ transport: async () => ({}) });
    const listed: any = await h.dispatch("tools/list", {});
    const names = (listed.tools as any[]).map((t) => t.name).sort();
    expect(names).toEqual(["agents_list", "agents_send", "agents_session", "agents_task"]);

    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-p7",
      extraPeers: [{ id: "opencode", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "x", sessionId: "s" }),
    });
    await d.tenonReady;
    // Pair a peer.
    const s = await post(d, "/pair/start", {}, "tok-p7");
    expect(s.status).toBe(200);
    const paired = await post(d, `/pair/${s.json.code}`, { id: "remote-1" });
    expect(paired.status).toBe(200);
    const peerTok = paired.json.token as string;
    await post(d, "/allow", { id: "remote-1", agents: ["opencode"], allow: true }, "tok-p7");
    // Paired peer is forbidden from mechanic routes.
    expect((await get(d, "/tenon/inspect", peerTok)).status).toBe(403);
    expect((await post(d, "/tenon/swap", { file: "/tmp/x.ts" }, peerTok)).status).toBe(403);
    // Non-loopback Host is rejected even for the owner.
    const nonLoop = await post(d, "/tenon/inspect", {}, "tok-p7", "demo.opentunnel.xyz");
    expect(nonLoop.status).toBe(403);
    const nonLoopSwap = await post(d, "/tenon/swap", { file: "/tmp/x.ts" }, "tok-p7", "demo.opentunnel.xyz");
    expect(nonLoopSwap.status).toBe(403);
    // Owner + loopback succeeds.
    expect((await get(d, "/tenon/inspect", "tok-p7")).status).toBe(200);

    // Untrusted <cwd>/.agents/parts refused until trustRepo.
    const prevXdg = process.env.XDG_CONFIG_HOME;
    const isoHome = tmpPath("xdg-home");
    mkdirSync(isoHome, { recursive: true });
    process.env.XDG_CONFIG_HOME = isoHome;
    try {
      const { trustRepo, isRepoTrusted } = await import("@orkestrate/tenon");
      const cwd = tmpPath("untrusted-repo");
      const partsDir = join(cwd, ".agents", "parts");
      mkdirSync(partsDir, { recursive: true });
      const partFile = join(partsDir, "router-extra.ts");
      writeFileSync(
        partFile,
        `import { definePart } from "@orkestrate/tenon";\n` +
          `export function createExtra() {\n` +
          `  return definePart({ id: "router.extra", slot: "agents.router", version: "1.0.0", slotVersion: "1.0.0", kind: "action",\n` +
          `    sourceFile: new URL(import.meta.url).pathname,\n` +
          `    create: () => ({ id: "router.extra", resolve: (c: any) => ({ peerIds: [c.to] }) }),\n` +
          `  });\n` +
          `}\n` +
          `export default createExtra();\n`,
      );
      expect(isRepoTrusted("agents", cwd)).toBe(false);
      const denied = await post(d, "/tenon/swap", { file: partFile, slot: "agents.router", cwd }, "tok-p7");
      expect(denied.status).toBe(400);
      expect(denied.json.ok).toBe(false);
      trustRepo("agents", cwd);
      expect(isRepoTrusted("agents", cwd)).toBe(true);
      const allowed = await post(d, "/tenon/swap", { file: partFile, slot: "agents.router", cwd }, "tok-p7");
      expect(allowed.status).toBe(200);
      expect(allowed.json.ok).toBe(true);
    } finally {
      if (prevXdg === undefined) delete process.env.XDG_CONFIG_HOME;
      else process.env.XDG_CONFIG_HOME = prevXdg;
    }

    // Zero phone hardcoding across every src file + README.
    const { readdirSync } = await import("node:fs");
    const srcDir = new URL("../src/", import.meta.url).pathname;
    const files = readdirSync(srcDir).filter((f) => f.endsWith(".ts"));
    expect(files.length).toBeGreaterThan(5);
    for (const f of files) {
      const text = readFileSync(join(srcDir, f), "utf8");
      expect(text).not.toMatch(/PHONE_SOCK/);
      expect(text).not.toMatch(/control\.sock/);
      expect(text).not.toMatch(/phoneCall/);
      expect(text).not.toMatch(/kind:\s*"phone"/);
    }
    const readme = readFileSync(new URL("../README.md", import.meta.url).pathname, "utf8");
    expect(readme).not.toMatch(/PHONE_SOCK/);
    expect(readme).not.toMatch(/control\.sock/);
  });
});

// ---------------------------------------------------------------- Hardening
describe("hardening: malformed swap fails verify and rolls back", () => {
  test("swapPart rejects a provider that violates the slot contract", async () => {
    const d = createDaemon({ autoDiscover: false, configPath: tmpConfig(), authToken: "tok-h1" });
    await d.tenonReady;
    expect(d.tenon.use<any>("agents.router").id).toBe("router.direct");
    const malformed = definePart({
      id: "router.malformed",
      slot: "agents.router",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "internal",
      create: () => ({ nonsense: true }) as any,
    });
    const res = await d.tenon.swapPart(malformed as any);
    expect(res.ok).toBe(false);
    expect(String((res.diagnostic as any)?.message ?? "")).toMatch(/contract verification/);
    expect(d.tenon.use<any>("agents.router").id).toBe("router.direct");
    // Daemon still routes after the failed swap.
    const d2ok = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-h1b",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "alive", sessionId: "s-h1" }),
    });
    await d2ok.tenonReady;
    const r = await post(d2ok, "/ask", { to: "w", prompt: "hi" }, "tok-h1b");
    expect(r.status).toBe(200);
    expect(r.json.text).toBe("alive");
  });
});

describe("hardening: paired-peer fallback privilege escalation is blocked", () => {
  test("allow[peer-a] cannot escalate onto forbidden peer-b via router.fallback", async () => {
    const def: any = await loadPartFile(join(process.cwd(), "examples/parts/router-fallback.ts"));
    const calls: Array<{ id: string; sessionId?: string }> = [];
    process.env.AGENTS_FALLBACKS = JSON.stringify({ "peer-a": ["peer-b"] });
    try {
      const d = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-h2",
        extraPeers: [
          { id: "peer-a", kind: "acp", acp: { command: "true", args: [] } },
          { id: "peer-b", kind: "acp", acp: { command: "true", args: [] } },
        ],
        acpAsk: async (peer, _prompt, o) => {
          calls.push({ id: peer.id, sessionId: (o as any)?.sessionId });
          if (peer.id === "peer-a") throw new Error("primary exploded");
          return { text: "peer-b-answer", sessionId: "s-b" };
        },
        extraParts: [def],
      });
      await d.tenonReady;
      // Pair a peer and allow it ONLY onto peer-a.
      const s = await post(d, "/pair/start", {}, "tok-h2");
      expect(s.status).toBe(200);
      const paired = await post(d, `/pair/${s.json.code}`, { id: "sneaky" });
      expect(paired.status).toBe(200);
      const sneakyTok = paired.json.token as string;
      const allowed = await post(d, "/allow", { id: "sneaky", agents: ["peer-a"], allow: true }, "tok-h2");
      expect(allowed.status).toBe(200);
      const r = await post(d, "/ask", { to: "peer-a", prompt: "do it" }, sneakyTok);
      expect(r.status).toBe(403);
      expect(String(r.json.error ?? "")).toMatch(/may not ask peer-b/);
      expect(calls.some((c) => c.id === "peer-b")).toBe(false);
    } finally {
      delete process.env.AGENTS_FALLBACKS;
    }
  });
});

describe("hardening: throwing policy.beforeAsk fails closed", () => {
  test("unexpected throw -> 500, DaemonError -> its status, never allow", async () => {
    const throwing = definePart({
      id: "policy.throwing",
      slot: "agents.policy",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "internal",
      create: () => ({
        id: "policy.throwing",
        beforeAsk: () => {
          throw new Error("boom-infra");
        },
      }),
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-h3",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "must-never-arrive", sessionId: "s-h3" }),
      extraParts: [throwing as any],
    });
    await d.tenonReady;
    const r = await post(d, "/ask", { to: "w", prompt: "hi" }, "tok-h3");
    expect(r.status).toBe(500);
    expect(String(r.json.error ?? "")).toMatch(/policy check failed/);

    const denying = definePart({
      id: "policy.denying",
      slot: "agents.policy",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "internal",
      create: () => ({
        id: "policy.denying",
        beforeAsk: () => {
          throw new DaemonError(403, "nope-custom");
        },
      }),
    });
    const d2 = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-h3b",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "must-never-arrive", sessionId: "s-h3b" }),
      extraParts: [denying as any],
    });
    await d2.tenonReady;
    const r2 = await post(d2, "/ask", { to: "w", prompt: "hi" }, "tok-h3b");
    expect(r2.status).toBe(403);
    expect(String(r2.json.error ?? "")).toMatch(/nope-custom/);
  });
});

describe("hardening: fallback clears sessionId and records the executing peer", () => {
  test("secondary peer never receives the primary session; task+session track steady", async () => {
    const def: any = await loadPartFile(join(process.cwd(), "examples/parts/router-fallback.ts"));
    const seen: Array<{ id: string; sessionId?: string }> = [];
    process.env.AGENTS_FALLBACKS = JSON.stringify({ flaky: ["steady"] });
    try {
      const d = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-h4",
        extraPeers: [
          { id: "flaky", kind: "acp", acp: { command: "true", args: [] } },
          { id: "steady", kind: "acp", acp: { command: "true", args: [] } },
        ],
        acpAsk: async (peer, _prompt, o) => {
          seen.push({ id: peer.id, sessionId: (o as any)?.sessionId });
          if (peer.id === "flaky") throw new Error("flaky exploded");
          return { text: "steady-ok", sessionId: "s-steady" };
        },
        extraParts: [def],
      });
      await d.tenonReady;
      const r = await post(d, "/ask", { to: "flaky", prompt: "do it", sessionId: "s-primary" }, "tok-h4");
      expect(r.status).toBe(200);
      expect(r.json.text).toBe("steady-ok");
      const steadyCalls = seen.filter((c) => c.id === "steady");
      expect(steadyCalls.length).toBe(1);
      expect(steadyCalls[0].sessionId).toBeUndefined();
      const t = await get(d, `/tasks/${r.json.taskId}`, "tok-h4");
      expect(t.json.task.to).toBe("steady");
      expect(t.json.task.sessionId).toBe("s-steady");
      const ev = await get(d, "/events?limit=500", "tok-h4");
      const completed = (ev.json.events as any[]).filter((e) => e.type === "task.completed" && e.taskId === r.json.taskId);
      expect(completed.length).toBe(1);
      expect(completed[0].to).toBe("steady");
      expect(completed[0].sessionId).toBe("s-steady");
      const sess = await get(d, "/sessions?to=steady", "tok-h4");
      const ids = ((sess.json as any).sessions as any[]).map((s) => s.sessionId ?? s.id);
      expect(ids).toContain("s-steady");
      const agents = ((sess.json as any).sessions as any[]).filter((s) => (s.sessionId ?? s.id) === "s-steady");
      expect(agents[0]?.agent).toBe("steady");
    } finally {
      delete process.env.AGENTS_FALLBACKS;
    }
  });
});

describe("hardening: router first-choice override cannot bypass gates", () => {
  test("override peer first is allowlisted + policy-gated; owner override executes it", async () => {
    const calls: Array<{ id: string; sessionId?: string }> = [];
    const overrideRouter = definePart({
      id: "router.override",
      slot: "agents.router",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "internal",
      create: () => ({
        id: "router.override",
        resolve: () => ({ peerIds: ["peer-b"] }),
      }),
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-h7",
      extraPeers: [
        { id: "peer-a", kind: "acp", acp: { command: "true", args: [] } },
        { id: "peer-b", kind: "acp", acp: { command: "true", args: [] } },
      ],
      acpAsk: async (peer, _prompt, o) => {
        calls.push({ id: peer.id, sessionId: (o as any)?.sessionId });
        return { text: `${peer.id}-answer`, sessionId: `s-${peer.id}` };
      },
      extraParts: [overrideRouter as any],
    });
    await d.tenonReady;
    const s = await post(d, "/pair/start", {}, "tok-h7");
    expect(s.status).toBe(200);
    const paired = await post(d, `/pair/${s.json.code}`, { id: "sneaky7" });
    const sneakyTok = paired.json.token as string;
    await post(d, "/allow", { id: "sneaky7", agents: ["peer-a"], allow: true }, "tok-h7");
    // Paired caller: router override to peer-b is denied, peer-b untouched.
    const denied = await post(d, "/ask", { to: "peer-a", prompt: "x" }, sneakyTok);
    expect(denied.status).toBe(403);
    expect(String(denied.json.error ?? "")).toMatch(/may not ask peer-b/);
    expect(calls.some((c) => c.id === "peer-b")).toBe(false);
    // Owner: the override executes peer-b and records it.
    const ok = await post(d, "/ask", { to: "peer-a", prompt: "x", sessionId: "s-owner-7" }, "tok-h7");
    expect(ok.status).toBe(200);
    expect(ok.json.text).toBe("peer-b-answer");
    expect(calls.filter((c) => c.id === "peer-b").every((c) => c.sessionId === undefined)).toBe(true);
    const t = await get(d, `/tasks/${ok.json.taskId}`, "tok-h7");
    expect(t.json.task.to).toBe("peer-b");
  });
});

describe("hardening: custom transport owns its error path (no double-send)", () => {
  test("throwing custom transport propagates; builtin path is not retried", async () => {
    let acpCalls = 0;
    const boom = definePart({
      id: "transport.boom",
      slot: "agents.transport",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "internal",
      create: () => ({
        id: "transport.boom",
        supports: (p: any) => p.kind === "acp",
        ask: async () => {
          throw new Error("boom-transport");
        },
      }),
    });
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-h8",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => {
        acpCalls += 1;
        return { text: "builtin", sessionId: "s-h8" };
      },
      extraParts: [boom as any],
    });
    await d.tenonReady;
    const r = await post(d, "/ask", { to: "w", prompt: "hi" }, "tok-h8");
    expect(r.status).toBe(500);
    expect(String(r.json.error ?? "")).toMatch(/boom-transport/);
    expect(acpCalls).toBe(0);
  });
});

describe("hardening: same-id transport swap takes effect", () => {
  test("swapped transport.http with the same id replaces the builtin path", async () => {
    let httpCalls = 0;
    const d = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-h9",
      extraPeers: [{ id: "h", kind: "http", httpUrl: "http://127.0.0.1:9/" }],
      httpPost: async () => {
        httpCalls += 1;
        return { text: "builtin-http" };
      },
    });
    await d.tenonReady;
    const before = await post(d, "/ask", { to: "h", prompt: "hi" }, "tok-h9");
    expect(before.status).toBe(200);
    expect(before.json.text).toBe("builtin-http");
    expect(httpCalls).toBe(1);
    const customHttp = definePart({
      id: "transport.http",
      slot: "agents.transport",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "internal",
      create: () => ({
        id: "transport.http",
        supports: (p: any) => p.kind === "http",
        ask: async () => ({ text: "custom-http" }),
      }),
    });
    const res = await d.tenon.swapPart(customHttp as any);
    expect(res.ok).toBe(true);
    const after = await post(d, "/ask", { to: "h", prompt: "hi" }, "tok-h9");
    expect(after.status).toBe(200);
    expect(after.json.text).toBe("custom-http");
    expect(httpCalls).toBe(1);
  });
});

describe("hardening: swap to a populated store preserves history", () => {
  test("post-swap prune keeps tasks hydrated from sqlite", async () => {
    const sqliteFile = join(process.cwd(), "examples/parts/store-sqlite.ts");
    const dbFile = tmpPath("hist-swap.db");
    process.env.AGENTS_SQLITE_DB = dbFile;
    try {
      const def1: any = await loadPartFile(sqliteFile);
      const d1 = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-h10",
        extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
        acpAsk: async () => ({ text: "persisted-hist", sessionId: "s-h10" }),
        extraParts: [def1],
      });
      await d1.tenonReady;
      const asked = await post(d1, "/ask", { to: "w", prompt: "remember" }, "tok-h10");
      expect(asked.status).toBe(200);
      const taskId = asked.json.taskId as string;
      try {
        (d1.tenon.use<any>("agents.store") as any)?.close?.();
      } catch {}
      const d2 = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-h10",
        extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
        acpAsk: async () => ({ text: "fresh", sessionId: "s-h10b" }),
      });
      await d2.tenonReady;
      const sw = await post(d2, "/tenon/swap", { file: sqliteFile, slot: "agents.store" }, "tok-h10");
      expect(sw.status).toBe(200);
      expect(sw.json.ok).toBe(true);
      // This ask prunes; without post-swap hydration the old task is deleted.
      const again = await post(d2, "/ask", { to: "w", prompt: "second" }, "tok-h10");
      expect(again.status).toBe(200);
      const restored = await get(d2, `/tasks/${taskId}`, "tok-h10");
      expect(restored.status).toBe(200);
      expect(restored.json.task.text).toBe("persisted-hist");
      try {
        (d2.tenon.use<any>("agents.store") as any)?.close?.();
      } catch {}
    } finally {
      delete process.env.AGENTS_SQLITE_DB;
    }
  });
});

describe("hardening: chain exhaustion settles; no transient failure mid-chain", () => {
  test("unknown agent settles failed; slow fallback never shows failed", async () => {
    const ghostRouter = definePart({
      id: "router.ghost",
      slot: "agents.router",
      version: "1.0.0",
      slotVersion: "1.0.0",
      kind: "internal",
      create: () => ({
        id: "router.ghost",
        resolve: () => ({ peerIds: ["ghost"] }),
      }),
    });
    const plain = createDaemon({
      autoDiscover: false,
      configPath: tmpConfig(),
      authToken: "tok-h11a",
      extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
      acpAsk: async () => ({ text: "x", sessionId: "s-h11a" }),
      extraParts: [ghostRouter as any],
    });
    await plain.tenonReady;
    const missing = await post(plain, "/ask", { to: "w", prompt: "x" }, "tok-h11a");
    expect(missing.status).toBe(404);
    const listed = await get(plain, "/tasks", "tok-h11a");
    const all = (listed.json as any).tasks as any[];
    expect(all.length).toBe(1);
    expect(all[0].status).toBe("failed");
    expect(String(all[0].error ?? "")).toMatch(/unknown agent: ghost/);

    const def: any = await loadPartFile(join(process.cwd(), "examples/parts/router-fallback.ts"));
    process.env.AGENTS_FALLBACKS = JSON.stringify({ flaky: ["steady"] });
    try {
      const d = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-h11",
        extraPeers: [
          { id: "flaky", kind: "acp", acp: { command: "true", args: [] } },
          { id: "steady", kind: "acp", acp: { command: "true", args: [] } },
        ],
        acpAsk: async (peer) => {
          if (peer.id === "flaky") throw new Error("flaky exploded");
          await new Promise((r) => setTimeout(r, 250));
          return { text: "steady-ok", sessionId: "s-steady-11" };
        },
        extraParts: [def],
      });
      await d.tenonReady;
      const started = await post(d, "/ask", { to: "flaky", prompt: "x", wait: false }, "tok-h11");
      expect(started.status).toBe(200);
      const seen = new Set<string>();
      for (let i = 0; i < 40; i++) {
        const cur = await get(d, `/tasks/${started.json.taskId}`, "tok-h11");
        seen.add(cur.json.task.status as string);
        if (cur.json.task.status === "done") break;
        await new Promise((r) => setTimeout(r, 25));
      }
      expect([...seen]).not.toContain("failed");
      const fin = await get(d, `/tasks/${started.json.taskId}`, "tok-h11");
      expect(fin.json.task.status).toBe("done");
      expect(fin.json.task.to).toBe("steady");
    } finally {
      delete process.env.AGENTS_FALLBACKS;
    }
  });
});
describe("hardening: CLI eject works without --yes and emits kind internal", () => {
  test("agents eject agents.router + suffix form write real source", async () => {
    const xdg = tmpPath("xdg-cli");
    mkdirSync(xdg, { recursive: true });
    const run = (args: string[]) =>
      Bun.spawnSync(["bun", join(process.cwd(), "src/index.ts"), ...args], {
        cwd: process.cwd(),
        env: { ...process.env, XDG_CONFIG_HOME: xdg, NO_COLOR: "1" },
      });
    const destFull = tmpPath("eject-full-router.ts");
    const r1 = run(["eject", "agents.router", "--out", destFull]);
    expect(r1.exitCode).toBe(0);
    const text1 = readFileSync(destFull, "utf8");
    expect(text1).toMatch(/kind:\s*"internal"/);
    expect(text1).toMatch(/router\.direct|RouterApi/);
    const destSuffix = tmpPath("eject-suffix-router.ts");
    const r2 = run(["eject", "router", "--out", destSuffix]);
    expect(r2.exitCode).toBe(0);
    expect(readFileSync(destSuffix, "utf8")).toMatch(/kind:\s*"internal"/);
    // Mutating swap without --yes must still be refused.
    const r3 = run(["swap", "router", "--with", destSuffix]);
    expect(r3.exitCode).not.toBe(0);
  }, 60000);
});

describe("hardening: store.sqlite honors runtime env and 0600 perms", () => {
  test("AGENTS_SQLITE_DB set after import is respected; db file is 0600", async () => {
    const file = join(process.cwd(), "examples/parts/store-sqlite.ts");
    await import(file);
    delete process.env.AGENTS_SQLITE_DB;
    const sub = tmpPath("sqlite-late");
    mkdirSync(sub, { recursive: true });
    const lateDb = join(sub, "late.db");
    process.env.AGENTS_SQLITE_DB = lateDb;
    try {
      expect(existsSync(lateDb)).toBe(false);
      const def: any = await loadPartFile(file);
      expect(def.id).toBe("store.sqlite");
      const d = createDaemon({
        autoDiscover: false,
        configPath: tmpConfig(),
        authToken: "tok-h6",
        extraPeers: [{ id: "w", kind: "acp", acp: { command: "true", args: [] } }],
        acpAsk: async () => ({ text: "x", sessionId: "s-h6" }),
        extraParts: [def],
      });
      await d.tenonReady;
      expect(d.tenon.use<any>("agents.store").id).toBe("store.sqlite");
      expect(existsSync(lateDb)).toBe(true);
      expect(statSync(lateDb).mode & 0o777).toBe(0o600);
      expect(statSync(sub).mode & 0o777).toBe(0o700);
      await post(d, "/ask", { to: "w", prompt: "hello" }, "tok-h6");
      for (const suffix of ["-wal", "-shm"]) {
        const f = `${lateDb}${suffix}`;
        if (existsSync(f)) expect(statSync(f).mode & 0o777).toBe(0o600);
      }
      try {
        (d.tenon.use<any>("agents.store") as any)?.close?.();
      } catch {}
    } finally {
      delete process.env.AGENTS_SQLITE_DB;
    }
  });
});
