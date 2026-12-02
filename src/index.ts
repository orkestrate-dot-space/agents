#!/usr/bin/env bun
// agents CLI: pair | link | list | ask | mcp | serve | bridge | wrap | verify | add | remove. Auto-starts the daemon.

import { resolve } from "node:path";
import {
  DAEMON_PORT,
  createDaemon,
  daemonBase,
  daemonHealthy,
  defaultCachePath,
  defaultConfigPath,
  ensureDaemon,
  loadConfigFile,
  loadOwnerToken,
  persistConfigPeer,
} from "./daemon";
import { runMcpStdio } from "./mcp";
import { qrText } from "./qr";
import { maybeExpose } from "./tunnel";
import { runWrap } from "./wrap";
import { runBridge } from "./bridge";
import { runVerify } from "./verify";
import { runMechanic } from "@orkestrate/tenon";
import type { PartDef, TenonRuntime } from "@orkestrate/tenon";
import { APP_NAME, agentsLockFile, bootAgentsRuntime, isRepoTrusted, userPartsDir } from "./tenon";
import type { HostApi, TunnelApi } from "./tenon";
import pkg from "../package.json";

const VERSION = (pkg as any)?.version ?? "0.2.0";

const USAGE = `agents ${VERSION} — zero-config multi-agent router (pure ACP + OpenTunnel core)

  agents pair                              start 10-min pairing, print code + URL
  agents link <url> <code> [id]            pair this machine with a daemon, save peer
  agents list                              peer roster with honest status
  agents ask <to> <prompt...> [--no-wait]  sync ask, or async with --no-wait
    [--session <id>]                       continue a session
  agents allow <peerId> <agent...>         let a paired peer ask agents (owner only)
  agents deny <peerId> <agent...>          remove agents from a peer's allow list
  agents revoke <peerId>                   revoke a paired peer token (owner only)
  agents bridge [--worker] [--name <n>] [--extract <p>] [--timeout <ms>] -- <cmd...>
                                           run a CLI as ACP agent (one-shot or pull-loop worker)
  agents wrap [--name <n>] [--extract <p>] [--timeout <ms>] -- <cmd...>
                                           alias of agents bridge (one-shot)
  agents verify <target> | -- <acp-cmd...> ACP TCK: initialize/capabilities/session/prompt/cancel
  agents add <id> --bridge|--wrap [--extract <p>] [--timeout <ms>] -- <cmd...>
                                           add a wrapped/bridged CLI as a peer
  agents add <id> [--description <d>] [--concurrency <n>] -- <acp-cmd...>
  agents add <id> [--description <d>] --http <url> [--token <t>]
  agents add <id> [--description <d>] --ws <url> [--token <t>]
  agents add <id> --worker -- <cmd...>      add a pull-loop worker peer
  agents remove <id> | agents rm <id>      remove a custom peer (owner only)
  agents mcp [--as <caller-id>]            stdio MCP server (4 tools)
  agents serve [--port <n>] [--expose]     run the daemon (auto-started otherwise)
  agents inspect [--json]                tenon slots (live daemon, else local runtime)
  agents eject <slot|part> [--out <f>] [--force]
  agents swap <slot|part> --with <file> [--no-persist] --yes
  agents share <slot|part> [--out <f>] [--force]
  agents trust [dir]                     trust repo layer for Tenon parts
  agents part <add|remove|list|enable|disable|verify> ...
  agents --version | --help
`;

/** Bearer auth for the local daemon (owner token from config/env). */
function ownerHeaders(): Record<string, string> {
  const t = loadOwnerToken();
  return t ? { authorization: `Bearer ${t}` } : {};
}

async function cmdPair(): Promise<void> {
  await ensureDaemon();
  const res = await fetch(daemonBase() + "/pair/start", {
    method: "POST",
    headers: { "content-type": "application/json", ...ownerHeaders() },
    body: "{}",
  });
  const j = (await res.json()) as any;
  if (!res.ok) {
    console.error(`error: ${j.error ?? res.status}`);
    process.exit(1);
  }
  console.log(`code: ${j.code}`);
  console.log(`url: ${j.url}`);
  console.log(`expires: ${new Date(j.expiresAt).toISOString()}`);
  console.log(`on the other machine: agents link ${j.url} ${j.code}`);
  const pairUrl = `agents://pair?url=${encodeURIComponent(j.url)}&code=${j.code}`;
  console.log(`pair_url: ${pairUrl}`);
  console.log(qrText(pairUrl));
}

async function cmdLink(rest: string[]): Promise<void> {
  const [urlRaw, code, id] = rest;
  if (!urlRaw || !code) {
    console.error("usage: agents link <url> <code> [id]");
    process.exit(2);
  }
  const url = urlRaw.replace(/\/$/, "");
  const res = await fetch(`${url}/pair/${encodeURIComponent(code)}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(id ? { id } : {}),
  });
  const j = (await res.json()) as any;
  if (!res.ok) {
    console.error(`error: ${j.error ?? res.status}`);
    process.exit(1);
  }
  // Save the remote daemon as an HTTP peer for future asks.
  const localId = id ?? j.peerId;
  persistConfigPeer(
    { id: `remote-${localId}`, kind: "http", httpUrl: url, httpToken: j.token },
    defaultConfigPath(),
  );
  console.log(`paired as ${j.peerId} (saved peer remote-${localId})`);
}

async function cmdList(): Promise<void> {
  await ensureDaemon();
  const res = await fetch(daemonBase() + "/agents", { headers: { ...ownerHeaders() } });
  const j = (await res.json()) as {
    agents: Array<{ id: string; kind: string; status: string; detail?: string; description?: string }>;
    paired?: Array<{ id: string; allow: string[] }>;
  };
  for (const a of j.agents ?? []) {
    console.log(`${a.id}\t${a.status}\t${a.kind}${a.detail ? "\t" + a.detail : ""}${a.description ? "\t" + a.description : ""}`);
  }
  for (const p of j.paired ?? []) {
    console.log(`allow\t${p.id}\t${(p.allow ?? []).join(",")}`);
  }
}

async function cmdAsk(rest: string[]): Promise<void> {
  let wait = true;
  let sessionId: string | undefined;
  const positional: string[] = [];
  for (let i = 0; i < rest.length; i++) {
    const a = rest[i];
    if (a === "--no-wait" || a === "--wait=false") wait = false;
    else if (a === "--wait" || a === "--wait=true") wait = true;
    else if (a === "--session" && rest[i + 1]) sessionId = rest[++i];
    else if (a.startsWith("--session=")) sessionId = a.slice("--session=".length);
    else positional.push(a);
  }
  const [to, ...promptParts] = positional;
  const prompt = promptParts.join(" ");
  if (!to || !prompt) {
    console.error("usage: agents ask <to> <prompt...> [--no-wait] [--session <id>]");
    process.exit(2);
  }
  await ensureDaemon();
  const res = await fetch(daemonBase() + "/ask", {
    method: "POST",
    headers: { "content-type": "application/json", ...ownerHeaders() },
    body: JSON.stringify({ to, prompt, sessionId, wait, from: "cli" }),
  });
  const j = (await res.json()) as any;
  if (!res.ok) {
    console.error(`error: ${j.error ?? res.status}`);
    process.exit(1);
  }
  if (wait) {
    if (j.status === "needs_input") {
      console.log(JSON.stringify(j));
    } else if (j.text !== undefined) console.log(j.text);
    else console.log(JSON.stringify(j));
  } else {
    console.log(j.taskId);
  }
}

async function cmdAllow(rest: string[], allow: boolean): Promise<void> {
  const [id, ...agents] = rest;
  if (!id || agents.length === 0) {
    console.error(`usage: agents ${allow ? "allow" : "deny"} <peerId> <agent...>`);
    process.exit(2);
  }
  await ensureDaemon();
  const res = await fetch(daemonBase() + "/allow", {
    method: "POST",
    headers: { "content-type": "application/json", ...ownerHeaders() },
    body: JSON.stringify({ id, agents, allow }),
  });
  const j = (await res.json()) as any;
  if (!res.ok) {
    console.error(`error: ${j.error ?? res.status}`);
    process.exit(1);
  }
  console.log(JSON.stringify(j));
}

async function cmdRevoke(rest: string[]): Promise<void> {
  const [id] = rest;
  if (!id) {
    console.error("usage: agents revoke <peerId>");
    process.exit(2);
  }
  await ensureDaemon();
  const res = await fetch(daemonBase() + "/revoke", {
    method: "POST",
    headers: { "content-type": "application/json", ...ownerHeaders() },
    body: JSON.stringify({ id }),
  });
  const j = (await res.json()) as any;
  if (!res.ok) {
    console.error(`error: ${j.error ?? res.status}`);
    process.exit(1);
  }
  console.log(JSON.stringify(j));
}

function hasAgentsBin(): boolean {
  try {
    const found = (Bun as any).which?.("agents");
    if (found) return true;
  } catch {}
  try {
    const r = Bun.spawnSync(["sh", "-c", "command -v agents"]);
    return r.exitCode === 0;
  } catch {
    return false;
  }
}

async function postPeer(body: unknown): Promise<any> {
  await ensureDaemon();
  const res = await fetch(daemonBase() + "/peers", {
    method: "POST",
    headers: { "content-type": "application/json", ...ownerHeaders() },
    body: JSON.stringify(body),
  });
  const j = (await res.json()) as any;
  if (!res.ok) {
    console.error(`error: ${j.error ?? res.status}`);
    process.exit(1);
  }
  return j;
}

function bridgeArgsFor(id: string, worker: boolean, extract?: string, timeout?: string): string[] {
  if (hasAgentsBin()) {
    return [
      "bridge",
      ...(worker ? ["--worker"] : []),
      "--name",
      id,
      ...(extract ? ["--extract", extract] : []),
      ...(timeout ? ["--timeout", String(timeout)] : []),
    ];
  }
  return [
    resolve(import.meta.dir, "index.ts"),
    "bridge",
    ...(worker ? ["--worker"] : []),
    "--name",
    id,
    ...(extract ? ["--extract", extract] : []),
    ...(timeout ? ["--timeout", String(timeout)] : []),
  ];
}

async function cmdAdd(rest: string[]): Promise<void> {
  const [id, ...args] = rest;
  if (!id) {
    console.error(
      "usage: agents add <id> (--bridge|--wrap [--worker] [--extract <p>] [--timeout <ms>] [--description <d>] [--concurrency <n>] -- <cmd...> | -- <acp-cmd...> | --http <url> [--token <t>] | --ws <url> [--token <t>])",
    );
    process.exit(2);
  }
  if (!/^[a-zA-Z0-9._-]{1,64}$/.test(id)) {
    console.error(`error: invalid peer id: ${id}`);
    process.exit(1);
  }
  const dashIdx = args.indexOf("--");
  const flagPart = dashIdx >= 0 ? args.slice(0, dashIdx) : args;
  const cmd = dashIdx >= 0 ? args.slice(dashIdx + 1) : [];
  const getFlag = (name: string): string | undefined => {
    for (let i = 0; i < flagPart.length; i++) {
      const a = flagPart[i];
      if (a === `--${name}`) return flagPart[++i];
      if (a.startsWith(`--${name}=`)) return a.slice(name.length + 3);
    }
    return undefined;
  };
  const hasFlag = (name: string): boolean => flagPart.includes(`--${name}`);
  const description = getFlag("description");
  const concRaw = getFlag("concurrency");
  const concurrency = concRaw !== undefined ? Number(concRaw) : undefined;
  const idleRaw = getFlag("idleTimeoutMs") ?? getFlag("idle-timeout");
  const idleTimeoutMs = idleRaw !== undefined ? Number(idleRaw) : undefined;
  const commonExtra: Record<string, unknown> = {
    ...(description ? { description } : {}),
    ...(typeof concurrency === "number" && Number.isFinite(concurrency) ? { concurrency } : {}),
    ...(typeof idleTimeoutMs === "number" && Number.isFinite(idleTimeoutMs) ? { idleTimeoutMs } : {}),
  };
  // Mode 1: --bridge / --wrap (bridge is canonical; wrap is a backward-compatible alias)
  if (hasFlag("bridge") || hasFlag("wrap")) {
    const extract = getFlag("extract");
    const timeout = getFlag("timeout");
    const worker = hasFlag("worker");
    for (const a of flagPart) {
      if (["--bridge", "--wrap", "--worker"].includes(a)) continue;
      if (a === "--extract" || a.startsWith("--extract=") || a === "--timeout" || a.startsWith("--timeout=")) continue;
      if (a === "--description" || a.startsWith("--description=") || a === "--concurrency" || a.startsWith("--concurrency=")) continue;
      if (a === "--idleTimeoutMs" || a.startsWith("--idleTimeoutMs=") || a === "--idle-timeout" || a.startsWith("--idle-timeout=")) continue;
      console.error(`error: unknown flag for add --bridge: ${a}`);
      process.exit(2);
    }
    if (cmd.length === 0) {
      console.error("usage: agents add <id> --bridge [--worker] [--extract <path>] [--timeout <ms>] -- <command> [args...]");
      process.exit(2);
    }
    let acpCommand: string;
    let acpArgs: string[];
    if (hasAgentsBin()) {
      acpCommand = "agents";
      acpArgs = [...bridgeArgsFor(id, worker, extract, timeout), "--", ...cmd];
    } else {
      acpCommand = process.execPath;
      acpArgs = [...bridgeArgsFor(id, worker, extract, timeout), "--", ...cmd];
    }
    await postPeer({ id, acp: { command: acpCommand, args: acpArgs }, ...commonExtra });
    console.log(`added ${id}`);
    return;
  }
  // Mode 3: --http
  if (args.includes("--http")) {
    let url: string | undefined;
    let token: string | undefined;
    for (let i = 0; i < args.length; i++) {
      const a = args[i];
      if (a === "--http") url = args[++i];
      else if (a.startsWith("--http=")) url = a.slice("--http=".length);
      else if (a === "--token") token = args[++i];
      else if (a.startsWith("--token=")) token = a.slice("--token=".length);
    }
    if (!url) {
      console.error("usage: agents add <id> --http <url> [--token <tok>]");
      process.exit(2);
    }
    await postPeer({ id, http: { url, ...(token ? { token } : {}) }, ...commonExtra });
    console.log(`added ${id}`);
    return;
  }
  // Mode 4: --ws
  if (args.includes("--ws")) {
    let url: string | undefined;
    let token: string | undefined;
    for (let i = 0; i < args.length; i++) {
      const a = args[i];
      if (a === "--ws") url = args[++i];
      else if (a.startsWith("--ws=")) url = a.slice("--ws=".length);
      else if (a === "--token") token = args[++i];
      else if (a.startsWith("--token=")) token = a.slice("--token=".length);
    }
    if (!url) {
      console.error("usage: agents add <id> --ws <url> [--token <tok>]");
      process.exit(2);
    }
    await postPeer({ id, ws: { url, ...(token ? { token } : {}) }, ...commonExtra });
    console.log(`added ${id}`);
    return;
  }
  // Mode 2: -- <acp-cmd...>
  if (cmd.length === 0) {
    console.error(
      "usage: agents add <id> (--bridge [--worker] [--extract <p>] [--timeout <ms>] -- <cmd...> | -- <acp-cmd...> | --http <url> [--token <t>] | --ws <url> [--token <t>])",
    );
    process.exit(2);
  }
  await postPeer({ id, acp: { command: cmd[0], args: cmd.slice(1) }, ...commonExtra });
  console.log(`added ${id}`);
}

async function cmdRemove(rest: string[]): Promise<void> {
  const [id] = rest;
  if (!id) {
    console.error("usage: agents remove <id>");
    process.exit(2);
  }
  await ensureDaemon();
  const res = await fetch(daemonBase() + `/peers/${encodeURIComponent(id)}`, {
    method: "DELETE",
    headers: { ...ownerHeaders() },
  });
  const j = (await res.json()) as any;
  if (!res.ok) {
    console.error(`error: ${j.error ?? res.status}`);
    process.exit(1);
  }
  console.log(`removed ${id}`);
}

async function cmdServe(rest: string[]): Promise<void> {
  let port = DAEMON_PORT;
  let expose = false;
  for (let i = 0; i < rest.length; i++) {
    if (rest[i] === "--port" && rest[i + 1]) port = Number(rest[++i]);
    else if (rest[i].startsWith("--port=")) port = Number(rest[i].slice("--port=".length));
    else if (rest[i] === "--expose") expose = true;
  }
  const d = createDaemon({ layers: true });
  await d.tenonReady.catch(() => {});
  const tunnel = d.tenon.use<TunnelApi>("agents.tunnel");
  const t = await tunnel.expose(port, { expose });
  d.setPublicUrl(t.url);
  const server = d.serve(port);
  const actual = (server as any).port ?? port;
  console.error(`[agents] daemon on http://127.0.0.1:${actual}${t.exposed ? ` (public: ${t.url})` : ""}`);
  const shutdown = async () => {
    try {
      await t.stop();
    } catch {}
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
  await new Promise(() => {});
}

function stubHostApi(): HostApi {
  return {
    configPath: defaultConfigPath(),
    cachePath: defaultCachePath(),
    peers: new Map(),
    peerAllows: new Map(),
    acpAsk: async () => {
      throw new Error("no acp in mechanic runtime");
    },
    httpPost: async () => {
      throw new Error("no http in mechanic runtime");
    },
    getWsClient: async () => {
      throw new Error("no ws in mechanic runtime");
    },
    getPeerClient: () => undefined,
    onPath: () => false,
    loadConfigFile: () => ({ peers: loadConfigFile().peers as any }),
    maybeExpose,
    opts: {},
  };
}

/** Resolve a slot-or-part id to its live runtime entry (suffix match:
 *  `router` -> `agents.router`, `store` -> `agents.store`, etc.). */
export function resolvePartEntry(
  rt: TenonRuntime,
  target: string,
): { def: PartDef; api: unknown } {
  const byId = rt.parts.get(target);
  if (byId) return { def: byId.def, api: byId.next?.api ?? byId.api };
  const pid = rt.slotProvider.get(target);
  if (pid) {
    const e = rt.parts.get(pid);
    if (e) return { def: e.def, api: e.next?.api ?? e.api };
  }
  // Suffix match: `router` matches `agents.router` / `router.direct`.
  for (const e of rt.parts.values()) {
    if (e.def.slot === target || e.def.slot.endsWith(`.${target}`) || e.def.id === target || e.def.id.endsWith(`.${target}`)) {
      return { def: e.def, api: e.next?.api ?? e.api };
    }
  }
  throw new Error(`unknown slot or part "${target}" (see 'agents inspect')`);
}

/** Shared mechanic wiring: user parts dir + lockfile path + project trust. */
export function mechanicBaseOpts(skipConfirm: boolean): {
  cwd: string;
  partsDir: string;
  lockPath: string;
  isMcp: boolean;
  skipConfirm: boolean;
  isTrusted: (cwd: string) => boolean;
  resolveTarget: typeof resolvePartEntry;
} {
  return {
    cwd: process.cwd(),
    partsDir: userPartsDir(),
    lockPath: agentsLockFile(),
    isMcp: false,
    skipConfirm,
    isTrusted: (cwd: string) => isRepoTrusted(APP_NAME, cwd),
    resolveTarget: resolvePartEntry,
  };
}

/** Read-only mechanic commands never require --yes; mutating swap/add/remove do. */
function isReadOnlyMechanic(cmd: string): boolean {
  return cmd === "eject" || cmd === "share" || cmd === "trust" || cmd === "verify" || cmd === "list" || cmd === "inspect";
}

async function cmdInspect(rest: string[]): Promise<void> {
  if (await daemonHealthy()) {
    const res = await fetch(daemonBase() + "/tenon/inspect", { headers: { ...ownerHeaders() } });
    const j = (await res.json()) as any;
    if (!res.ok) {
      console.error(`error: ${j.error ?? res.status}`);
      process.exit(1);
    }
    console.log(JSON.stringify(rest.includes("--json") ? j : (j.parts ?? j), null, 2));
    return;
  }
  const rt = await bootAgentsRuntime(stubHostApi(), { layers: true });
  const r = await runMechanic(rt, APP_NAME, "inspect", [], {
    ...mechanicBaseOpts(true),
    stdout: (s) => console.log(s),
  });
  if (r.code !== 0) process.exit(1);
}

async function cmdMechanic(cmd: string, rest: string[]): Promise<void> {
  const rt = await bootAgentsRuntime(stubHostApi(), { layers: true });
  const live = await daemonHealthy();
  // Pre-resolve suffix targets (router -> agents.router) to canonical slot
  // ids: runtime ejectPart only matches exact slot/part ids.
  const resolvedRest = [...rest];
  if ((cmd === "eject" || cmd === "swap" || cmd === "share" || cmd === "verify") && resolvedRest.length > 0) {
    try {
      const t = resolvedRest[0]!;
      if (!t.startsWith("--")) {
        const entry = resolvePartEntry(rt, t);
        resolvedRest[0] = entry.def.slot;
      }
    } catch {
      // Leave as-is; runMechanic reports the unknown target.
    }
  }
  const r = await runMechanic(rt, APP_NAME, cmd, resolvedRest, {
    ...mechanicBaseOpts(isReadOnlyMechanic(cmd)),
    stdout: (s) => console.log(s),
    cwd: process.cwd(),
    onSwap: live
      ? async (file: string, _def: any, slot: string) => {
          try {
            const res = await fetch(daemonBase() + "/tenon/swap", {
              method: "POST",
              headers: { "content-type": "application/json", ...ownerHeaders() },
              body: JSON.stringify({ file, slot, cwd: process.cwd() }),
            });
            const j = (await res.json()) as any;
            if (!res.ok || j.ok === false) return { ok: false, error: j.error ?? `daemon swap HTTP ${res.status}` };
            return { ok: true };
          } catch (e) {
            return { ok: false, error: (e as Error).message };
          }
        }
      : undefined,
  });
  if (r.code !== 0) process.exit(r.code);
}

async function main(): Promise<void> {
  const [, , cmd, ...rest] = process.argv;
  if (cmd === "--version" || cmd === "-V") {
    console.log(VERSION);
    return;
  }
  if (cmd === "--help" || cmd === "-h" || cmd === "help") {
    console.log(USAGE);
    return;
  }
  if (cmd === "pair") return cmdPair();
  if (cmd === "link") return cmdLink(rest);
  if (cmd === "list") return cmdList();
  if (cmd === "ask") return cmdAsk(rest);
  if (cmd === "allow") return cmdAllow(rest, true);
  if (cmd === "deny") return cmdAllow(rest, false);
  if (cmd === "revoke") return cmdRevoke(rest);
  if (cmd === "bridge") return runBridge(rest);
  if (cmd === "wrap") return runWrap(rest);
  if (cmd === "verify") return runVerify(rest);
  if (cmd === "add") return cmdAdd(rest);
  if (cmd === "remove" || cmd === "rm") return cmdRemove(rest);
  if (cmd === "mcp") return runMcpStdio(rest);
  if (cmd === "serve") return cmdServe(rest);
  if (cmd === "inspect") return cmdInspect(rest);
  if (cmd === "eject" || cmd === "swap" || cmd === "share" || cmd === "trust") return cmdMechanic(cmd, rest);
  if (cmd === "part") {
    const [sub, ...args] = rest;
    if (!sub) {
      console.error("usage: agents part <add|remove|list|enable|disable|verify> ...");
      process.exit(2);
    }
    return cmdMechanic(sub, args);
  }
  console.error(USAGE);
  process.exit(cmd ? 2 : 0);
}

if (import.meta.main) {
  main().catch((e) => {
    console.error(`[agents] ${(e as Error).message}`);
    process.exit(1);
  });
}
