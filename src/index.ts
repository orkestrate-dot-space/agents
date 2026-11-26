#!/usr/bin/env bun
// agents CLI: pair | link | list | ask | mcp | serve | wrap | add | remove. Auto-starts the daemon.

import { resolve } from "node:path";
import {
  DAEMON_PORT,
  createDaemon,
  daemonBase,
  defaultConfigPath,
  ensureDaemon,
  loadOwnerToken,
  persistConfigPeer,
} from "./daemon";
import { runMcpStdio } from "./mcp";
import { qrText } from "./qr";
import { maybeExpose } from "./tunnel";
import { runWrap } from "./wrap";
import pkg from "../package.json";

const VERSION = (pkg as any)?.version ?? "0.1.0";

const USAGE = `agents ${VERSION} — zero-config multi-agent router (pure ACP + OpenTunnel core)

  agents pair                              start 10-min pairing, print code + URL
  agents link <url> <code> [id]            pair this machine with a daemon, save peer
  agents list                              peer roster with honest status
  agents ask <to> <prompt...> [--no-wait]  sync ask, or async with --no-wait
    [--session <id>]                       continue a session
  agents allow <peerId> <agent...>         let a paired peer ask agents (owner only)
  agents deny <peerId> <agent...>          remove agents from a peer's allow list
  agents revoke <peerId>                   revoke a paired peer token (owner only)
  agents wrap [--name <n>] [--extract <p>] [--timeout <ms>] -- <cmd...>  run as ACP agent on stdio
  agents add <id> --wrap [--extract <p>] [--timeout <ms>] -- <cmd...>
                                           add a wrapped CLI as a peer
  agents add <id> -- <acp-cmd...>          add a local ACP binary as a peer
  agents add <id> --http <url> [--token <t>]  add an HTTP peer
  agents add <id> --ws <url> [--token <t>]    add a WS peer
  agents remove <id> | agents rm <id>      remove a custom peer (owner only)
  agents mcp [--as <caller-id>]            stdio MCP server (2 tools)
  agents serve [--port <n>] [--expose]     run the daemon (auto-started otherwise)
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
    agents: Array<{ id: string; kind: string; status: string; detail?: string }>;
    paired?: Array<{ id: string; allow: string[] }>;
  };
  for (const a of j.agents ?? []) {
    console.log(`${a.id}\t${a.status}\t${a.kind}${a.detail ? "\t" + a.detail : ""}`);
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
    if (j.text !== undefined) console.log(j.text);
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

async function cmdAdd(rest: string[]): Promise<void> {
  const [id, ...args] = rest;
  if (!id) {
    console.error(
      "usage: agents add <id> (--wrap [--extract <p>] [--timeout <ms>] -- <cmd...> | -- <acp-cmd...> | --http <url> [--token <t>] | --ws <url> [--token <t>])",
    );
    process.exit(2);
  }
  if (!/^[a-zA-Z0-9._-]{1,64}$/.test(id)) {
    console.error(`error: invalid peer id: ${id}`);
    process.exit(1);
  }
  // Mode 1: --wrap
  if (args.includes("--wrap")) {
    let extract: string | undefined;
    let timeout: string | undefined;
    const dashIdx = args.indexOf("--");
    const flagPart = dashIdx >= 0 ? args.slice(0, dashIdx) : args;
    const cmd = dashIdx >= 0 ? args.slice(dashIdx + 1) : [];
    for (let i = 0; i < flagPart.length; i++) {
      const a = flagPart[i];
      if (a === "--wrap") continue;
      else if (a === "--extract") extract = flagPart[++i];
      else if (a.startsWith("--extract=")) extract = a.slice("--extract=".length);
      else if (a === "--timeout") timeout = flagPart[++i];
      else if (a.startsWith("--timeout=")) timeout = a.slice("--timeout=".length);
      else {
        console.error(`error: unknown flag for add --wrap: ${a}`);
        process.exit(2);
      }
    }
    if (cmd.length === 0) {
      console.error("usage: agents add <id> --wrap [--extract <path>] [--timeout <ms>] -- <command> [args...]");
      process.exit(2);
    }
    let acpCommand: string;
    let acpArgs: string[];
    if (hasAgentsBin()) {
      acpCommand = "agents";
      acpArgs = [
        "wrap",
        "--name",
        id,
        ...(extract ? ["--extract", extract] : []),
        ...(timeout ? ["--timeout", String(timeout)] : []),
        "--",
        ...cmd,
      ];
    } else {
      acpCommand = process.execPath;
      acpArgs = [
        resolve(import.meta.dir, "index.ts"),
        "wrap",
        "--name",
        id,
        ...(extract ? ["--extract", extract] : []),
        ...(timeout ? ["--timeout", String(timeout)] : []),
        "--",
        ...cmd,
      ];
    }
    await postPeer({ id, acp: { command: acpCommand, args: acpArgs } });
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
    await postPeer({ id, http: { url, ...(token ? { token } : {}) } });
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
    await postPeer({ id, ws: { url, ...(token ? { token } : {}) } });
    console.log(`added ${id}`);
    return;
  }
  // Mode 2: -- <acp-cmd...>
  const dashIdx = args.indexOf("--");
  const cmd = dashIdx >= 0 ? args.slice(dashIdx + 1) : args;
  if (cmd.length === 0) {
    console.error(
      "usage: agents add <id> (--wrap [--extract <p>] [--timeout <ms>] -- <cmd...> | -- <acp-cmd...> | --http <url> [--token <t>] | --ws <url> [--token <t>])",
    );
    process.exit(2);
  }
  await postPeer({ id, acp: { command: cmd[0], args: cmd.slice(1) } });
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
  const d = createDaemon();
  const t = await maybeExpose(port, { expose });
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
  if (cmd === "wrap") return runWrap(rest);
  if (cmd === "add") return cmdAdd(rest);
  if (cmd === "remove" || cmd === "rm") return cmdRemove(rest);
  if (cmd === "mcp") return runMcpStdio(rest);
  if (cmd === "serve") return cmdServe(rest);
  console.error(USAGE);
  process.exit(cmd ? 2 : 0);
}

if (import.meta.main) {
  main().catch((e) => {
    console.error(`[agents] ${(e as Error).message}`);
    process.exit(1);
  });
}
