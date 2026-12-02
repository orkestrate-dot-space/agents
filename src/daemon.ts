// Local daemon: owns peer state, tasks, pairing, and the event log.
// Listens on 127.0.0.1:19888. Auto-started by the CLI / MCP server.
//
// Peers:
// - Local ACP binaries auto-discovered on PATH (opencode, agy, fx).
// - Custom/paired peers from ~/.config/orkestrate/agents.json:
//   stdio ACP ({acp:{command,args}}), ACP-over-WebSocket ({ws:{url,token}}),
//   or plain HTTP POST /ask ({http:{url,token}}).
// - Inbound ACP agents behind NAT: WebSocket GET /join (Bearer auth or
//   first-frame hello.token for headerless browsers; ?token= rejected)
//   plus HTTP pull-loop GET /join/next + POST /join/reply|update|
//   permission|elicit|bye for library-free workers.
// - Outbound exposure of local ACP agents: WebSocket GET /acp?agent=<id>.

import { chmodSync, existsSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { timingSafeEqual } from "node:crypto";
import { dirname, join, resolve } from "node:path";
import { AcpClient, HttpPullAcpTransport, WsAcpTransport, getAcpClient } from "./acp";
import { maybeExpose } from "./tunnel";
import { TenonRuntime, SuspendSignal, loadPartFile } from "@orkestrate/tenon";
import type { PartDef } from "@orkestrate/tenon";
import {
  buildAgentsApp,
  loadLayers,
  isRepoTrusted,
  userPartsDir,
  repoPartsDir,
  agentsLockFile,
  APP_NAME,
} from "./tenon";
import type {
  DiscoveryApi,
  TransportApi,
  RouterApi,
  PolicyApi,
  StoreApi,
  TunnelApi,
  HostApi,
} from "./tenon";

export const DAEMON_HOST = "127.0.0.1";
export const DAEMON_PORT = Number(process.env.AGENTS_PORT ?? "19888");

export function defaultConfigPath(): string {
  return process.env.AGENTS_CONFIG ?? `${process.env.HOME ?? "/root"}/.config/orkestrate/agents.json`;
}

export function defaultCachePath(): string {
  if (process.env.AGENTS_CACHE) return process.env.AGENTS_CACHE;
  return join(dirname(defaultConfigPath()), "cache.json");
}

export const MAX_TRACE_HOPS = 3;

/** Builtin transport part ids: runPeer only delegates to non-builtin matches. */
const BUILTIN_TRANSPORT_IDS = new Set([
  "transport.acp-stdio",
  "transport.acp-ws",
  "transport.acp-pull",
  "transport.http",
]);

export type PeerKind = "acp" | "http" | "ws" | (string & {});
export type PeerStatus = "online" | "busy" | "offline" | "ready";

export interface AcpRef {
  command: string;
  args: string[];
}
export interface WsRef {
  url: string;
  token?: string;
}
export interface PeerDef {
  id: string;
  kind: PeerKind;
  acp?: AcpRef;
  ws?: WsRef;
  httpUrl?: string;
  httpToken?: string;
  /** Human/agent-readable routing signal surfaced in agents_list. */
  description?: string;
  /** Max parallel turns. Default 1 for inbound/pull workers, unlimited for native ACP. */
  concurrency?: number;
  idleTimeoutMs?: number;
  /** Static capability declarations (merged with probed agentCapabilities). */
  capabilities?: string[];
  /** Static config options advertised for the peer. */
  configOptions?: Record<string, unknown>;
  /** Static auth methods advertised for the peer. */
  authMethods?: unknown[];
}

export interface AgentInfo {
  id: string;
  kind: PeerKind;
  status: PeerStatus;
  detail?: string;
  description?: string;
  capabilities?: string[];
}

export type TaskStatus = "running" | "done" | "failed" | "cancelled" | "needs_input";
export interface Task {
  id: string;
  to: string;
  prompt: string;
  sessionId?: string;
  status: TaskStatus;
  text?: string;
  error?: string;
  trace: string[];
  /** Authenticated caller that created the task: "owner" or a paired peerId. */
  caller: string;
  createdAt: number;
  updatedAt: number;
  /** Set while status === 'needs_input' (permission/elicitation pending). */
  pendingInput?: unknown;
  /** Compact toolCalls summaries collected during the turn. */
  toolCalls?: unknown[];
  /** Verbose toolCalls (rawInput/rawOutput/diffs) — returned on ?verbose=1. */
  toolCallsVerbose?: unknown[];
  sessionReused?: boolean;
}

export interface EventEntry {
  seq: number;
  ts: number;
  type: string;
  [k: string]: unknown;
}

export class DaemonError extends Error {
  status: number;
  data?: Record<string, unknown>;
  constructor(status: number, message: string, data?: Record<string, unknown>) {
    super(message);
    this.status = status;
    this.data = data;
  }
}

export type AcpAskFn = (
  peer: PeerDef,
  prompt: string,
  opts: { sessionId?: string; signal?: AbortSignal; blocks?: unknown[]; config?: Record<string, unknown>; meta?: Record<string, unknown> },
) => Promise<{ text: string; sessionId?: string; toolCalls?: unknown[]; toolCallsVerbose?: unknown[]; needsInput?: boolean; pendingInput?: unknown } | { text: string; sessionId: string }>;
export type HttpPostFn = (url: string, body: any, signal?: AbortSignal, token?: string) => Promise<any>;

export interface DaemonOptions {
  autoDiscover?: boolean;
  extraPeers?: PeerDef[];
  hasOpencode?: boolean;
  hasAgy?: boolean;
  hasFx?: boolean;
  has?: Record<string, boolean>;
  acpAsk?: AcpAskFn;
  httpPost?: HttpPostFn;
  authToken?: string;
  publicUrl?: string;
  configPath?: string;
  cachePath?: string;
  /** WS /join hello timeout ms (default 5000). Lower in tests. */
  helloTimeoutMs?: number;
  /** Load user/repo Tenon layers on boot. Default false (unit-test isolation). */
  layers?: boolean;
  /** Extra Tenon parts mounted after builtins (custom transports/routers/stores). */
  extraParts?: PartDef[];
}

interface PeerState extends PeerDef {
  busy: number;
  lastFailure?: string;
  lastFailureAt?: number;
  /** Live ACP client for inbound (/join) peers. */
  client?: AcpClient;
  /** True while the inbound socket is open. */
  inboundOpen?: boolean;
  /** True for HTTP pull-loop peers (polled via GET /join/next). */
  pull?: boolean;
  pullTransport?: HttpPullAcpTransport;
  /** Timestamp of the last /join/bye: presence stays online through the
   * grace window even though dispatch eligibility ends immediately. */
  byeAt?: number;
  lastPollAt?: number;
  /** FIFO semaphore for concurrency. */
  semActive?: number;
  semQueue?: Array<() => void>;
}

function onPath(cmd: string): boolean {
  try {
    const found =
      (Bun as any).which?.(cmd) ??
      (() => {
        const r = Bun.spawnSync(["sh", "-c", `command -v ${cmd}`]);
        return r.exitCode === 0 ? r.stdout.toString().trim() : null;
      })();
    return !!found;
  } catch {
    return false;
  }
}

export function parseCustomPeers(jsonText: string): PeerDef[] {
  let j: any;
  try {
    j = JSON.parse(jsonText);
  } catch {
    return [];
  }
  const arr = Array.isArray(j) ? j : (j.peers ?? []);
  if (!Array.isArray(arr)) return [];
  const out: PeerDef[] = [];
  for (const p of arr) {
    if (!p || typeof p.id !== "string") continue;
    const extra: Partial<PeerDef> = {};
    if (typeof p.description === "string") extra.description = p.description;
    if (typeof p.concurrency === "number") extra.concurrency = p.concurrency;
    if (typeof p.idleTimeoutMs === "number") extra.idleTimeoutMs = p.idleTimeoutMs;
    if (Array.isArray(p.capabilities)) extra.capabilities = p.capabilities.filter((x: unknown) => typeof x === "string");
    if (p.configOptions && typeof p.configOptions === "object") extra.configOptions = p.configOptions;
    if (Array.isArray(p.authMethods)) extra.authMethods = p.authMethods;
    // Bridge/worker peers persist as plain acp commands.
    if (p.acp && typeof p.acp.command === "string") {
      out.push({ id: p.id, kind: "acp", acp: { command: p.acp.command, args: p.acp.args ?? [] }, ...extra });
    } else if (p.bridge && typeof p.bridge.command === "string") {
      out.push({ id: p.id, kind: "acp", acp: { command: p.bridge.command, args: p.bridge.args ?? [] }, ...extra });
    } else if (p.ws && typeof p.ws.url === "string") {
      out.push({ id: p.id, kind: "ws", ws: { url: p.ws.url, token: p.ws.token }, ...extra });
    } else if (p.http && typeof p.http.url === "string") {
      out.push({ id: p.id, kind: "http", httpUrl: p.http.url, httpToken: p.http.token, ...extra });
    }
  }
  return out;
}

interface PairedPeer {
  id: string;
  token: string;
  /** Agent ids this peer may ask. Missing/empty = may ask nothing. */
  allow?: string[];
}

interface ConfigFile {
  peers: PeerDef[];
  serverToken: string;
  paired: PairedPeer[];
}

function cleanAllowList(v: unknown): string[] | undefined {
  if (!Array.isArray(v)) return undefined;
  const out = v.filter((x): x is string => typeof x === "string");
  return out;
}

export function loadConfigFile(configPath = defaultConfigPath()): ConfigFile {
  const empty: ConfigFile = { peers: [], serverToken: "", paired: [] };
  try {
    if (!existsSync(configPath)) return empty;
    const j = JSON.parse(readFileSync(configPath, "utf8"));
    return {
      peers: parseCustomPeers(JSON.stringify(j)),
      serverToken: typeof j.serverToken === "string" ? j.serverToken : "",
      paired: Array.isArray(j.paired)
        ? j.paired
            .filter((p: any) => p && typeof p.id === "string" && typeof p.token === "string")
            .map((p: any) => ({
              id: p.id,
              token: p.token,
              ...(cleanAllowList(p.allow) ? { allow: cleanAllowList(p.allow) } : {}),
            }))
        : [],
    };
  } catch {
    return empty;
  }
}

export function loadCustomPeers(configPath = defaultConfigPath()): PeerDef[] {
  return loadConfigFile(configPath).peers;
}

/** Owner token local clients use for `Authorization: Bearer` to the daemon.
 *  Prefers AGENTS_TOKEN env (also honored by the daemon), else the persisted
 *  `serverToken` in the config file. Returns "" when the config is missing
 *  or corrupt (a corrupt config is never auto-minted/overwritten). */
export function loadOwnerToken(configPath = defaultConfigPath()): string {
  const env = process.env.AGENTS_TOKEN;
  if (env) return env;
  try {
    if (!existsSync(configPath)) return "";
    const j = JSON.parse(readFileSync(configPath, "utf8"));
    return typeof (j as any)?.serverToken === "string" ? (j as any).serverToken : "";
  } catch {
    return "";
  }
}

/** Constant-time string compare (timingSafeEqual on equal-length buffers). */
export function safeEqual(a: string, b: string): boolean {
  if (!a || !b) return false;
  const ab = Buffer.from(a, "utf8");
  const bb = Buffer.from(b, "utf8");
  if (ab.length !== bb.length) return false;
  try {
    return timingSafeEqual(ab, bb);
  } catch {
    return false;
  }
}

function readJsonFile(configPath: string): any {
  try {
    if (!existsSync(configPath)) return {};
    const j = JSON.parse(readFileSync(configPath, "utf8"));
    try {
      chmodSync(configPath, 0o600);
    } catch {}
    return j && typeof j === "object" ? j : {};
  } catch {
    return {};
  }
}

/** Write the config file with owner-only permissions (mode 0600), atomically:
 * write to `<path>.tmp-<pid>-<rand>` then rename over the target. */
function writeJsonSecure(configPath: string, j: any): void {
  mkdirSync(dirname(configPath), { recursive: true });
  const tmp = `${configPath}.tmp-${process.pid}-${Math.random().toString(36).slice(2)}`;
  try {
    try {
      writeFileSync(tmp, JSON.stringify(j, null, 2) + "\n", { mode: 0o600 });
    } catch {
      writeFileSync(tmp, JSON.stringify(j, null, 2) + "\n");
    }
    try {
      chmodSync(tmp, 0o600);
    } catch {}
    renameSync(tmp, configPath);
  } catch (e) {
    try {
      unlinkSync(tmp);
    } catch {}
    throw e;
  }
  try {
    chmodSync(configPath, 0o600);
  } catch {}
}

function peerToJson(p: PeerDef): any {
  const o: any = { id: p.id };
  if (p.acp) o.acp = { command: p.acp.command, args: p.acp.args };
  if (p.ws) o.ws = { url: p.ws.url, ...(p.ws.token ? { token: p.ws.token } : {}) };
  if (p.httpUrl) o.http = { url: p.httpUrl, ...(p.httpToken ? { token: p.httpToken } : {}) };
  if (p.description) o.description = p.description;
  if (typeof p.concurrency === "number") o.concurrency = p.concurrency;
  if (typeof p.idleTimeoutMs === "number") o.idleTimeoutMs = p.idleTimeoutMs;
  if (p.capabilities) o.capabilities = p.capabilities;
  if (p.configOptions) o.configOptions = p.configOptions;
  if (p.authMethods) o.authMethods = p.authMethods;
  return o;
}

/** Append or replace a peer entry in the config file (used by `agents link`). */
export function persistConfigPeer(peer: PeerDef, configPath = defaultConfigPath()): string {
  const j = readJsonFile(configPath);
  if (!Array.isArray(j.peers)) j.peers = [];
  const idx = j.peers.findIndex((p: any) => p && p.id === peer.id);
  if (idx >= 0) j.peers[idx] = peerToJson(peer);
  else j.peers.push(peerToJson(peer));
  writeJsonSecure(configPath, j);
  return configPath;
}

/** Remove a peer entry from the config file. Returns true if removed. */
export function removeConfigPeer(id: string, configPath = defaultConfigPath()): boolean {
  const j = readJsonFile(configPath);
  if (!Array.isArray(j.peers)) return false;
  const before = j.peers.length;
  j.peers = j.peers.filter((p: any) => !(p && p.id === id));
  if (j.peers.length === before) return false;
  writeJsonSecure(configPath, j);
  return true;
}

export const PEER_ID_RE = /^[a-zA-Z0-9._-]{1,64}$/;

function persistPairedPeer(configPath: string, id: string, token: string): void {
  try {
    const j = readJsonFile(configPath);
    if (!Array.isArray(j.paired)) j.paired = [];
    const idx = j.paired.findIndex((p: any) => p && p.id === id);
    // Preserve an existing allow list across re-pairing.
    const prevAllow = idx >= 0 ? cleanAllowList(j.paired[idx].allow) : undefined;
    const entry: any = { id, token };
    if (prevAllow) entry.allow = prevAllow;
    if (idx >= 0) j.paired[idx] = entry;
    else j.paired.push(entry);
    writeJsonSecure(configPath, j);
  } catch {}
}

/** Add/remove agent ids on a paired peer's allow list (config + caller).
 * Returns the updated allow list. Throws DaemonError(404) for unknown peers. */
function persistAllow(configPath: string, id: string, agents: string[], allow: boolean): string[] {
  const j = readJsonFile(configPath);
  if (!Array.isArray(j.paired)) j.paired = [];
  const idx = j.paired.findIndex((p: any) => p && p.id === id);
  if (idx < 0) throw new DaemonError(404, `unknown peer: ${id}`);
  const cur = new Set(cleanAllowList(j.paired[idx].allow) ?? []);
  for (const a of agents) {
    if (allow) cur.add(a);
    else cur.delete(a);
  }
  const next = [...cur].sort();
  if (next.length) j.paired[idx].allow = next;
  else delete j.paired[idx].allow;
  writeJsonSecure(configPath, j);
  return next;
}

function persistServerToken(configPath: string, token: string): void {
  const j = readJsonFile(configPath);
  j.serverToken = token;
  writeJsonSecure(configPath, j);
}

function removePairedPeer(configPath: string, id: string): void {
  try {
    const j = readJsonFile(configPath);
    if (Array.isArray(j.paired)) {
      j.paired = j.paired.filter((p: any) => p && p.id !== id);
      writeJsonSecure(configPath, j);
    }
  } catch {}
}

async function defaultHttpPost(url: string, body: any, signal?: AbortSignal, token?: string): Promise<any> {
  const res = await fetch(url.replace(/\/$/, "") + "/ask", {
    method: "POST",
    headers: {
      "content-type": "application/json",
      ...(token ? { authorization: `Bearer ${token}` } : {}),
    },
    body: JSON.stringify(body),
    signal: signal ?? AbortSignal.timeout(120_000),
  });
  if (!res.ok) throw new Error(`http peer ${res.status}: ${await res.text().catch(() => "")}`);
  return await res.json();
}

export function daemonBase(port = DAEMON_PORT): string {
  return `http://${DAEMON_HOST}:${port}`;
}

/** Owner-only, loopback-only gate for Tenon mechanic routes.
 * Checks the Host header is 127.0.0.1(:port)?, localhost(:port)?, or
 * [::1](:port)? (or missing in direct handleFetch test requests where the
 * URL host itself is loopback). Rejects non-loopback hosts with 403. */
export function isLoopbackHost(req: Request): boolean {
  const raw = req.headers.get("host") ?? req.headers.get("x-forwarded-host") ?? "";
  const host = raw.trim().toLowerCase();
  const loopback = (h: string): boolean => {
    if (!h) return false;
    // Strip optional :port (careful with [::1]:port).
    let name = h;
    if (name.startsWith("[")) {
      const end = name.indexOf("]");
      if (end < 0) return false;
      const inner = name.slice(1, end);
      const rest = name.slice(end + 1);
      if (rest && !/^:\d+$/.test(rest)) return false;
      name = inner;
    } else if (/:\d+$/.test(name)) {
      name = name.slice(0, name.lastIndexOf(":"));
    }
    return name === "127.0.0.1" || name === "localhost" || name === "::1";
  };
  if (host) return loopback(host);
  try {
    const u = new URL(req.url);
    return u.hostname === "127.0.0.1" || u.hostname === "localhost" || u.hostname === "::1";
  } catch {
    return false;
  }
}

export async function daemonHealthy(base = daemonBase()): Promise<boolean> {
  try {
    const res = await fetch(base + "/health", { signal: AbortSignal.timeout(1500) });
    return res.ok;
  } catch {
    return false;
  }
}

/** Start the daemon detached (if not listening) and wait until healthy. */
export async function ensureDaemon(base = daemonBase(), waitMs = 8000): Promise<void> {
  if (await daemonHealthy(base)) return;
  const self = new URL("./index.ts", import.meta.url).pathname;
  try {
    const proc = Bun.spawn(["bun", self, "serve"], {
      stdout: "ignore",
      stderr: "ignore",
      stdin: "ignore",
    });
    (proc as unknown as { unref?: () => void }).unref?.();
  } catch (e) {
    throw new Error(`cannot auto-start daemon: ${(e as Error).message}`);
  }
  const t0 = Date.now();
  for (;;) {
    if (await daemonHealthy(base)) return;
    if (Date.now() - t0 > waitMs) throw new Error("daemon did not become healthy in time");
    await new Promise((r) => setTimeout(r, 200));
  }
}

let taskSeq = 0;
function newTaskId(): string {
  taskSeq += 1;
  return `task_${Date.now().toString(36)}_${taskSeq}`;
}

// --- Pairing (40-bit codes: 8 Crockford chars, 10-min TTL, 5-strike void) ---

const CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const PAIR_TTL_MS = 10 * 60 * 1000;
const PAIR_MAX_STRIKES = 5;

function genPairCode(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(5)); // 40 bits
  let acc = 0;
  let bits = 0;
  let out = "";
  for (const b of bytes) {
    acc = (acc << 8) | b;
    bits += 8;
    while (bits >= 5) {
      bits -= 5;
      out += CROCKFORD[(acc >> bits) & 31];
    }
  }
  if (out.length < 8) out += CROCKFORD[acc & 31];
  return out;
}

function genToken(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
}

function sanitizePeerId(raw: unknown, fallback: string): string {
  let s = typeof raw === "string" ? raw.trim().toLowerCase() : "";
  s = s.replace(/[^a-z0-9_-]+/g, "-").replace(/^-+|-+$/g, "").slice(0, 32);
  return s || fallback;
}

export interface Daemon {
  peers: Map<string, PeerState>;
  tasks: Map<string, Task>;
  tenon: TenonRuntime;
  tenonReady: Promise<void>;
  listAgents(): Promise<AgentInfo[]>;
  ask(
    to: string,
    prompt: string,
    opts?: { sessionId?: string; wait?: boolean; from?: string; trace?: string[]; signal?: AbortSignal; caller?: string; blocks?: unknown[]; config?: Record<string, unknown>; meta?: Record<string, unknown> },
  ): Promise<any>;
  listTasks(caller?: string): Task[];
  getTask(id: string, caller?: string, verbose?: boolean): Task;
  cancelTask(id: string, caller?: string): Promise<Task>;
  waitTasks(taskIds: string[], wait: "any" | "all", timeoutMs: number, caller?: string): Promise<Task[]>;
  respondTask(id: string, response: unknown, caller?: string, wait?: boolean): Promise<Task>;
  sessionAction(agent: string, action: string, args?: any, caller?: string): Promise<any>;
  listEvents(cursor?: number, limit?: number, caller?: string): { events: EventEntry[]; nextCursor: number };
  onEvent(listener: (e: EventEntry) => void): () => void;
  setPublicUrl(url: string): void;
  getPublicUrl(port?: number): string;
  handleFetch(req: Request): Promise<Response>;
  serve(port?: number): any;
  upsertPeer(def: PeerDef): PeerDef;
  removePeer(id: string): string;
}

export const MAX_BODY_BYTES = 1024 * 1024; // 1 MiB
export const MAX_PROMPT_CHARS = 200_000;
const MAX_TRACE_ENTRY_CHARS = 64;
const FINISHED_TASK_TTL_MS = 60 * 60 * 1000; // 1 hour
const MAX_FINISHED_TASKS = 500;

interface CapCacheEntry {
  description?: string;
  capabilities?: string[];
  agentInfo?: unknown;
  agentCapabilities?: unknown;
  authMethods?: unknown;
  configOptions?: unknown;
  cachedAt: number;
}

function readCapCache(cachePath: string): Record<string, CapCacheEntry> {
  try {
    if (!existsSync(cachePath)) return {};
    const j = JSON.parse(readFileSync(cachePath, "utf8"));
    return j && typeof j === "object" ? j : {};
  } catch {
    return {};
  }
}

function writeCapCache(cachePath: string, data: Record<string, CapCacheEntry>): void {
  try {
    mkdirSync(dirname(cachePath), { recursive: true });
    const tmp = `${cachePath}.tmp-${process.pid}-${Math.random().toString(36).slice(2)}`;
    writeFileSync(tmp, JSON.stringify(data, null, 2) + "\n");
    renameSync(tmp, cachePath);
  } catch {}
}

export function createDaemon(opts: DaemonOptions = {}): Daemon {
  const configPath = opts.configPath ?? defaultConfigPath();
  const cachePath = opts.cachePath ?? defaultCachePath();
  // Never mint a token over, or overwrite, a corrupt config file.
  if (existsSync(configPath)) {
    try {
      JSON.parse(readFileSync(configPath, "utf8"));
    } catch {
      throw new Error(`config at ${configPath} is not valid JSON; fix or move it`);
    }
  }
  const cfg = loadConfigFile(configPath);
  let serverToken = opts.authToken ?? process.env.AGENTS_TOKEN ?? cfg.serverToken ?? "";
  if (!serverToken) {
    // First run: mint the owner token and persist it (mode 0600).
    serverToken = genToken();
    try {
      persistServerToken(configPath, serverToken);
    } catch {}
  } else if (existsSync(configPath)) {
    // Harden permissions on the token-bearing config file.
    try {
      chmodSync(configPath, 0o600);
    } catch {}
  }
  let publicUrl = opts.publicUrl ?? process.env.AGENTS_PUBLIC_URL ?? "";

  // --- Tenon runtime (booted async; createDaemon stays synchronous) ---
  let tenon: TenonRuntime;
  let tenonBooted = false;
  let tenonReady: Promise<void> = Promise.resolve();
  /** Boot-time part defs: a same-id swap replaces the def, so identity
   * against this map tells stock builtins apart from customized parts. */
  const stockPartDefs = new Map<string, unknown>();
  const getStore = (): StoreApi | null => {
    if (!tenonBooted) return null;
    try {
      return tenon.use<StoreApi>("agents.store");
    } catch {
      return null;
    }
  };
  const syncTaskToStore = (t: Task): void => {
    try {
      getStore()?.setTask({ ...t });
    } catch {}
  };
  const pruneStoreTasks = (): void => {
    try {
      const s = getStore();
      if (!s) return;
      for (const st of s.listTasks()) {
        try {
          if (!tasks.has(st.id)) s.deleteTask(st.id);
        } catch {}
      }
    } catch {}
  };
  const syncSessionToStore = (id: string, rec: { agent: string; caller: string; createdAt: number; cwd?: string }): void => {
    try {
      getStore()?.setSession(id, { ...rec });
    } catch {}
  };
  const dropSessionFromStore = (id: string): void => {
    try {
      getStore()?.deleteSession(id);
    } catch {}
  };

  const acpAsk: AcpAskFn =
    opts.acpAsk ??
    (async (peer, prompt, o) => {
      if (!peer.acp) throw new Error(`no acp command for ${peer.id}`);
      const c = getAcpClient(peer.acp.command, peer.acp.args);
      if (typeof peer.idleTimeoutMs === "number") c.idleTimeoutMs = peer.idleTimeoutMs;
      return await c.ask(prompt, { sessionId: o.sessionId, signal: o.signal, blocks: o.blocks as any, config: o.config });
    });
  const httpPost: HttpPostFn = opts.httpPost ?? defaultHttpPost;

  const peers = new Map<string, PeerState>();
  const addPeer = (p: PeerDef) => {
    if (!peers.has(p.id)) peers.set(p.id, { ...p, busy: 0, semActive: 0, semQueue: [] });
    else {
      const prev = peers.get(p.id)!;
      peers.set(p.id, { ...prev, ...p });
    }
  };
  // Ids that came from the config file (custom). Built-in/inbound ids are not here.
  const customIds = new Set<string>(cfg.peers.map((p) => p.id));

  const has = (name: string, legacy?: boolean): boolean => {
    if (opts.has && name in opts.has) return !!opts.has[name];
    if (legacy !== undefined) return legacy;
    return onPath(name);
  };
  const auto = opts.autoDiscover ?? true;
  if (auto) {
    if (has("opencode", opts.hasOpencode)) {
      addPeer({ id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } });
    }
    if (has("agy", opts.hasAgy)) {
      addPeer({ id: "agy", kind: "acp", acp: { command: "agy", args: ["acp"] } });
    }
    if (has("fx", opts.hasFx)) {
      addPeer({ id: "fx", kind: "acp", acp: { command: "fx", args: ["acp"] } });
    }
    for (const p of cfg.peers) addPeer(p);
  }
  for (const p of opts.extraPeers ?? []) addPeer(p);

  // Pairing state.
  const pendingPairs = new Map<string, { expiresAt: number }>();
  let pairFailStreak = 0;
  const peerTokens = new Map<string, string>(); // token -> peerId
  const peerAllows = new Map<string, Set<string>>(); // peerId -> allowed agent ids
  for (const p of cfg.paired) {
    peerTokens.set(p.token, p.id);
    peerAllows.set(p.id, new Set(p.allow ?? []));
  }
  // Open inbound (/join) sockets by hello peerId, so revoke can close them.
  const joinSockets = new Map<string, Set<any>>();
  // Pull-loop transports by peerId.
  const pullTransports = new Map<string, HttpPullAcpTransport>();

  // Sticky sessions: `${caller}:${agent}` -> sessionId. Session locks: sessionId -> running taskId.
  const stickySessions = new Map<string, string>();
  const sessionLocks = new Map<string, string>();
  // Pending permission/elicitation resolvers for live inbound turns.
  const pendingRespond = new Map<string, { resolve: (v: any) => void; reject: (e: Error) => void; taskId: string }>();
  // Tasks with a live worker-initiated input wait (permission/elicitation
  // POST pending), mapped to the peer being asked. The worker stops polling
  // while blocked on its own request, so an open wait counts as liveness
  // for that worker's turns until it settles (see the offline watcher).
  const pullInputWaits = new Map<string, string>();
  // Tasks currently executing inside a worker's slot (peerId -> taskIds).
  // Routes a worker-initiated permission/elicitation POST to the turn the
  // worker is actually executing when several turns are queued (all report
  // status "running"). Entries are added around runPeer and always cleared.
  const pullActiveTasks = new Map<string, Set<string>>();
  // Daemon-side session registry (also mirrors live agent sessions).
  const sessions = new Map<string, { agent: string; caller: string; createdAt: number; cwd?: string }>();

  function prunePairs(now = Date.now()): void {
    for (const [code, v] of pendingPairs) {
      if (v.expiresAt <= now) pendingPairs.delete(code);
    }
  }

  function bearerToken(req: Request): string {
    // Header-only: ?token= query params are never accepted.
    const h = req.headers.get("authorization") ?? "";
    const m = h.match(/^Bearer\s+(.+)$/i);
    return m ? m[1].trim() : "";
  }

  type AuthKind = "owner" | "peer" | null;
  /** Peer ids that must never compare equal to the owner role. Pairing
   * under one of these is rejected; a pre-existing pairing that collides
   * is quarantined at the auth boundary (fail closed). */
  function isReservedPeerId(id: string): boolean {
    return id === "owner";
  }
  function authKind(req: Request): { kind: AuthKind; peerId?: string } {
    // Never fail open: a missing/invalid token is rejected even when no
    // paired peers exist (remote callers reach us via the tunnel).
    const t = bearerToken(req);
    if (!t) return { kind: null };
    if (serverToken && safeEqual(t, serverToken)) return { kind: "owner" };
    for (const [tok, id] of peerTokens) {
      if (safeEqual(tok, t)) {
        // A pairing created under a reserved name (before the reservation)
        // is rejected outright: it must never act as the owner role, and no
        // alias for it may flow into a worker identity (WS hello, task
        // caller, allow lists). Revoke + re-pair to recover.
        if (isReservedPeerId(id)) return { kind: null };
        return { kind: "peer", peerId: id };
      }
    }
    return { kind: null };
  }

  function tokenPeerId(token: string): string | undefined {
    for (const [tok, id] of peerTokens) {
      if (safeEqual(tok, token)) return id;
    }
    return undefined;
  }

  function isOwnerToken(token: string): boolean {
    return !!serverToken && !!token && safeEqual(token, serverToken);
  }

  function authorized(req: Request): boolean {
    return authKind(req).kind !== null;
  }

  // Outbound ACP-over-WS client cache (keyed by peer id).
  const wsClients = new Map<string, AcpClient>();
  async function getWsClient(p: PeerState): Promise<AcpClient> {
    const existing = wsClients.get(p.id);
    if (existing && !existing.closed && !existing.underlyingTransport.closed) return existing;
    if (!p.ws?.url) throw new Error(`no ws url for ${p.id}`);
    const t = await WsAcpTransport.connect(p.ws.url, { token: p.ws.token });
    const c = new AcpClient(t, { idleTimeoutMs: p.idleTimeoutMs });
    wsClients.set(p.id, c);
    return c;
  }

  function getPeerClient(p: PeerState): AcpClient | undefined {
    if (p.pull && p.pullTransport) {
      // Wrap the pull transport in a client on demand (cached on the peer).
      // A closed transport (client shutdown after the worker went offline)
      // is replaced so a reconnected worker gets a live channel instead of
      // fail-fast "transport closed" turns; the registry follows the peer.
      // The replacement is NOT proof of liveness: backdate it so the turn
      // fails fast (503) until the worker actually polls again. Without
      // this, a fresh lastPoll would pose as a live worker for 15s.
      if ((p.pullTransport as any).closed) {
        const fresh = new HttpPullAcpTransport(p.id);
        fresh.lastPoll = 0;
        pullTransports.set(p.id, fresh);
        p.pullTransport = fresh;
      }
      if (!p.client || p.client.closed) {
        p.client = new AcpClient(p.pullTransport, { idleTimeoutMs: p.idleTimeoutMs });
      }
      return p.client;
    }
    if (p.client && !p.client.closed) return p.client;
    return undefined;
  }

  const tasks = new Map<string, Task>();
  const taskControllers = new Map<string, AbortController>();
  /** sessionId -> caller that created it ("owner" or peerId). First creator wins. */
  const sessionOwners = new Map<string, string>();

  /** Bounded task history: keep all running tasks; evict finished tasks older
   * than 1 hour and cap finished tasks at 500 (oldest first). Runs on insert. */
  function evictTasks(): void {
    const now = Date.now();
    for (const [id, t] of tasks) {
      if (t.status !== "running" && now - t.updatedAt > FINISHED_TASK_TTL_MS) tasks.delete(id);
    }
    const finished = [...tasks.values()]
      .filter((t) => t.status !== "running")
      .sort((a, b) => a.updatedAt - b.updatedAt);
    const excess = finished.length - MAX_FINISHED_TASKS;
    for (let i = 0; i < excess; i++) tasks.delete(finished[i].id);
  }
  let events: EventEntry[] = [];
  let seq = 0;
  const listeners = new Set<(e: EventEntry) => void>();
  const waiters = new Set<() => void>();
  function wakeWaiters(): void {
    for (const w of [...waiters]) {
      try {
        w();
      } catch {}
    }
  }

  function pushEvent(type: string, data: Record<string, unknown> = {}): EventEntry {
    seq += 1;
    const e: EventEntry = { seq, ts: Date.now(), type, ...data };
    events.push(e);
    if (events.length > 2000) events = events.slice(-2000);
    for (const l of listeners) {
      try {
        l(e);
      } catch {}
    }
    wakeWaiters();
    try {
      getStore()?.pushEvent({ ...e });
    } catch {}
    return e;
  }

  /** Pull tasks/events/sessions from the live store into memory (boot and
   * post-swap): without this, pruning after a swap to a populated store
   * would delete saved history missing from the in-memory map. */
  function hydrateFromStore(): void {
    try {
      const s = tenon.use<StoreApi>("agents.store");
      if (!s) return;
      for (const st of s.listTasks()) {
        if (!tasks.has(st.id)) {
          try {
            tasks.set(st.id, st as unknown as Task);
          } catch {}
        }
      }
      try {
        const evs = s.listEvents(0, 2000);
        if (evs.length > events.length) {
          events = (evs as EventEntry[]).map((e) => ({ ...e }));
          seq = events.reduce((m, e) => Math.max(m, e.seq), seq);
        }
      } catch {}
      try {
        for (const sess of s.listSessions()) {
          const { id, ...rec } = sess as unknown as { id: string } & { agent: string; caller: string; createdAt: number; cwd?: string };
          if (!sessions.has(id)) sessions.set(id, rec);
          if (!sessionOwners.has(id)) sessionOwners.set(id, (rec as any).caller ?? "owner");
        }
      } catch {}
    } catch {}
  }

  function upsertPeer(def: PeerDef): PeerDef {
    if (!PEER_ID_RE.test(def.id)) throw new DaemonError(400, `invalid peer id: ${def.id}`);
    persistConfigPeer(def, configPath);
    const prev = peers.get(def.id);
    peers.set(def.id, { ...def, busy: 0, semActive: prev?.semActive ?? 0, semQueue: prev?.semQueue ?? [], inbound: false } as PeerState);
    void prev;
    customIds.add(def.id);
    pushEvent("peer.added", { peerId: def.id });
    return def;
  }

  function removePeer(id: string): string {
    if (!PEER_ID_RE.test(id)) throw new DaemonError(400, `invalid peer id: ${id}`);
    const p = peers.get(id);
    if (!customIds.has(id)) {
      if (p) throw new DaemonError(400, "cannot remove built-in or inbound peer");
      throw new DaemonError(404, `unknown peer: ${id}`);
    }
    if (p?.inbound) throw new DaemonError(400, "cannot remove built-in or inbound peer");
    removeConfigPeer(id, configPath);
    peers.delete(id);
    customIds.delete(id);
    pushEvent("peer.removed", { peerId: id });
    return id;
  }

  function concurrencyOf(p: PeerState): number {
    if (typeof p.concurrency === "number" && Number.isFinite(p.concurrency) && p.concurrency >= 1) {
      return Math.floor(p.concurrency);
    }
    // Default 1 for stateful inbound/pull workers; unlimited for native ACP.
    if (p.inbound || p.pull) return 1;
    return Infinity;
  }

  async function withSlot<T>(p: PeerState, signal: AbortSignal | undefined, fn: () => Promise<T>): Promise<T> {
    const limit = concurrencyOf(p);
    if (!Number.isFinite(limit)) return await fn();
    p.semActive = p.semActive ?? 0;
    p.semQueue = p.semQueue ?? [];
    if ((p.semActive ?? 0) < limit) {
      p.semActive = (p.semActive ?? 0) + 1;
      try {
        return await fn();
      } finally {
        p.semActive = Math.max(0, (p.semActive ?? 1) - 1);
        const next = p.semQueue!.shift();
        if (next) {
          p.semActive = (p.semActive ?? 0) + 1;
          next();
        }
      }
    }
    // FIFO queue honoring AbortSignal.
    await new Promise<void>((resolve, reject) => {
      if (signal?.aborted) {
        reject(new Error("aborted"));
        return;
      }
      const entry = () => {
        signal?.removeEventListener("abort", onAbort);
        resolve();
      };
      const onAbort = () => {
        const idx = p.semQueue!.indexOf(entry as any);
        if (idx >= 0) p.semQueue!.splice(idx, 1);
        reject(new Error("aborted"));
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      p.semQueue!.push(entry as any);
    });
    try {
      return await fn();
    } finally {
      p.semActive = Math.max(0, (p.semActive ?? 1) - 1);
      const next = p.semQueue!.shift();
      if (next) {
        p.semActive = (p.semActive ?? 0) + 1;
        next();
      }
    }
  }

  function capCache(): Record<string, CapCacheEntry> {
    return readCapCache(cachePath);
  }

  function saveCapEntry(peerId: string, entry: CapCacheEntry): void {
    try {
      const all = readCapCache(cachePath);
      all[peerId] = { ...(all[peerId] ?? {}), ...entry, cachedAt: Date.now() };
      writeCapCache(cachePath, all);
    } catch {}
  }

  async function probePeer(p: PeerState): Promise<CapCacheEntry> {
    const entry: CapCacheEntry = {};
    if (p.description) entry.description = p.description;
    if (p.capabilities) entry.capabilities = p.capabilities;
    if (p.configOptions) entry.configOptions = p.configOptions;
    if (p.authMethods) entry.authMethods = p.authMethods;
    const client = getPeerClient(p);
    if (client) {
      try {
        await Promise.race([client.ensureStarted(), new Promise((_, rej) => setTimeout(() => rej(new Error("probe timeout")), 4000))]);
        if ((client as any).agentInfo !== undefined) entry.agentInfo = (client as any).agentInfo;
        if ((client as any).agentCapabilities !== undefined) entry.agentCapabilities = (client as any).agentCapabilities;
        if (Array.isArray((client as any).authMethods) && (client as any).authMethods.length) entry.authMethods = (client as any).authMethods;
        if (entry.agentCapabilities && !entry.capabilities) {
          const ac: any = entry.agentCapabilities;
          const tags: string[] = [];
          if (ac && typeof ac === "object") {
            for (const k of Object.keys(ac)) tags.push(k);
          }
          if (tags.length) entry.capabilities = tags;
        }
      } catch {}
    } else if (p.kind === "acp" && p.acp) {
      // Live probe without pooling side-effects: short initialize round-trip.
      try {
        const { AcpClient: C, StdioAcpTransport: T } = await import("./acp");
        const t = new T(p.acp.command, p.acp.args);
        const c = new C(t, {});
        try {
          await Promise.race([c.ensureStarted(), new Promise((_, rej) => setTimeout(() => rej(new Error("probe timeout")), 4000))]);
          if ((c as any).agentInfo !== undefined) entry.agentInfo = (c as any).agentInfo;
          if ((c as any).agentCapabilities !== undefined) entry.agentCapabilities = (c as any).agentCapabilities;
          if (Array.isArray((c as any).authMethods) && (c as any).authMethods.length) entry.authMethods = (c as any).authMethods;
        } finally {
          await c.close().catch(() => {});
        }
      } catch {}
    }
    if (Object.keys(entry).length) saveCapEntry(p.id, entry);
    return entry;
  }

  function peerStatus(p: PeerState, now = Date.now()): PeerStatus {
    if (p.inbound || p.pull) {
      const t = p.pull ? p.pullTransport : undefined;
      // Presence grace: a worker that just said bye still reads online
      // until the window lapses, even though its turns were settled and
      // dispatch already fails (no client/transport to send through).
      const inGrace = typeof p.byeAt === "number" && now - p.byeAt < HttpPullAcpTransport.GRACE_MS;
      const open = !!p.inboundOpen && ((!!p.client && !p.client.closed && (!t || t.isOnline(now))) || inGrace);
      if (!open) return "offline";
      return p.busy > 0 ? "busy" : "online";
    }
    if (p.kind === "acp") {
      if (p.lastFailureAt && now - p.lastFailureAt < 60_000) return "offline";
      return p.busy > 0 ? "busy" : "ready";
    }
    if (p.lastFailureAt && now - p.lastFailureAt < 60_000) return "offline";
    return p.busy > 0 ? "busy" : "online";
  }

  async function listAgents(): Promise<AgentInfo[]> {
    const cache = capCache();
    const out: AgentInfo[] = [];
    const now = Date.now();
    for (const p of peers.values()) {
      const c = cache[p.id];
      if (p.inbound || p.pull) {
        const t = p.pull ? p.pullTransport : undefined;
        const inGrace = typeof p.byeAt === "number" && now - p.byeAt < HttpPullAcpTransport.GRACE_MS;
        const open = !!p.inboundOpen && ((!!p.client && !p.client.closed && (!t || t.isOnline(now))) || inGrace);
        out.push({
          id: p.id,
          kind: p.kind,
          status: open ? (p.busy > 0 ? "busy" : "online") : "offline",
          detail: open ? undefined : "disconnected",
          ...(p.description ?? c?.description ? { description: (p.description ?? c?.description) as string } : {}),
          ...((p.capabilities ?? (c?.capabilities as string[] | undefined)) ? { capabilities: (p.capabilities ?? c?.capabilities) as string[] } : {}),
        });
      } else if (p.kind === "acp") {
        const failed = p.lastFailureAt && now - p.lastFailureAt < 60_000;
        out.push({
          id: p.id,
          kind: p.kind,
          status: failed ? "offline" : p.busy > 0 ? "busy" : "ready",
          ...(failed && p.lastFailure ? { detail: p.lastFailure } : {}),
          ...(p.description ?? c?.description ? { description: (p.description ?? c?.description) as string } : {}),
          ...((p.capabilities ?? (c?.capabilities as string[] | undefined)) ? { capabilities: (p.capabilities ?? c?.capabilities) as string[] } : {}),
        });
      } else {
        const failed = p.lastFailureAt && now - p.lastFailureAt < 60_000;
        out.push({
          id: p.id,
          kind: p.kind,
          status: failed ? "offline" : p.busy > 0 ? "busy" : "online",
          ...(failed && p.lastFailure ? { detail: p.lastFailure } : {}),
          ...(p.description ?? c?.description ? { description: (p.description ?? c?.description) as string } : {}),
          ...((p.capabilities ?? (c?.capabilities as string[] | undefined)) ? { capabilities: (p.capabilities ?? c?.capabilities) as string[] } : {}),
        });
      }
    }
    return out;
  }

  async function runPeer(
    p: PeerState,
    prompt: string,
    o: { sessionId?: string; from?: string; trace: string[]; signal?: AbortSignal; blocks?: unknown[]; config?: Record<string, unknown>; meta?: Record<string, unknown>; onNeedsInput?: (taskId: string, pending: unknown) => Promise<unknown> | unknown; taskId?: string },
  ): Promise<{ text: string; sessionId?: string; toolCalls?: unknown[]; toolCallsVerbose?: unknown[]; needsInput?: boolean; pendingInput?: unknown }> {
    // Custom Tenon transports override builtin handling: prefer the latest
    // matching transport (reverse order) when it is not a stock builtin.
    // Lookup failures fall through to builtins; execution failures propagate
    // (a custom transport that accepted the turn owns its error path — the
    // prompt must never be silently sent twice).
    let customTransport: TransportApi | undefined;
    try {
      await Promise.resolve(tenonReady).catch(() => {});
      if (tenonBooted) {
        const transports = tenon.useAll<TransportApi>("agents.transport");
        const match = [...transports].reverse().find((t) => {
          try {
            return !!t.supports(p as any);
          } catch {
            return false;
          }
        });
        if (match) {
          // A same-id swap (ejected builtin edited + swapped back) replaces
          // the part def: only the untouched boot-time def counts as stock.
          const entry = (tenon as unknown as { parts: Map<string, { def: unknown }> }).parts.get(match.id);
          const isStock = !!entry && stockPartDefs.get(match.id) === entry.def;
          if (!BUILTIN_TRANSPORT_IDS.has(match.id) || !isStock) customTransport = match;
        }
      }
    } catch {
      customTransport = undefined;
    }
    if (customTransport) {
      const match = customTransport;
      return await withSlot(p, o.signal, async () => {
        p.busy += 1;
        try {
          const r = await match.ask(p as any, prompt, {
            sessionId: o.sessionId,
            signal: o.signal,
            blocks: o.blocks,
            config: o.config,
            meta: o.meta,
            from: o.from,
            trace: o.trace,
            taskId: o.taskId,
            onNeedsInput: o.onNeedsInput,
          });
          return {
            text: String((r as any)?.text ?? ""),
            sessionId: typeof (r as any)?.sessionId === "string" ? (r as any).sessionId : o.sessionId,
            toolCalls: (r as any)?.toolCalls,
            toolCallsVerbose: (r as any)?.toolCallsVerbose,
            ...((r as any)?.needsInput ? { needsInput: true as const, pendingInput: (r as any).pendingInput } : {}),
          };
        } finally {
          p.busy = Math.max(0, p.busy - 1);
        }
      });
    }
    return await withSlot(p, o.signal, async () => {
      p.busy += 1;
      // Track the turn holding this worker's slot (concurrency 1 default):
      // worker-initiated input POSTs without a taskId resolve to the
      // executing turn, not a queued one. Queued turns never enter the set.
      let activeSet: Set<string> | undefined;
      if ((p.inbound || p.pull) && o.taskId) {
        activeSet = pullActiveTasks.get(p.id);
        if (!activeSet) {
          activeSet = new Set<string>();
          pullActiveTasks.set(p.id, activeSet);
        }
        activeSet.add(o.taskId);
      }
      try {
        if (p.inbound || p.pull) {
          const c = getPeerClient(p);
          if (!c || c.closed || !p.inboundOpen) {
            throw new DaemonError(503, `agent offline: ${p.id}`);
          }
          if (p.pullTransport && !p.pullTransport.isOnline()) {
            throw new DaemonError(503, `agent offline: ${p.id}`);
          }
          // Wire permission/elicitation for this turn (concurrency 1 default).
          const prevPerm = c.onPermissionRequest;
          const prevElicit = c.onElicitationRequest;
          if (o.taskId && o.onNeedsInput) {
            c.onPermissionRequest = async (params: any) => {
              const pending = { kind: "permission", ...params };
              return await o.onNeedsInput!(o.taskId!, pending);
            };
            c.onElicitationRequest = async (params: any) => {
              const pending = { kind: "elicitation", ...params };
              return await o.onNeedsInput!(o.taskId!, pending);
            };
          }
          try {
            const r = await c.ask(prompt, { sessionId: o.sessionId, signal: o.signal, blocks: o.blocks as any, config: o.config, meta: o.meta });
            if ((c as any).agentInfo !== undefined || (c as any).agentCapabilities !== undefined) {
              saveCapEntry(p.id, {
                agentInfo: (c as any).agentInfo,
                agentCapabilities: (c as any).agentCapabilities,
                authMethods: (c as any).authMethods,
              });
            }
            return r;
          } finally {
            c.onPermissionRequest = prevPerm;
            c.onElicitationRequest = prevElicit;
          }
        }
        if (p.kind === "acp") {
          if (!p.acp && !opts.acpAsk) throw new DaemonError(500, `no acp command for ${p.id}`);
          const r: any = await acpAsk(p, prompt, { sessionId: o.sessionId, signal: o.signal, blocks: o.blocks, config: o.config, meta: o.meta });
          if (r && (r.agentInfo !== undefined || r.agentCapabilities !== undefined)) {
            saveCapEntry(p.id, { agentInfo: r.agentInfo, agentCapabilities: r.agentCapabilities, authMethods: r.authMethods });
          }
          return {
            text: String(r?.text ?? ""),
            sessionId: typeof r?.sessionId === "string" ? r.sessionId : o.sessionId,
            toolCalls: r?.toolCalls,
            toolCallsVerbose: r?.toolCallsVerbose,
            ...(r?.needsInput ? { needsInput: true as const, pendingInput: r.pendingInput } : {}),
          };
        }
        if (p.kind === "ws") {
          const c = await getWsClient(p);
          const r = await c.ask(prompt, { sessionId: o.sessionId, signal: o.signal, blocks: o.blocks as any, config: o.config, meta: o.meta });
          return r;
        }
        // http
        if (!p.httpUrl) throw new DaemonError(500, `no http url for ${p.httpUrl}`);
        const res: any = await httpPost(
          p.httpUrl,
          { prompt, sessionId: o.sessionId, from: o.from, trace: o.trace, blocks: o.blocks, config: o.config, _meta: o.meta },
          o.signal,
          p.httpToken,
        );
        const text = typeof res === "string" ? res : String(res?.text ?? res?.answer ?? JSON.stringify(res));
        return { text, sessionId: typeof res?.sessionId === "string" ? res.sessionId : o.sessionId, toolCalls: res?.toolCalls };
      } catch (e) {
        if (!(e instanceof DaemonError)) {
          p.lastFailure = (e as Error).message;
          p.lastFailureAt = Date.now();
        }
        throw e;
      } finally {
        if (activeSet && o.taskId) {
          activeSet.delete(o.taskId);
          if (activeSet.size === 0) pullActiveTasks.delete(p.id);
        }
        p.busy = Math.max(0, p.busy - 1);
      }
    });
  }

  function toTaskRecord(t: Task, verbose = false): Task {
    const out: Task = { ...t };
    if (!verbose) {
      delete (out as any).toolCallsVerbose;
    }
    return out;
  }

  async function ask(
    to: string,
    prompt: string,
    o: { sessionId?: string; wait?: boolean; from?: string; trace?: string[]; signal?: AbortSignal; caller?: string; blocks?: unknown[]; config?: Record<string, unknown>; meta?: Record<string, unknown> } = {},
  ): Promise<any> {
    await Promise.resolve(tenonReady).catch(() => {});
    const caller = o.caller ?? "owner";
    // Tenon policy gate (beforeAsk): deny throws, suspend defers to needs_input.
    let policySuspend: unknown = undefined;
    let policySuspended = false;
    try {
      if (tenonBooted) {
        const policies = tenon.useAll<PolicyApi>("agents.policy");
        for (const pol of policies) {
          if (!pol.beforeAsk) continue;
          let v: unknown;
          try {
            v = await pol.beforeAsk({ to, prompt, caller, from: o.from, trace: o.trace, sessionId: o.sessionId });
          } catch (e) {
            if (e instanceof DaemonError) throw e;
            if (e instanceof SuspendSignal) {
              policySuspended = true;
              policySuspend = (e as any).meta;
              continue;
            }
            throw e;
          }
          if (v && typeof v === "object") {
            const action = (v as any).action;
            if (action === "deny") throw new DaemonError((v as any).status ?? 403, (v as any).reason ?? "forbidden");
            if (action === "suspend") {
              policySuspended = true;
              policySuspend = (v as any).pendingInput;
            }
          }
        }
      }
    } catch (e) {
      if (e instanceof DaemonError) throw e;
      if (e instanceof SuspendSignal) throw e;
      // Fail closed: a throwing policy check never silently allows.
      throw new DaemonError(500, "policy check failed");
    }
    // Bound the caller's trace before any depth check or error echo.
    const callerTrace = (o.trace ?? [])
      .slice(0, MAX_TRACE_HOPS)
      .map((s) => String(s).slice(0, MAX_TRACE_ENTRY_CHARS));
    // Trace inheritance: an agent reached over ACP cannot echo back the
    // trace it arrived with (ACP prompts carry no trace field), so a loop
    // through it would never reach MAX_TRACE_HOPS. When the caller is a
    // paired peer P with one or more currently-running tasks addressed to it,
    // prepend the most recently created such task's trace to the caller trace
    // (order kept, nothing deduped) before the depth check. An owner caller
    // inherits the same way by name (body `from`, else first trace entry).
    // The combined trace is capped before it is echoed in errors.
    let trace = callerTrace;
    const inheritName =
      caller !== "owner"
        ? caller
        : typeof o.from === "string" && o.from
          ? o.from
          : callerTrace[0];
    if (inheritName) {
      let inherited: Task | undefined;
      for (const t of tasks.values()) {
        if (t.to === inheritName && t.status === "running") {
          if (!inherited || t.createdAt >= inherited.createdAt) inherited = t;
        }
      }
      if (inherited) {
        trace = [...inherited.trace, ...callerTrace]
          .slice(0, MAX_TRACE_HOPS)
          .map((s) => String(s).slice(0, MAX_TRACE_ENTRY_CHARS));
      }
    }
    if (trace.length >= MAX_TRACE_HOPS) {
      throw new DaemonError(400, `trace-depth-exceeded: max ${MAX_TRACE_HOPS} hops (trace: ${trace.join("->")})`);
    }
    if (!prompt || typeof prompt !== "string") throw new DaemonError(400, "prompt is required");
    if (prompt.length > MAX_PROMPT_CHARS) {
      throw new DaemonError(400, `prompt too large: max ${MAX_PROMPT_CHARS} chars`);
    }
    if (caller !== "owner" && !peerAllows.get(caller)?.has(to)) {
      throw new DaemonError(403, `forbidden: ${caller} may not ask ${to}`);
    }
    const p = peers.get(to);
    if (!p) throw new DaemonError(404, `unknown agent: ${to}`);
    // Tenon router: resolve the candidate chain (direct = [to]).
    // Runs before sticky-session resolution so the check->lock sequence below
    // stays synchronous (atomic) under concurrent implicit sends.
    let candidateIds: string[] = [to];
    try {
      if (tenonBooted) {
        const router = tenon.use<RouterApi>("agents.router");
        const plan = await router.resolve({ to, prompt, caller, from: o.from, trace, sessionId: o.sessionId });
        if (plan && Array.isArray((plan as any).peerIds) && (plan as any).peerIds.length) {
          candidateIds = (plan as any).peerIds.map((x: unknown) => String(x));
        }
      }
    } catch (e) {
      void e;
    }
    if (o.sessionId && caller !== "owner") {
      const owner = sessionOwners.get(o.sessionId);
      if (owner && owner !== caller) {
        throw new DaemonError(403, `forbidden: session belongs to another caller`);
      }
    }

    // Sticky-session parallel safety.
    let sessionId = o.sessionId;
    let sessionReused = false;
    const stickyKey = `${caller}:${to}`;
    if (sessionId) {
      const blocking = sessionLocks.get(sessionId);
      if (blocking) {
        const bt = tasks.get(blocking);
        // A turn waiting on interactive input still owns its session.
        if (bt && (bt.status === "running" || bt.status === "needs_input")) {
          throw new DaemonError(409, "session busy", { blockingTaskId: blocking });
        }
        sessionLocks.delete(sessionId);
      }
    } else {
      const sticky = stickySessions.get(stickyKey);
      if (sticky) {
        const blocking = sessionLocks.get(sticky);
        const bt = blocking ? tasks.get(blocking) : undefined;
        if (!blocking || !bt || (bt.status !== "running" && bt.status !== "needs_input")) {
          sessionId = sticky;
          sessionReused = true;
        } else {
          // Busy sticky: auto-open a parallel session (implicit only).
          sessionId = undefined;
          sessionReused = false;
        }
      }
    }

    const outgoing = [...trace, to];
    const wait = o.wait ?? true;

    const task: Task = {
      id: newTaskId(),
      to,
      prompt,
      sessionId,
      status: "running",
      trace: outgoing,
      caller,
      createdAt: Date.now(),
      updatedAt: Date.now(),
      sessionReused,
    };
    tasks.set(task.id, task);
    evictTasks();
    syncTaskToStore(task);
    pruneStoreTasks();
    if (sessionId) {
      sessionLocks.set(sessionId, task.id);
      if (!sessionOwners.has(sessionId)) sessionOwners.set(sessionId, caller);
    }
    const controller = new AbortController();
    taskControllers.set(task.id, controller);
    if (o.signal?.aborted) controller.abort();
    o.signal?.addEventListener("abort", () => controller.abort(), { once: true });
    pushEvent("task.created", { taskId: task.id, to, trace: outgoing, from: o.from ?? null });

    const onNeedsInput = async (taskId: string, pending: unknown): Promise<unknown> => {
      // Never overwrite a live waiter: a worker-initiated pull POST may
      // already own this turn's input wait. A second request is a worker
      // bug; reject it without disturbing the first (its timeout and turn
      // cleanup keep tracking the original waiter).
      if (pendingRespond.has(taskId)) throw new Error("task is already waiting for input");
      const t = tasks.get(taskId);
      if (!t) throw new Error("unknown task");
      t.status = "needs_input";
      t.pendingInput = pending;
      t.updatedAt = Date.now();
      syncTaskToStore(t);
      pushEvent("task.needs_input", { taskId, to: t.to, pendingInput: pending });
      wakeWaiters();
      // Block until respondTask resolves.
      const ans: unknown = await new Promise((resolve, reject) => {
        const onAbort = () => {
          pendingRespond.delete(taskId);
          reject(new Error("aborted"));
        };
        if (controller.signal.aborted) {
          onAbort();
          return;
        }
        pendingRespond.set(taskId, {
          resolve: (v: any) => {
            controller.signal.removeEventListener("abort", onAbort);
            resolve(v);
          },
          reject: (e: Error) => {
            controller.signal.removeEventListener("abort", onAbort);
            reject(e);
          },
          taskId,
        });
        controller.signal.addEventListener("abort", onAbort, { once: true });
      });
      pendingRespond.delete(taskId);
      const cur = tasks.get(taskId);
      if (cur && cur.status === "needs_input") {
        cur.status = "running";
        cur.updatedAt = Date.now();
        syncTaskToStore(cur);
      }
      return ans;
    };

    const executeWith = async (
      peer: PeerState,
      runSessionId: string | undefined,
      lastAttempt: boolean,
    ): Promise<{ text: string; sessionId?: string; toolCalls?: unknown[]; toolCallsVerbose?: unknown[] }> => {
      const p = peer;
      // Policy-gated suspend: block on needs_input until the owner responds.
      if (policySuspended) {
        policySuspended = false;
        await onNeedsInput(task.id, policySuspend);
      }
      // Fail fast when an inbound/pull worker goes offline mid-turn.
      // Closing the client is what unblocks runPeer (pending ACP requests
      // reject on transport close; an abort alone does not propagate).
      // Reconnect stays safe: /join/next and getPeerClient replace closed
      // pull transports instead of reusing them.
      let offlineTimer: any;
      if (p.inbound || p.pull) {
        offlineTimer = setInterval(() => {
          try {
            // Only pull peers are judged by poll recency: header-WS peers
            // prove liveness through their socket (inboundOpen), and their
            // lazily registered pull transport may never be polled.
            // An open worker-initiated input wait for any of this worker's
            // turns counts as liveness: every turn shares the worker's
            // client, so a queued turn's timer must not close it while
            // another turn is waiting for a decision. With neither polls nor
            // open waits, the worker still times out below. Waits are
            // removed on settle, resuming normal poll expiry.
            const t = p.pull ? (p as any).pullTransport as { isOnline?: (now?: number) => boolean } | undefined : undefined;
            let peerInputLive = false;
            for (const pid of pullInputWaits.values()) {
              if (pid === p.id) {
                peerInputLive = true;
                break;
              }
            }
            const open =
              !!p.inboundOpen && !!p.client && !p.client.closed && (!t || (typeof t.isOnline === "function" ? t.isOnline(Date.now()) : true) || peerInputLive);
            if (!open && (task.status === "running" || task.status === "needs_input")) {
              try { void (p.client as any)?.close?.().catch(() => {}); } catch {}
              controller.abort();
            }
          } catch {}
        }, 200);
        (offlineTimer as any)?.unref?.();
      }
      try {
        const r = await runPeer(p, prompt, {
          sessionId: runSessionId,
          from: o.from,
          trace: outgoing,
          signal: controller.signal,
          blocks: o.blocks,
          config: o.config,
          meta: o.meta,
          taskId: task.id,
          onNeedsInput,
        });
        // A mock acpAsk may signal interactive input directly.
        if ((r as any)?.needsInput) {
          task.status = "needs_input";
          task.pendingInput = (r as any).pendingInput ?? { kind: "permission" };
          // Mock tasks have no live turn: worker-initiated pull-route waits
          // must not attach to them (see /join/permission + /join/elicit).
          (task as any).mockInput = true;
          task.updatedAt = Date.now();
          syncTaskToStore(task);
          pushEvent("task.needs_input", { taskId: task.id, to: task.to });
          wakeWaiters();
          // Block here until respond (only for wait:true; async returns handle).
          if (wait) {
            const answer: unknown = await new Promise((resolve, reject) => {
              const onAbort = () => {
                pendingRespond.delete(task.id);
                reject(new Error("aborted"));
              };
              if (controller.signal.aborted) {
                onAbort();
                return;
              }
              pendingRespond.set(task.id, {
                resolve: (v: any) => {
                  controller.signal.removeEventListener("abort", onAbort);
                  resolve(v);
                },
                reject: (e: Error) => {
                  controller.signal.removeEventListener("abort", onAbort);
                  reject(e);
                },
                taskId: task.id,
              });
              controller.signal.addEventListener("abort", onAbort, { once: true });
            });
            pendingRespond.delete(task.id);
            const after = tasks.get(task.id)!;
            after.status = "done";
            after.text = typeof answer === "string" ? answer : JSON.stringify(answer ?? "");
            after.pendingInput = undefined;
            after.updatedAt = Date.now();
            syncTaskToStore(after);
            pushEvent("task.completed", { taskId: task.id, to: task.to, sessionId: after.sessionId ?? null });
            return { text: after.text ?? "", sessionId: after.sessionId };
          }
          return { text: "", sessionId: task.sessionId };
        }
        // Tenon policy afterAsk: may rewrite text/sessionId.
        try {
          if (tenonBooted) {
            const policies = tenon.useAll<PolicyApi>("agents.policy");
            let curText = r.text;
            let curSid = r.sessionId;
            for (const pol of policies) {
              if (!pol.afterAsk) continue;
              const out = await pol.afterAsk(
                { to: task.to, prompt, caller, from: o.from, trace, sessionId: runSessionId },
                { text: curText, sessionId: curSid },
              );
              if (out && typeof out === "object") {
                if (typeof (out as any).text === "string") curText = (out as any).text;
                if ((out as any).sessionId !== undefined) curSid = (out as any).sessionId;
              }
            }
            (r as any).text = curText;
            (r as any).sessionId = curSid;
          }
        } catch (e) {
          if (e instanceof DaemonError) throw e;
          if (e instanceof SuspendSignal) {
            await onNeedsInput(task.id, (e as any).meta);
          } else {
            throw e;
          }
        }
        task.status = "done";
        task.text = r.text;
        if (r.toolCalls) task.toolCalls = r.toolCalls as unknown[];
        if (r.toolCallsVerbose) task.toolCallsVerbose = r.toolCallsVerbose as unknown[];
        if (r.sessionId) task.sessionId = r.sessionId;
        if (task.sessionId && !sessionOwners.has(task.sessionId)) {
          sessionOwners.set(task.sessionId, caller);
        }
        if (task.sessionId) {
          sessions.set(task.sessionId, { agent: task.to, caller, createdAt: Date.now() });
          syncSessionToStore(task.sessionId, { agent: task.to, caller, createdAt: Date.now() });
          // First implicit session becomes the sticky one (keyed by the
          // peer that actually executed the turn).
          if (!o.sessionId && !stickySessions.has(`${caller}:${task.to}`)) {
            stickySessions.set(`${caller}:${task.to}`, task.sessionId);
          }
        }
        task.updatedAt = Date.now();
        syncTaskToStore(task);
        pushEvent("task.completed", { taskId: task.id, to: task.to, sessionId: task.sessionId ?? null });
        return { text: r.text, sessionId: task.sessionId, toolCalls: task.toolCalls as unknown[], toolCallsVerbose: task.toolCallsVerbose as unknown[] };
      } catch (e) {
        const aborted = controller.signal.aborted || (e as Error).message === "aborted";
        if (aborted || lastAttempt) {
          task.status = aborted ? "cancelled" : "failed";
          task.error = (e as Error).message;
          task.updatedAt = Date.now();
          syncTaskToStore(task);
          pushEvent(aborted ? "task.cancelled" : "task.failed", {
            taskId: task.id,
            to: task.to,
            error: task.error,
          });
        } else {
          // A fallback remains: record the error but keep the task active so
          // concurrent waiters never observe a transient failure mid-chain.
          task.error = (e as Error).message;
          task.updatedAt = Date.now();
          syncTaskToStore(task);
        }
        throw e;
      } finally {
        if (offlineTimer) clearInterval(offlineTimer);
        taskControllers.delete(task.id);
        // A worker input POST still blocked on this turn can no longer
        // affect it (the turn settled without consuming its decision):
        // reject it so the worker unblocks now instead of hanging to the
        // 120s timeout. Any live waiter at this point is stale by
        // construction (respond/cancel paths delete their waiter first).
        const stale = pendingRespond.get(task.id);
        if (stale) {
          pendingRespond.delete(task.id);
          pullInputWaits.delete(task.id);
          try {
            stale.reject(new Error("turn settled"));
          } catch {}
        }
        if (task.sessionId && sessionLocks.get(task.sessionId) === task.id && task.status !== "needs_input") {
          sessionLocks.delete(task.sessionId);
        }
        wakeWaiters();
        // The new task was running at insert time, so re-evict now that it
        // has a final status; keeps the finished cap exact.
        evictTasks();
        pruneStoreTasks();
      }
    };

    const runWithFallback = async (): Promise<{ text: string; sessionId?: string; toolCalls?: unknown[]; toolCallsVerbose?: unknown[] }> => {
      let lastErr: unknown = new DaemonError(404, `unknown agent: ${to}`);
      for (let i = 0; i < candidateIds.length; i++) {
        const cid = candidateIds[i];
        const cand = peers.get(cid);
        if (!cand) {
          lastErr = new DaemonError(404, `unknown agent: ${cid}`);
          continue;
        }
        taskControllers.set(task.id, controller);
        // The primary target was authorized before dispatch. ANY other peer —
        // a fallback (i > 0) or a router override of the first choice —
        // must pass the same gates before it executes, and never receives
        // the primary peer's session.
        const primarySlot = i === 0 && cid === to;
        let runSessionId: string | undefined = primarySlot ? sessionId : undefined;
        if (!primarySlot) {
          // P0: the paired-peer allowlist applies to EVERY executed
          // candidate, not just the primary target.
          if (caller !== "owner" && !peerAllows.get(caller)?.has(cid)) {
            lastErr = new DaemonError(403, `forbidden: ${caller} may not ask ${cid}`);
            continue;
          }
          // P0: the same policy.beforeAsk authorization gate as the primary.
          try {
            if (tenonBooted) {
              const policies = tenon.useAll<PolicyApi>("agents.policy");
              for (const pol of policies) {
                if (!pol.beforeAsk) continue;
                let v: unknown;
                try {
                  v = await pol.beforeAsk({ to: cid, prompt, caller, from: o.from, trace, sessionId: undefined });
                } catch (e) {
                  if (e instanceof DaemonError) throw e;
                  if (e instanceof SuspendSignal) {
                    policySuspended = true;
                    policySuspend = (e as any).meta;
                    continue;
                  }
                  throw new DaemonError(500, "policy check failed");
                }
                if (v && typeof v === "object") {
                  const action = (v as any).action;
                  if (action === "deny") throw new DaemonError((v as any).status ?? 403, (v as any).reason ?? "forbidden");
                  if (action === "suspend") {
                    policySuspended = true;
                    policySuspend = (v as any).pendingInput;
                  }
                }
              }
            }
          } catch (e) {
            if (e instanceof SuspendSignal) throw e;
            lastErr = e instanceof DaemonError ? e : new DaemonError(500, "policy check failed");
            if (i < candidateIds.length - 1) continue;
            throw lastErr;
          }
          const prevSid = task.sessionId;
          if (prevSid && sessionLocks.get(prevSid) === task.id) sessionLocks.delete(prevSid);
          task.to = cand.id;
          task.sessionId = undefined;
          if (i > 0) {
            task.status = "running";
            task.error = undefined;
          }
          task.updatedAt = Date.now();
          syncTaskToStore(task);
          pushEvent(i > 0 ? "task.fallback" : "task.reroute", { taskId: task.id, to: cand.id });
          runSessionId = undefined;
        }
        try {
          return await executeWith(cand, runSessionId, i === candidateIds.length - 1);
        } catch (e) {
          lastErr = e;
          // A cancelled/aborted turn never retries on fallbacks.
          if (controller.signal.aborted) throw e;
          if (i < candidateIds.length - 1) continue;
          throw e;
        }
      }
      // The chain exhausted without a single execution (unknown agents or
      // allowlist denials): settle the task instead of leaking it as running.
      if (task.status === "running") {
        task.status = "failed";
        task.error = lastErr instanceof Error ? lastErr.message : String(lastErr);
        task.updatedAt = Date.now();
        syncTaskToStore(task);
        pushEvent("task.failed", { taskId: task.id, to: task.to, error: task.error });
      }
      if (task.sessionId && sessionLocks.get(task.sessionId) === task.id) sessionLocks.delete(task.sessionId);
      taskControllers.delete(task.id);
      wakeWaiters();
      evictTasks();
      pruneStoreTasks();
      throw lastErr;
    };

    if (!wait) {
      // Async: run in background, return taskId immediately.
      void runWithFallback().catch(() => {});
      return { taskId: task.id, trace: outgoing, sessionId: task.sessionId, sessionReused };
    }
    try {
      const r = await runWithFallback();
      if (task.status === "needs_input") {
        return { status: "needs_input", taskId: task.id, pendingInput: task.pendingInput, sessionId: task.sessionId, trace: outgoing, sessionReused };
      }
      return { text: r.text, sessionId: r.sessionId, taskId: task.id, trace: outgoing, sessionReused, ...(r.toolCalls ? { toolCalls: r.toolCalls } : {}) };
    } catch (e) {
      if (e instanceof DaemonError) throw e;
      // execute already marked the task; rethrow with status preserved.
      throw e;
    }
  }

  function listTasks(caller = "owner"): Task[] {
    // Live-store read-through: union persistent-store tasks (e.g. sqlite)
    // with in-memory tasks so restarts keep history visible.
    try {
      const s = getStore();
      if (s && s.id !== "store.memory") {
        for (const st of s.listTasks()) {
          if (!tasks.has(st.id)) {
            try {
              tasks.set(st.id, st as unknown as Task);
            } catch {}
          }
        }
      }
    } catch {}
    return [...tasks.values()]
      .filter((t) => caller === "owner" || t.caller === caller)
      .map((t) => toTaskRecord(t));
  }

  function getTask(id: string, caller = "owner", verbose = false): Task {
    const t = tasks.get(id);
    if (t && (caller === "owner" || t.caller === caller)) return toTaskRecord(t, verbose);
    try {
      const s = getStore();
      const st = s?.getTask(id) as unknown as Task | undefined;
      if (st && (caller === "owner" || st.caller === caller)) {
        try {
          tasks.set(st.id, st);
        } catch {}
        return toTaskRecord(st, verbose);
      }
    } catch {}
    if (!t || (caller !== "owner" && t.caller !== caller)) throw new DaemonError(404, `unknown task: ${id}`);
    return toTaskRecord(t!, verbose);
  }

  async function waitTasks(taskIds: string[], wait: "any" | "all" = "any", timeoutMs = 30_000, caller = "owner", signal?: AbortSignal): Promise<Task[]> {
    const ms = Math.max(0, Math.min(120_000, Number(timeoutMs) || 0));
    const t0 = Date.now();
    const settled = (t: Task) => t.status === "done" || t.status === "failed" || t.status === "cancelled" || t.status === "needs_input";
    for (;;) {
      const found: Task[] = [];
      for (const id of taskIds) {
        const t = tasks.get(id);
        if (!t || (caller !== "owner" && t.caller !== caller)) throw new DaemonError(404, `unknown task: ${id}`);
        found.push(toTaskRecord(t));
      }
      const done = wait === "all" ? found.every(settled) : found.some(settled);
      if (done) return found;
      if (Date.now() - t0 >= ms) return found;
      // A cancelled MCP/HTTP request stops polling here; the agent turn
      // itself keeps running (cancellation never cancels the turn).
      if (signal?.aborted) return found;
      await new Promise<void>((resolve) => {
        if (signal?.aborted) {
          resolve();
          return;
        }
        const timer = setTimeout(() => {
          waiters.delete(wake);
          signal?.removeEventListener("abort", onAbort);
          resolve();
        }, Math.min(50, Math.max(10, ms - (Date.now() - t0))));
        const wake = () => {
          clearTimeout(timer);
          waiters.delete(wake);
          signal?.removeEventListener("abort", onAbort);
          resolve();
        };
        const onAbort = () => {
          clearTimeout(timer);
          waiters.delete(wake);
          resolve();
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        waiters.add(wake);
      });
    }
  }

  async function respondTask(id: string, response: unknown, caller = "owner", wait = true, signal?: AbortSignal): Promise<Task> {
    const t = tasks.get(id);
    if (!t || (caller !== "owner" && t.caller !== caller)) throw new DaemonError(404, `unknown task: ${id}`);
    if (t.status !== "needs_input") throw new DaemonError(409, "task is not waiting for input");
    const waiter = pendingRespond.get(id);
    pushEvent("task.responded", { taskId: id, to: t.to });
    if (waiter) {
      waiter.resolve(response);
      pendingRespond.delete(id);
      if (wait) {
        // Wait for the resumed turn to settle (bounded, abortable polling).
        const t0 = Date.now();
        for (;;) {
          const cur = tasks.get(id)!;
          if (cur.status !== "running" && cur.status !== "needs_input") return toTaskRecord(cur);
          if (Date.now() - t0 > 30_000) return toTaskRecord(cur);
          if (signal?.aborted) return toTaskRecord(cur);
          await new Promise((r) => setTimeout(r, 25));
        }
      }
      return toTaskRecord(tasks.get(id)!);
    }
    // Mock path only: no live turn is blocked. Live turns (native ACP or
    // pull-route waits) always register a waiter, so reaching here for a
    // non-mock task means its wait already settled — never finalize it.
    if (!(t as any).mockInput) throw new DaemonError(409, "task is not waiting for input");
    t.status = "done";
    t.text = typeof response === "string" ? response : JSON.stringify(response ?? "");
    t.pendingInput = undefined;
    t.updatedAt = Date.now();
    syncTaskToStore(t);
    if (t.sessionId && sessionLocks.get(t.sessionId) === t.id) sessionLocks.delete(t.sessionId);
    pushEvent("task.completed", { taskId: id, to: t.to, sessionId: t.sessionId ?? null });
    wakeWaiters();
    return toTaskRecord(t);
  }

  async function sessionAction(agent: string, action: string, args: any = {}, caller = "owner"): Promise<any> {
    const p = peers.get(agent);
    if (!p) throw new DaemonError(404, `unknown agent: ${agent}`);
    if (caller !== "owner" && !peerAllows.get(caller)?.has(agent)) {
      throw new DaemonError(403, `forbidden: ${caller} may not ask ${agent}`);
    }
    const tail = Math.max(1, Math.min(200, Number(args?.tail ?? 20) || 20));
    const sid = typeof args?.sessionId === "string" ? args.sessionId : undefined;
    if (sid && caller !== "owner") {
      const owner = sessionOwners.get(sid);
      if (owner && owner !== caller) throw new DaemonError(403, "forbidden: session belongs to another caller");
    }
    const client = getPeerClient(p);
    const tryClient = async <T>(fn: (c: AcpClient) => Promise<T>, fallback: () => T): Promise<T> => {
      if (!client || client.closed) return fallback();
      try {
        return await Promise.race([fn(client), new Promise<T>((_, rej) => setTimeout(() => rej(new Error("timeout")), 8000))]);
      } catch {
        return fallback();
      }
    };
    switch (action) {
      case "new": {
        const res = await tryClient(
          async (c) => {
            await c.ensureStarted();
            return await (c as any).request("session/new", { cwd: args?.cwd ?? process.cwd(), mcpServers: [] });
          },
          () => ({ sessionId: "s_" + genToken().slice(0, 12) }),
        );
        const id = String((res as any)?.sessionId ?? (res as any)?.session_id ?? "");
        sessions.set(id, { agent, caller, createdAt: Date.now(), cwd: args?.cwd });
        syncSessionToStore(id, { agent, caller, createdAt: Date.now(), cwd: args?.cwd });
        sessionOwners.set(id, caller);
        pushEvent("session.created", { sessionId: id, agent });
        return { sessionId: id };
      }
      case "list": {
        const live = await tryClient(async (c) => await (c as any).listSessions?.(), () => null as any);
        const local = [...sessions.entries()].filter(([, s]) => s.agent === agent && (caller === "owner" || s.caller === caller)).map(([id, s]) => ({ sessionId: id, ...s }));
        if (live && Array.isArray((live as any)?.sessions)) return live;
        if (live && Array.isArray(live)) return { sessions: live };
        return { sessions: local };
      }
      case "load": {
        if (!sid) throw new DaemonError(400, "sessionId is required");
        const live = await tryClient(async (c) => await (c as any).loadSession(sid, tail), () => null as any);
        if (live) return live;
        if (!sessions.has(sid)) throw new DaemonError(404, `unknown session: ${sid}`);
        return { sessionId: sid, messages: [], totalMessages: 0 };
      }
      case "resume": {
        if (!sid) throw new DaemonError(400, "sessionId is required");
        const live = await tryClient(async (c) => await (c as any).resumeSession(sid), () => ({ sessionId: sid }));
        sessions.set(sid, { agent, caller, createdAt: Date.now() });
        syncSessionToStore(sid, { agent, caller, createdAt: Date.now() });
        sessionOwners.set(sid, caller);
        return live ?? { sessionId: sid };
      }
      case "fork": {
        if (!sid) throw new DaemonError(400, "sessionId is required");
        const res = await tryClient(async (c) => await (c as any).forkSession(sid), () => "s_" + genToken().slice(0, 12));
        const nid = typeof res === "string" ? res : String((res as any)?.sessionId ?? "");
        sessions.set(nid, { agent, caller, createdAt: Date.now() });
        syncSessionToStore(nid, { agent, caller, createdAt: Date.now() });
        sessionOwners.set(nid, caller);
        pushEvent("session.forked", { sessionId: nid, from: sid, agent });
        return { sessionId: nid };
      }
      case "close":
      case "delete": {
        if (!sid) throw new DaemonError(400, "sessionId is required");
        await tryClient(
          async (c) => {
            if (action === "close") await (c as any).closeSession(sid);
            else await (c as any).deleteSession(sid);
          },
          async () => {},
        );
        sessions.delete(sid);
        dropSessionFromStore(sid);
        pushEvent(action === "close" ? "session.closed" : "session.deleted", { sessionId: sid, agent });
        return { ok: true, sessionId: sid };
      }
      case "set_config_option":
      case "setConfigOption": {
        if (!sid) throw new DaemonError(400, "sessionId is required");
        const key = String(args?.key ?? args?.name ?? "");
        if (!key) throw new DaemonError(400, "key is required");
        const res = await tryClient(async (c) => await (c as any).setConfigOption(sid, key, args?.value), () => ({ ok: true }));
        return res ?? { ok: true };
      }
      default:
        throw new DaemonError(400, `unknown session action: ${action}`);
    }
  }

  function abortPeerTasks(peerId: string): void {
    for (const [id, t] of tasks) {
      if (t.to === peerId && (t.status === "running" || t.status === "needs_input")) {
        const waiter = pendingRespond.get(id);
        if (waiter) {
          pendingRespond.delete(id);
          try {
            waiter.reject(new Error(`agent offline: ${peerId}`));
          } catch {}
        }
        try {
          taskControllers.get(id)?.abort();
        } catch {}
      }
    }
  }

  async function cancelTask(id: string, caller = "owner"): Promise<Task> {
    const t = tasks.get(id);
    if (!t || (caller !== "owner" && t.caller !== caller)) throw new DaemonError(404, `unknown task: ${id}`);
    if (t.status === "running" || t.status === "needs_input") {
      // Reject any needs_input waiter directly so cancellation settles
      // even if the abort listener was already removed.
      const waiter = pendingRespond.get(id);
      if (waiter) {
        pendingRespond.delete(id);
        try {
          waiter.reject(new Error("aborted"));
        } catch {}
      }
      taskControllers.get(id)?.abort();
      // Give the background run a tick to mark itself; then force-mark if needed.
      await new Promise((r) => setTimeout(r, 20));
      const cur = tasks.get(id)!;
      if (cur.status === "running" || cur.status === "needs_input") {
        cur.status = "cancelled";
        cur.error = "cancelled";
        cur.updatedAt = Date.now();
        syncTaskToStore(cur);
        if (cur.sessionId && sessionLocks.get(cur.sessionId) === id) sessionLocks.delete(cur.sessionId);
        pushEvent("task.cancelled", { taskId: id, to: cur.to });
      }
      taskControllers.delete(id);
    }
    return toTaskRecord(tasks.get(id)!);
  }

  function eventVisible(e: EventEntry, caller: string): boolean {
    if (caller === "owner") return true;
    // Peers only see events for their own tasks, or addressed to themselves.
    if (typeof e.taskId === "string") {
      const t = tasks.get(e.taskId as string);
      return !!t && t.caller === caller;
    }
    if (typeof e.peerId === "string") return e.peerId === caller;
    return false;
  }

  function listEvents(cursor = 0, limit = 100, caller = "owner"): { events: EventEntry[]; nextCursor: number } {
    const lim = Math.max(1, Math.min(500, limit || 100));
    try {
      const s = getStore();
      if (s && s.id !== "store.memory") {
        const seen = new Set(events.map((e) => e.seq));
        for (const e of s.listEvents(0, 2000)) {
          if (!seen.has(e.seq)) {
            events.push(e as EventEntry);
            seen.add(e.seq);
          }
        }
        events.sort((a, b) => a.seq - b.seq);
        if (events.length > 2000) events = events.slice(-2000);
      }
    } catch {}
    const out = events.filter((e) => e.seq > cursor && eventVisible(e, caller)).slice(0, lim);
    const nextCursor = out.length ? out[out.length - 1].seq : cursor;
    return { events: out, nextCursor };
  }

  function onEvent(listener: (e: EventEntry) => void): () => void {
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
    };
  }

  function setPublicUrl(url: string): void {
    publicUrl = url;
  }

  function getPublicUrl(port = DAEMON_PORT): string {
    return publicUrl || daemonBase(port);
  }

  function json(data: unknown, status = 200): Response {
    return Response.json(data, { status });
  }

  /** Bounded JSON body reader: rejects bodies over 1 MiB (Content-Length or
   * actual size) with 413, malformed JSON with 400. Empty body reads as {}. */
  async function readJsonBody(req: Request): Promise<any> {
    const cl = Number(req.headers.get("content-length") ?? "0");
    if (Number.isFinite(cl) && cl > MAX_BODY_BYTES) throw new DaemonError(413, "body too large");
    const text = await req.text();
    if (Buffer.byteLength(text, "utf8") > MAX_BODY_BYTES) throw new DaemonError(413, "body too large");
    if (!text.trim()) return {};
    try {
      return JSON.parse(text);
    } catch {
      throw new DaemonError(400, "invalid JSON body");
    }
  }

  async function handleFetch(req: Request, srv?: any): Promise<Response> {
    // Bun closes connections idle for ~10s by default; routes that
    // legitimately hold the response open opt back out per-request below
    // via srv.timeout(req, seconds) so other routes keep the default.
    await Promise.resolve(tenonReady).catch(() => {});
    const u = new URL(req.url);
    const path = u.pathname;
    try {
      prunePairs();
      if (req.method === "POST") {
        const cl = Number(req.headers.get("content-length") ?? "0");
        if (Number.isFinite(cl) && cl > MAX_BODY_BYTES) {
          return json({ error: "body too large" }, 413);
        }
      }
      if (req.method === "GET" && path === "/health") {
        return json({ ok: true, daemon: "agents", peers: peers.size, now: Date.now() });
      }
      if (req.method === "POST" && path === "/pair/start") {
        const a = authKind(req);
        if (!a.kind) return json({ error: "unauthorized" }, 401);
        if (a.kind !== "owner") return json({ error: "forbidden" }, 403);
        const code = genPairCode();
        const expiresAt = Date.now() + PAIR_TTL_MS;
        pendingPairs.set(code, { expiresAt });
        pushEvent("pair.started", { expiresAt });
        return json({ code, expiresAt, url: getPublicUrl() });
      }
      const pairMatch = path.match(/^\/pair\/([^/]+)$/);
      if (req.method === "POST" && pairMatch) {
        const code = decodeURIComponent(pairMatch[1]).toUpperCase();
        const entry = pendingPairs.get(code);
        if (!entry) {
          pairFailStreak += 1;
          let msg = "unknown or expired code";
          if (pairFailStreak >= PAIR_MAX_STRIKES) {
            pendingPairs.clear();
            pairFailStreak = 0;
            msg = "pairing voided after 5 failed attempts; start a new pairing";
          }
          throw new DaemonError(404, msg);
        }
        pendingPairs.delete(code);
        pairFailStreak = 0;
        const body: any = await readJsonBody(req);
        const peerIdBase = sanitizePeerId(body.id ?? body.peerId ?? body.name, "");
        if (peerIdBase && isReservedPeerId(peerIdBase)) {
          throw new DaemonError(400, `peer id is reserved: ${peerIdBase}`);
        }
        let peerId = peerIdBase || `peer_${genToken().slice(0, 6)}`;
        let n = 1;
        while (peerTokensHasPeer(peerId)) {
          n += 1;
          peerId = `${peerIdBase || "peer"}-${n}`;
        }
        const token = genToken();
        peerTokens.set(token, peerId);
        peerAllows.set(peerId, new Set());
        persistPairedPeer(configPath, peerId, token);
        pushEvent("pair.completed", { peerId });
        return json({ peerId, token });
      }
      // --- Inbound HTTP pull-loop (Bearer auth) ---
      if (req.method === "GET" && path === "/join/next") {
        const a = authKind(req);
        if (!a.kind) return json({ error: "unauthorized" }, 401);
        const id = sanitizePeerId(u.searchParams.get("id") ?? "", "");
        if (!id) throw new DaemonError(400, "id is required");
        if (a.kind === "peer" && a.peerId !== id) {
          // Owner may poll any; paired peers only their own queue.
          return json({ error: "forbidden" }, 403);
        }
        let t = pullTransports.get(id);
        if (!t || (t as any).closed) {
          // A reconnecting worker must get a live transport: the previous
          // one may have been closed (client shutdown), and touch() cannot
          // reopen it. Repoint the peer so new turns use the fresh one.
          t = new HttpPullAcpTransport(id);
          pullTransports.set(id, t);
        }
        // First authorized poll registers the pull peer: pairing mints a
        // token but no PeerState, so without this an owner ask to a freshly
        // paired pull worker would 404. Never shadow a configured local
        // agent id (mirrors the WS-hello 4409 guard).
        let p = peers.get(id);
        if (!p) {
          p = { id, kind: "acp", inbound: true, pull: true, busy: 0, semActive: 0, semQueue: [], pullTransport: t, inboundOpen: true };
          peers.set(id, p as any);
          pushEvent("peer.online", { peerId: id });
        } else {
          if (!p.inbound && (p.acp || p.kind !== "acp")) throw new DaemonError(409, `id in use by a local agent: ${id}`);
          if (p.pull) p.pullTransport = t;
          // A poll proves liveness and ends any bye grace: a worker that
          // went quiet (offlineTimer, grace-window expiry) or said bye is
          // back as soon as it polls again.
          if (p.inbound) {
            p.inboundOpen = true;
            delete (p as any).byeAt;
          }
        }
        // A fresh poll proves the worker is alive: cancel a stale bye.
        t.rejoin();
        t.touch();
        // Long-poll briefly for queued outbound frames.
        const t0 = Date.now();
        for (;;) {
          const msgs = t.drainNext();
          if (msgs.length) return json({ messages: msgs });
          if (Date.now() - t0 > 1500) return json({ messages: [] });
          if ((req.signal as AbortSignal)?.aborted) return json({ messages: [] });
          await new Promise((r) => setTimeout(r, 50));
        }
      }
      const replyMatch = path.match(/^\/join\/reply\/([^/]+)$/);
      if (req.method === "POST" && replyMatch) {
        const a = authKind(req);
        if (!a.kind) return json({ error: "unauthorized" }, 401);
        const reqId = decodeURIComponent(replyMatch[1]);
        const body: any = await readJsonBody(req);
        const peerId = typeof body.peerId === "string" ? body.peerId : typeof body.id === "string" ? body.id : a.kind === "peer" ? a.peerId : undefined;
        const t = (peerId && pullTransports.get(peerId)) ?? [...pullTransports.values()][0];
        const msg: any =
          body && typeof body === "object" && body.jsonrpc === "2.0"
            ? body
            : { jsonrpc: "2.0", id: isNaN(Number(reqId)) ? reqId : Number(reqId), ...(body?.error !== undefined ? { error: body.error } : { result: body?.result ?? body }) };
        if (t) t.deliver(msg);
        else {
          // Fallback: deliver to any inbound client waiting for this id.
          for (const p of peers.values()) {
            try {
              (p.client as any)?.underlyingTransport?.deliver?.(msg);
            } catch {}
          }
        }
        return json({ ok: true });
      }
      if (req.method === "POST" && path === "/join/update") {
        const a = authKind(req);
        if (!a.kind) return json({ error: "unauthorized" }, 401);
        const body: any = await readJsonBody(req);
        const peerId = typeof body.peerId === "string" ? body.peerId : a.kind === "peer" ? a.peerId : undefined;
        const msg = { jsonrpc: "2.0", method: "session/update", params: { sessionId: body.sessionId, update: body.update ?? body } };
        const t = (peerId && pullTransports.get(peerId)) ?? [...pullTransports.values()][0];
        if (t) t.deliver(msg);
        return json({ ok: true });
      }
      /** Locate the task a worker-initiated permission/elicitation POST applies to.
       * The authenticated role travels separately from the peer id: owner
       * access comes only from the role, never from a colliding name. A
       * paired worker may only initiate input for turns assigned to it
       * (t.to): task ownership (t.caller) is not sufficient, otherwise a
       * peer allowed to ask another worker could hijack that worker's input
       * flow and receive the owner's decision itself. */
      function findPullTask(auth: { kind: "owner" | "peer" | null; peerId?: string }, body: any, kind: string): Task {
        const isOwner = auth.kind === "owner";
        const scopeId = auth.peerId;
        const bTask = typeof body?.taskId === "string" ? body.taskId : undefined;
        if (bTask) {
          const t = tasks.get(bTask);
          if (!t || (!isOwner && t.to !== scopeId)) {
            throw new DaemonError(404, `unknown task: ${bTask}`);
          }
          if (t.status !== "running" && t.status !== "needs_input") throw new DaemonError(409, "task is not waiting for input");
          if ((t as any).mockInput) throw new DaemonError(409, "task is not attached to a live turn");
          // An explicit id for a queued turn must not hijack the worker's
          // question: only the turn holding the worker's slot may ask.
          const bActive = pullActiveTasks.get(t.to);
          if (bActive && bActive.size > 0 && !bActive.has(t.id)) {
            throw new DaemonError(409, "task is not executing on the worker");
          }
          return t;
        }
        const hint =
          typeof body?.peerId === "string"
            ? body.peerId
            : typeof body?.id === "string"
              ? body.id
              : undefined;
        const scopePeer = hint ?? (!isOwner ? scopeId : undefined);
        const cands = [...tasks.values()]
          .filter((t) => t.status === "running" || t.status === "needs_input")
          // Mock input tasks have no live turn: a worker-initiated wait must
          // never attach to them (their waiter belongs to respondTask).
          .filter((t) => !(t as any).mockInput)
          .filter((t) => {
            if (!isOwner && t.to !== scopeId) return false;
            if (scopePeer && t.to !== scopePeer) return false;
            return true;
          })
          .sort((x, y) => y.createdAt - x.createdAt);
        if (!cands.length) throw new DaemonError(404, `no running task for ${kind} request`);
        // Prefer the turn actually executing on the worker: queued turns also
        // report "running", so newest-first could select a turn the worker
        // hasn't started. While the worker holds work in its slot, only a
        // turn in the slot may ask (explicitly or by fallback); with nothing
        // executing, fall back to newest (workers don't know taskIds).
        if (scopePeer) {
          const active = pullActiveTasks.get(scopePeer);
          if (active && active.size > 0) {
            const hits = cands.filter((t) => active.has(t.id));
            if (hits.length === 1) return hits[0];
            throw new DaemonError(409, hits.length > 1 ? "ambiguous: specify taskId" : "task is not executing on the worker");
          }
        } else {
          // No worker hint (owner tooling): still never select a queued turn
          // while another turn is executing. Accept a unique executing match;
          // demand a hint/taskId when several execute.
          const executing = new Set<string>();
          for (const set of pullActiveTasks.values()) for (const id of set) executing.add(id);
          if (executing.size > 0) {
            const hits = cands.filter((t) => executing.has(t.id));
            if (hits.length === 1) return hits[0];
            throw new DaemonError(409, hits.length > 1 ? "ambiguous: specify taskId" : "task is not executing on the worker");
          }
        }
        return cands[0];
      }
      /** Bridge a worker-initiated input request to the owner's respondTask.
       * Restores the live turn (status running, no dangling pendingInput) on
       * every settlement path: success, timeout, or worker disconnect. The
       * restore only applies while the task is still waiting: the turn may
       * have settled (cancelled/done) while the request was in flight, and
       * a settled task must never flip back to running. */
      async function awaitPullDecision(target: Task, req: Request, kind: string, reqId: string, body: any): Promise<unknown> {
        if (pendingRespond.has(target.id)) throw new DaemonError(409, "task is already waiting for input");
        // This POST stays open up to 120s for the owner's decision: opt out
        // of Bun's ~10s idle connection timeout for this request only.
        try {
          srv?.timeout?.(req, 150);
        } catch {}
        // The transport this wait started on: on success the worker resumes
        // from it, so it gets a fresh poll grace period (below). Captured
        // up front to detect replacement mid-wait.
        const waitTransport = pullTransports.get(target.to);
        // Route metadata is authoritative: a payload must not override the
        // request's kind or input-request id in the recorded task state.
        const pending = { ...(body && typeof body === "object" ? body : { params: body }), kind, reqId };
        target.status = "needs_input";
        target.pendingInput = pending;
        target.updatedAt = Date.now();
        pushEvent("task.needs_input", { taskId: target.id, to: target.to, pendingInput: pending });
        wakeWaiters();
        const settle = (): void => {
          // Only a still-waiting turn goes back to running: the turn may
          // have settled (cancelled/failed/done) while the input request
          // was in flight (ask abort, offline abort, late worker reply).
          if (target.status !== "needs_input") return;
          if (target.pendingInput !== pending) return;
          target.status = "running";
          target.pendingInput = undefined;
          target.updatedAt = Date.now();
          wakeWaiters();
        };
        return await new Promise((resolve, reject) => {
          if ((req.signal as AbortSignal)?.aborted) {
            settle();
            reject(new DaemonError(499, "worker disconnected"));
            return;
          }
          let timer: ReturnType<typeof setTimeout> | undefined;
          const cleanup = (): void => {
            if (timer) clearTimeout(timer);
            timer = undefined;
            (req.signal as AbortSignal)?.removeEventListener("abort", onAbort);
            if (pendingRespond.get(target.id) === waiter) pendingRespond.delete(target.id);
            // The wait no longer counts as liveness for the turn.
            pullInputWaits.delete(target.id);
          };
          const waiter = {
            resolve: (v: any) => {
              cleanup();
              settle();
              // The worker resumes on the same transport right after this
              // response: give it a fresh poll grace period so the offline
              // watcher cannot close the client before its next message.
              // Only when the transport is still current (no disconnect or
              // replacement mid-wait).
              try {
                if (waitTransport && pullTransports.get(target.to) === waitTransport) waitTransport.touch();
              } catch {}
              resolve(v);
            },
            reject: (e: Error) => {
              cleanup();
              settle();
              reject(e);
            },
            taskId: target.id,
          };
          const onAbort = (): void => {
            cleanup();
            settle();
            reject(new DaemonError(499, "worker disconnected"));
          };
          (req.signal as AbortSignal)?.addEventListener("abort", onAbort, { once: true });
          pendingRespond.set(target.id, waiter);
          // While this wait is open the worker is blocked on it, not
          // polling: count it as liveness for the worker's turns (the
          // offline watcher exempts the worker while any of its input
          // waits is live).
          pullInputWaits.set(target.id, target.to);
          // Bound the wait: the timer is owned by this waiter and released
          // through the shared cleanup path (which also removes the abort
          // listener), so it can never kill a later waiter on the same task.
          timer = setTimeout(() => {
            if (pendingRespond.get(target.id) === waiter) {
              cleanup();
              settle();
              reject(new DaemonError(504, `${kind} wait timed out`));
            }
          }, 120_000);
          (timer as any)?.unref?.();
        });
      }
      const permMatch = path.match(/^\/join\/permission\/([^/]+)$/);
      if (req.method === "POST" && permMatch) {
        const a = authKind(req);
        if (!a.kind) return json({ error: "unauthorized" }, 401);
        const reqId = decodeURIComponent(permMatch[1]);
        const body: any = await readJsonBody(req);
        const target = findPullTask(a, body, "permission");
        const decision: unknown = await awaitPullDecision(target, req, "permission", reqId, body);
        // The worker gets the decision as this POST's response body. Never
        // inject it into the ACP stream via deliver(): deliver() feeds the
        // daemon-side client, and a colliding request id would complete an
        // unrelated pending ACP request with this decision.
        return json({ result: decision });
      }
      const elicitMatch = path.match(/^\/join\/elicit\/([^/]+)$/);
      if (req.method === "POST" && elicitMatch) {
        const a = authKind(req);
        if (!a.kind) return json({ error: "unauthorized" }, 401);
        const reqId = decodeURIComponent(elicitMatch[1]);
        const body: any = await readJsonBody(req);
        const target = findPullTask(a, body, "elicitation");
        const decision: unknown = await awaitPullDecision(target, req, "elicitation", reqId, body);
        // HTTP-only, like permission: no ACP-stream injection.
        return json({ result: decision });
      }
      if (req.method === "POST" && path === "/join/bye") {
        const a = authKind(req);
        if (!a.kind) return json({ error: "unauthorized" }, 401);
        const body: any = await readJsonBody(req).catch(() => ({}));
        // A paired peer may only bye itself: the body must not select
        // another worker's id (that would cancel that worker's live turns).
        const id = a.kind === "peer" ? a.peerId : typeof body.id === "string" ? body.id : undefined;
        if (id) {
          const p = peers.get(id);
          // Leave effects apply to registered inbound workers only: a
          // paired identity colliding with a configured local-agent name
          // must not cancel that agent's turns (the poll route already
          // rejects the collision with 409).
          if (p && !p.inbound) throw new DaemonError(404, `unknown worker: ${id}`);
          if (p) {
            // Retire the pull transport itself (not just the client): an
            // ask during the grace period must not create a client or queue
            // work on the departed transport for a later poll to drain.
            // Detach the peer-held reference too: the next poll installs a
            // fresh transport and the next turn binds to it. Presence stays
            // online through the grace window via p.byeAt (below).
            pullTransports.get(id)?.markBye();
            pullTransports.delete(id);
            p.byeAt = Date.now();
            abortPeerTasks(id);
            if (p.pull) {
              try {
                await p.client?.close().catch(() => {});
              } catch {}
              p.client = undefined;
              try {
                await (p.pullTransport as any)?.close?.().catch(() => {});
              } catch {}
              delete (p as any).pullTransport;
            }
            // 15s grace window: keep inboundOpen until the window lapses.
            setTimeout(() => {
              const t = pullTransports.get(id);
              if ((!t || !t.isOnline()) && p.inboundOpen) {
                p.inboundOpen = false;
                pushEvent("peer.offline", { peerId: id });
              }
            }, HttpPullAcpTransport.GRACE_MS + 100);
          }
        }
        return json({ ok: true });
      }
      if (req.method === "GET" && (path === "/join" || path === "/acp")) {
        // Non-upgrade probe: still requires auth, like the WS upgrade itself.
        // Reject ?token= query params with 401 (header-only bearer tokens).
        if (u.searchParams.has("token")) return json({ error: "unauthorized" }, 401);
        if (!authorized(req)) return json({ error: "unauthorized" }, 401);
        return json({ error: "websocket required: upgrade to WS" }, 426);
      }
      // Everything below (except the two public routes above) requires an
      // owner or paired-peer bearer token. Unknown paths 401 too when
      // unauthenticated so probes learn nothing.
      const auth = authKind(req);
      if (!auth.kind) return json({ error: "unauthorized" }, 401);
      const caller = auth.kind === "owner" ? "owner" : (auth.peerId as string);
      // --- Tenon mechanic routes (owner-only + loopback-only) ---
      if (path === "/tenon/inspect" || path === "/tenon/swap") {
        if (auth.kind !== "owner") return json({ error: "forbidden" }, 403);
        if (!isLoopbackHost(req)) return json({ error: "forbidden" }, 403);
      }
      if (req.method === "GET" && path === "/tenon/inspect") {
        await Promise.resolve(tenonReady).catch(() => {});
        return json({ ok: true, parts: tenon.inspectAll(), diagnostics: tenon.diagnostics });
      }
      if (req.method === "POST" && path === "/tenon/swap") {
        await Promise.resolve(tenonReady).catch(() => {});
        const body: any = await readJsonBody(req);
        const file = typeof body.file === "string" ? body.file : "";
        if (!file) return json({ ok: false, error: "file is required" }, 400);
        const absFile = resolve(process.cwd(), file);
        try {
          // Trust gate for repo-layer files.
          const cwd = typeof body.cwd === "string" && body.cwd ? resolve(body.cwd as string) : process.cwd();
          const { guardRepoPart } = await import("@orkestrate/tenon");
          try {
            guardRepoPart(APP_NAME, absFile, cwd);
          } catch (e) {
            return json({ ok: false, error: (e as Error).message }, 400);
          }
          const def = await loadPartFile(absFile);
          if (typeof body.slot === "string" && body.slot && def.slot !== body.slot) {
            return json({ ok: false, error: `slot mismatch: part slot ${def.slot} != ${body.slot}` }, 400);
          }
          const res = await tenon.swapPart(def as any);
          if (!res.ok) {
            return json({ ok: false, error: (res.diagnostic as any)?.message ?? "swap failed" }, 400);
          }
          // A swap to a populated store (e.g. sqlite) must hydrate before
          // the next prune, or saved history would be deleted as unknown.
          try {
            hydrateFromStore();
          } catch {}
          return json({ ok: true, id: def.id, slot: def.slot, version: (def as any).version });
        } catch (e) {
          return json({ ok: false, error: (e as Error).message }, 400);
        }
      }
      if (req.method === "POST" && path === "/revoke") {
        if (auth.kind !== "owner") return json({ error: "forbidden" }, 403);
        const body: any = await readJsonBody(req);
        const id = String(body.id ?? "").trim();
        if (!id) throw new DaemonError(404, "unknown peer");
        let found = false;
        for (const pid of peerTokens.values()) {
          if (pid === id) {
            found = true;
            break;
          }
        }
        if (!found) throw new DaemonError(404, `unknown peer: ${id}`);
        for (const [tok, pid] of [...peerTokens]) {
          if (pid === id) peerTokens.delete(tok);
        }
        peerAllows.delete(id);
        removePairedPeer(configPath, id);
        const set = joinSockets.get(id);
        if (set) {
          for (const s of [...set]) {
            try {
              s.close(4401, "revoked");
            } catch {}
          }
          joinSockets.delete(id);
        }
        const p = peers.get(id);
        if (p && p.inbound) {
          p.inboundOpen = false;
          try {
            await p.client?.close().catch(() => {});
          } catch {}
          p.client = undefined;
        }
        pullTransports.delete(id);
        pushEvent("peer.revoked", { peerId: id });
        return json({ ok: true, id });
      }
      if (req.method === "POST" && path === "/allow") {
        if (auth.kind !== "owner") return json({ error: "forbidden" }, 403);
        const body: any = await readJsonBody(req);
        const id = String(body.id ?? "").trim();
        const agents = Array.isArray(body.agents)
          ? body.agents.filter((x: unknown): x is string => typeof x === "string")
          : null;
        if (!id || !agents || typeof body.allow !== "boolean") {
          throw new DaemonError(400, "requires {id: string, agents: string[], allow: boolean}");
        }
        if (!peerTokensHasPeer(id)) throw new DaemonError(404, `unknown peer: ${id}`);
        const set = peerAllows.get(id) ?? new Set<string>();
        for (const a of agents) {
          if (body.allow) set.add(a);
          else set.delete(a);
        }
        peerAllows.set(id, set);
        const next = persistAllow(configPath, id, agents, body.allow);
        pushEvent("peer.allow", { peerId: id, allow: next });
        return json({ ok: true, id, allow: next });
      }
      if (req.method === "POST" && path === "/peers") {
        if (auth.kind !== "owner") return json({ error: "forbidden" }, 403);
        const body: any = await readJsonBody(req);
        const id = String(body.id ?? "").trim();
        if (!PEER_ID_RE.test(id)) throw new DaemonError(400, "requires valid {id} matching /^[a-zA-Z0-9._-]{1,64}$/");
        const hasAcp = body.acp !== undefined && body.acp !== null;
        const hasWs = body.ws !== undefined && body.ws !== null;
        const hasHttp = body.http !== undefined && body.http !== null;
        const count = (hasAcp ? 1 : 0) + (hasWs ? 1 : 0) + (hasHttp ? 1 : 0);
        if (count !== 1) throw new DaemonError(400, "requires exactly one of {acp, ws, http}");
        const extra: Partial<PeerDef> = {};
        if (typeof body.description === "string") extra.description = body.description;
        if (typeof body.concurrency === "number") extra.concurrency = body.concurrency;
        if (typeof body.idleTimeoutMs === "number") extra.idleTimeoutMs = body.idleTimeoutMs;
        if (Array.isArray(body.capabilities)) extra.capabilities = body.capabilities.filter((x: unknown) => typeof x === "string");
        if (body.configOptions && typeof body.configOptions === "object") extra.configOptions = body.configOptions;
        if (Array.isArray(body.authMethods)) extra.authMethods = body.authMethods;
        let def: PeerDef;
        if (hasAcp) {
          if (typeof body.acp.command !== "string" || !body.acp.command) {
            throw new DaemonError(400, "requires {id, acp: {command, args?}}");
          }
          const args = Array.isArray(body.acp.args) ? body.acp.args.map((x: unknown) => String(x)) : [];
          def = { id, kind: "acp", acp: { command: body.acp.command, args }, ...extra };
        } else if (hasWs) {
          if (typeof body.ws.url !== "string" || !body.ws.url) {
            throw new DaemonError(400, "requires {id, ws: {url, token?}}");
          }
          def = {
            id,
            kind: "ws",
            ws: { url: body.ws.url, ...(body.ws.token ? { token: String(body.ws.token) } : {}) },
            ...extra,
          };
        } else {
          if (typeof body.http.url !== "string" || !body.http.url) {
            throw new DaemonError(400, "requires {id, http: {url, token?}}");
          }
          def = {
            id,
            kind: "http",
            httpUrl: body.http.url,
            ...(body.http.token ? { httpToken: String(body.http.token) } : {}),
            ...extra,
          };
        }
        upsertPeer(def);
        return json({ ok: true, peer: peerToJson(def) });
      }
      const peerDelMatch = path.match(/^\/peers\/([^/]+)$/);
      if (req.method === "DELETE" && peerDelMatch) {
        if (auth.kind !== "owner") return json({ error: "forbidden" }, 403);
        const id = decodeURIComponent(peerDelMatch[1]);
        removePeer(id);
        return json({ ok: true, id });
      }
      if (req.method === "GET" && path === "/agents") {
        // Disk capability cache: never cold-spawn binaries here.
        // ?refresh=1 probes live (owner or allowed peer).
        if (u.searchParams.get("refresh") === "1") {
          for (const p of peers.values()) {
            try {
              await probePeer(p);
            } catch {}
          }
        }
        const out: any = { agents: await listAgents() };
        // Owner-only: expose each paired peer's allow list (cheap roster).
        if (auth.kind === "owner") {
          out.paired = [...peerAllows.entries()].map(([id, set]) => ({ id, allow: [...set].sort() }));
        }
        return json(out);
      }
      const agentIdMatch = path.match(/^\/agents\/([^/]+)$/);
      if (req.method === "GET" && agentIdMatch) {
        const id = decodeURIComponent(agentIdMatch[1]);
        const p = peers.get(id);
        if (!p) throw new DaemonError(404, `unknown agent: ${id}`);
        let entry: CapCacheEntry = {};
        try {
          entry = await probePeer(p);
        } catch {}
        const cache = capCache();
        const cached = cache[id] ?? entry;
        const agents = await listAgents();
        const base = agents.find((a) => a.id === id);
        return json({
          agent: {
            ...(base ?? { id, kind: p.kind, status: peerStatus(p) }),
            description: p.description ?? cached.description,
            capabilities: p.capabilities ?? cached.capabilities,
            agentInfo: (cached as any).agentInfo,
            agentCapabilities: (cached as any).agentCapabilities,
            authMethods: p.authMethods ?? (cached as any).authMethods,
            configOptions: p.configOptions ?? (cached as any).configOptions,
            concurrency: concurrencyOf(p) === Infinity ? "unlimited" : concurrencyOf(p),
            idleTimeoutMs: p.idleTimeoutMs,
          },
        });
      }
      if (req.method === "POST" && path === "/ask") {
        const body: any = await readJsonBody(req);
        if (typeof body.prompt !== "string" || !body.prompt) {
          throw new DaemonError(400, "prompt is required");
        }
        if (body.prompt.length > MAX_PROMPT_CHARS) {
          throw new DaemonError(400, `prompt too large: max ${MAX_PROMPT_CHARS} chars`);
        }
        try {
          const r = await ask(String(body.to ?? ""), body.prompt, {
            sessionId: typeof body.sessionId === "string" ? body.sessionId : undefined,
            wait: body.wait ?? true,
            from: body.from,
            trace: Array.isArray(body.trace)
              ? body.trace.slice(0, MAX_TRACE_HOPS).map((x: unknown) => String(x).slice(0, 64))
              : [],
            signal: req.signal,
            caller,
            blocks: Array.isArray(body.blocks) ? body.blocks : undefined,
            config: body.config && typeof body.config === "object" ? body.config : undefined,
            meta: body._meta && typeof body._meta === "object" ? body._meta : undefined,
          });
          return json(r);
        } catch (e) {
          if (e instanceof DaemonError && e.status === 409) {
            return json({ error: (e as Error).message, ...(e.data ?? {}) }, 409);
          }
          throw e;
        }
      }
      // --- Session routes ---
      const sessMatch = path.match(/^\/sessions\/([^/]+)$/);
      if (req.method === "POST" && sessMatch) {
        const action = decodeURIComponent(sessMatch[1]);
        const body: any = await readJsonBody(req);
        const agent = String(body.to ?? body.agent ?? "");
        if (!agent) throw new DaemonError(400, "to (agent) is required");
        const r = await sessionAction(agent, action, body, caller);
        return json(r);
      }
      if (req.method === "GET" && path === "/sessions") {
        const agent = String(u.searchParams.get("to") ?? u.searchParams.get("agent") ?? "");
        if (!agent) throw new DaemonError(400, "to (agent) is required");
        return json(await sessionAction(agent, "list", {}, caller));
      }
      if (req.method === "GET" && path === "/tasks") {
        return json({ tasks: listTasks(caller) });
      }
      const waitMatch = path === "/tasks/wait";
      if (req.method === "POST" && waitMatch) {
        const body: any = await readJsonBody(req);
        const ids = Array.isArray(body.taskIds) ? body.taskIds.map((x: unknown) => String(x)) : typeof body.taskId === "string" ? [body.taskId] : [];
        if (!ids.length) throw new DaemonError(400, "taskIds is required");
        const w = body.wait === "all" ? "all" : "any";
        const ms = Math.max(0, Math.min(120_000, Number(body.timeoutMs ?? 30_000)));
        try {
          srv?.timeout?.(req, Math.min(200, Math.ceil(ms / 1000) + 10));
        } catch {}
        const t = await waitTasks(ids, w, ms, caller, req.signal as AbortSignal | undefined);
        return json({ tasks: t });
      }
      const respondMatch = path.match(/^\/tasks\/([^/]+)\/respond$/);
      if (req.method === "POST" && respondMatch) {
        const body: any = await readJsonBody(req);
        try {
          srv?.timeout?.(req, 45);
        } catch {}
        const t = await respondTask(decodeURIComponent(respondMatch[1]), body.response, caller, body.wait ?? true, req.signal as AbortSignal | undefined);
        return json({ task: t });
      }
      const taskMatch = path.match(/^\/tasks\/([^/]+)$/);
      if (req.method === "GET" && taskMatch) {
        const verbose = u.searchParams.get("verbose") === "1";
        return json({ task: getTask(decodeURIComponent(taskMatch[1]), caller, verbose) });
      }
      const cancelMatch = path.match(/^\/tasks\/([^/]+)\/cancel$/);
      if (req.method === "POST" && cancelMatch) {
        return json({ task: await cancelTask(decodeURIComponent(cancelMatch[1]), caller) });
      }
      if (req.method === "GET" && path === "/events") {
        const cursor = Number(u.searchParams.get("cursor") ?? "0") || 0;
        const limit = Number(u.searchParams.get("limit") ?? "100") || 100;
        return json(listEvents(cursor, limit, caller));
      }
      if (req.method === "GET" && path === "/events/stream") {
        const cursor = Number(u.searchParams.get("cursor") ?? "0") || 0;
        const streamCaller = caller;
        const stream = new ReadableStream({
          start(controller) {
            const enc = new TextEncoder();
            const send = (e: EventEntry) => {
              if (!eventVisible(e, streamCaller)) return;
              try {
                controller.enqueue(enc.encode(`id: ${e.seq}\ndata: ${JSON.stringify(e)}\n\n`));
              } catch {}
            };
            for (const e of events.filter((e) => e.seq > cursor)) send(e);
            const off = onEvent(send);
            const hb = setInterval(() => {
              try {
                controller.enqueue(enc.encode(`: heartbeat\n\n`));
              } catch {}
            }, 25_000);
            (req.signal as AbortSignal)?.addEventListener(
              "abort",
              () => {
                clearInterval(hb);
                off();
                try {
                  controller.close();
                } catch {}
              },
              { once: true },
            );
          },
        });
        return new Response(stream, {
          headers: {
            "content-type": "text/event-stream",
            "cache-control": "no-cache",
            connection: "keep-alive",
          },
        });
      }
      return json({ error: "not found" }, 404);
    } catch (e) {
      const status = e instanceof DaemonError ? e.status : 500;
      const data = e instanceof DaemonError && e.data ? e.data : {};
      return json({ error: (e as Error).message, ...data }, status);
    }
  }

  function peerTokensHasPeer(peerId: string): boolean {
    for (const id of peerTokens.values()) {
      if (id === peerId) return true;
    }
    return false;
  }

  function serve(port = DAEMON_PORT): any {
    void Promise.resolve(tenonReady).catch(() => {});
    const server = Bun.serve({
      hostname: DAEMON_HOST,
      port,
      fetch: (req: Request, srv: any) => {
        const u = new URL(req.url);
        if (u.pathname === "/join" || u.pathname === "/acp") {
          prunePairs();
          // Reject ?token= query params with 401 pre-upgrade (header-only auth).
          if (u.searchParams.has("token")) return json({ error: "unauthorized" }, 401);
          if (req.headers.get("upgrade")?.toLowerCase() !== "websocket") {
            if (!authorized(req)) return json({ error: "unauthorized" }, 401);
            return json({ error: "websocket required: upgrade to WS" }, 426);
          }
          if (u.pathname === "/join") {
            // Browser-safe: allow headerless upgrade; hello.token (5s timeout) decides.
            const auth = authKind(req);
            const ok = srv.upgrade(req, {
              data: {
                route: "join",
                helloed: false,
                authPeerId: auth.kind === "peer" ? auth.peerId : undefined,
                authOwner: auth.kind === "owner",
                helloTimer: undefined as any,
              },
            });
            if (!ok) return json({ error: "websocket upgrade failed" }, 500);
            return undefined as any;
          }
          const agent = u.searchParams.get("agent") ?? "";
          const p = peers.get(agent);
          if (!p || !p.acp) return json({ error: `unknown agent: ${agent}` }, 404);
          const auth = authKind(req);
          if (!auth.kind) return json({ error: "unauthorized" }, 401);
          if (auth.kind === "peer" && !peerAllows.get(auth.peerId as string)?.has(agent)) {
            return json({ error: `forbidden: ${auth.peerId} may not ask ${agent}` }, 403);
          }
          const ok = srv.upgrade(req, { data: { route: "acp", agent } });
          if (!ok) return json({ error: "websocket upgrade failed" }, 500);
          return undefined as any;
        }
        return handleFetch(req, srv);
      },
      websocket: {
        open(ws: any) {
          const data = ws.data as any;
          if (data?.route === "acp") {
            void proxyLocalAcp(ws, String(data.agent ?? ""));
          } else if (data?.route === "join") {
            const helloMs =
              typeof opts.helloTimeoutMs === "number" && Number.isFinite(opts.helloTimeoutMs)
                ? Math.max(1, opts.helloTimeoutMs)
                : 5000;
            try {
              data.helloTimer = setTimeout(() => {
                try {
                  if (!ws.data?.helloed) ws.close(4401, "hello timeout");
                } catch {}
              }, helloMs);
            } catch {}
          }
        },
        message(ws: any, msg: any) {
          const data = ws.data as any;
          try {
            if (data?.route === "join") handleJoinMessage(ws, String(msg));
            else if (data?.route === "acp") {
              const proc = data?.proc;
              if (proc) {
                try {
                  (proc.stdin as any)?.write?.(String(msg) + "\n");
                } catch {}
              }
            }
          } catch {}
        },
        close(ws: any) {
          const data = ws.data as any;
          try {
            if (data?.helloTimer) clearTimeout(data.helloTimer);
          } catch {}
          try {
            data?.transport?.markClosed?.();
          } catch {}
          if (data?.route === "join" && data?.peerId) {
            const set = joinSockets.get(String(data.peerId));
            let remaining = 0;
            if (set) {
              set.delete(ws);
              remaining = set.size;
              if (set.size === 0) joinSockets.delete(String(data.peerId));
            }
            // Only the last socket's close changes peer state: an older
            // socket closing after a replacement was registered must not
            // mark the replacement offline or cancel its turns.
            if (remaining === 0) {
              const p = peers.get(String(data.peerId));
              if (p && p.inbound && !p.pull) {
                // WS peers go offline on close; pull peers use the 15s grace window.
                p.inboundOpen = false;
                pushEvent("peer.offline", { peerId: p.id });
                try { abortPeerTasks(String(data.peerId)); } catch {}
              } else if (p && p.inbound && p.pull) {
                try { abortPeerTasks(String(data.peerId)); } catch {}
              }
            }
          }
          if (data?.route === "acp" && data?.proc) {
            try {
              data.proc.kill();
            } catch {}
          }
        },
      },
    });
    return server;
  }

  function handleJoinMessage(ws: any, text: string): void {
    const data = ws.data as any;
    if (!data.helloed) {
      let hello: any;
      try {
        hello = JSON.parse(text);
      } catch {
        try {
          ws.close(4400, "first frame must be hello JSON");
        } catch {}
        return;
      }
      if (!hello || hello.t !== "hello" || typeof hello.id !== "string" || !hello.id) {
        try {
          ws.close(4400, "first frame must be {t:hello,id,...}");
        } catch {}
        return;
      }
      const helloToken = typeof hello.token === "string" ? hello.token : "";
      let peerId: string | undefined;
      if (typeof data.authPeerId === "string" && data.authPeerId) {
        // Paired Bearer token: bind to the registered id (prevent spoofing).
        peerId = data.authPeerId;
      } else if (data.authOwner) {
        peerId = sanitizePeerId(hello.id, `peer_${genToken().slice(0, 6)}`);
      } else if (helloToken) {
        if (isOwnerToken(helloToken)) {
          peerId = sanitizePeerId(hello.id, `peer_${genToken().slice(0, 6)}`);
        } else {
          const mapped = tokenPeerId(helloToken);
          if (!mapped) {
            try {
              ws.close(4401, "invalid hello token");
            } catch {}
            return;
          }
          if (isReservedPeerId(mapped)) {
            // A pre-existing pairing under a reserved name stays locked out
            // (mirrors the authKind quarantine): revoke + re-pair to recover.
            try {
              ws.close(4401, "reserved peer id");
            } catch {}
            return;
          }
          peerId = mapped;
        }
      } else {
        try {
          ws.close(4401, "missing hello token");
        } catch {}
        return;
      }
      peerId = sanitizePeerId(peerId, `peer_${genToken().slice(0, 6)}`);
      const existing = peers.get(peerId);
      if (existing && !existing.inbound) {
        try {
          ws.close(4409, `id in use by a local agent: ${peerId}`);
        } catch {}
        return;
      }
      const transport = new WsAcpTransport(
        (t) => {
          try {
            ws.send(t);
          } catch {}
        },
        () => {
          try {
            ws.close();
          } catch {}
        },
      );
      const client = new AcpClient(transport);
      data.helloed = true;
      try {
        if (data.helloTimer) clearTimeout(data.helloTimer);
      } catch {}
      data.peerId = peerId;
      data.transport = transport;
      // Register pull transport lazily too (for hybrid peers).
      if (!pullTransports.has(peerId)) {
        pullTransports.set(peerId, new HttpPullAcpTransport(peerId));
      }
      let set = joinSockets.get(peerId);
      if (!set) {
        set = new Set();
        joinSockets.set(peerId, set);
      }
      set.add(ws);
      let p = peers.get(peerId);
      if (!p) {
        p = { id: peerId, kind: "acp", inbound: true, busy: 0, semActive: 0, semQueue: [] };
        peers.set(peerId, p);
      }
      p.inbound = true;
      p.kind = "acp";
      // Swap in the fresh live client (close any stale one without killing the socket).
      if (p.client && p.client !== client && !p.client.closed) {
        void p.client.close().catch(() => {});
      }
      p.client = client;
      p.inboundOpen = true;
      p.lastFailure = undefined;
      p.lastFailureAt = undefined;
      try {
        ws.send(JSON.stringify({ t: "welcome", ok: true, id: peerId }));
      } catch {}
      pushEvent("peer.online", { peerId });
      return;
    }
    try {
      data.transport?.deliverText(text);
    } catch {}
  }

  async function proxyLocalAcp(ws: any, agentId: string): Promise<void> {
    const p = peers.get(agentId);
    const data = ws.data as any;
    if (!p?.acp) {
      try {
        ws.send(JSON.stringify({ jsonrpc: "2.0", error: { code: -32601, message: `unknown agent: ${agentId}` } }));
      } catch {}
      try {
        ws.close();
      } catch {}
      return;
    }
    let proc: any;
    try {
      proc = Bun.spawn([p.acp.command, ...p.acp.args], {
        stdin: "pipe",
        stdout: "pipe",
        stderr: "pipe",
      });
    } catch {
      try {
        ws.close();
      } catch {}
      return;
    }
    data.proc = proc;
    void (async () => {
      try {
        const reader = (proc.stdout as ReadableStream<Uint8Array>).getReader();
        const dec = new TextDecoder();
        let buf = "";
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          let i: number;
          while ((i = buf.indexOf("\n")) >= 0) {
            const line = buf.slice(0, i).trim();
            buf = buf.slice(i + 1);
            if (line) {
              try {
                ws.send(line);
              } catch {
                break;
              }
            }
          }
        }
      } catch {}
      try {
        ws.close();
      } catch {}
    })();
    void (async () => {
      try {
        const reader = (proc.stderr as ReadableStream<Uint8Array>).getReader();
        for (;;) {
          const { done } = await reader.read();
          if (done) break;
        }
      } catch {}
    })();
  }

  // --- Tenon boot (async; createDaemon stays synchronous) ---
  {
    const hostApi: HostApi = {
      configPath,
      cachePath,
      peers: peers as unknown as Map<string, any>,
      peerAllows,
      acpAsk: (peer: any, prompt: string, o: any) => acpAsk(peer, prompt, o),
      httpPost: (url: string, body: any, signal?: AbortSignal, token?: string) => httpPost(url, body, signal, token),
      getWsClient: (peer: any) => getWsClient(peer as PeerState),
      getPeerClient: (peer: any) => getPeerClient(peer as PeerState),
      onPath,
      loadConfigFile: () => ({ peers: loadConfigFile(configPath).peers as any }),
      maybeExpose: (port: number, o?: { expose?: boolean; host?: string }) => maybeExpose(port, o),
      opts: { autoDiscover: opts.autoDiscover, hasOpencode: opts.hasOpencode, hasAgy: opts.hasAgy, hasFx: opts.hasFx, has: opts.has },
    };
    const app = buildAgentsApp(hostApi, { cwd: process.cwd() });
    const rt = new TenonRuntime(app);
    tenon = rt;
    tenonReady = (async () => {
      await rt.boot();
      for (const [id, e] of (rt as unknown as { parts: Map<string, { def: unknown }> }).parts) {
        stockPartDefs.set(id, e.def);
      }
      if (opts.extraParts?.length) {
        for (const part of opts.extraParts) {
          try {
            await rt.addPart(part);
          } catch (e) {
            rt.diagnostics.push({
              code: "E_LAYER",
              message: e instanceof Error ? e.message : String(e),
              partId: (part as any)?.id,
            });
          }
        }
      }
      if (opts.layers === true) {
        const cwd = process.cwd();
        try {
          await loadLayers(rt, APP_NAME, {
            cwd,
            userDir: userPartsDir(),
            repoDir: repoPartsDir(cwd),
            lockOpts: { lockPath: agentsLockFile() },
            isTrusted: (root: string) => isRepoTrusted(APP_NAME, root),
          });
        } catch (e) {
          rt.diagnostics.push({ code: "E_LAYER", message: e instanceof Error ? e.message : String(e) });
        }
      }
      // Live discovery through Tenon slots (idempotent with the sync adds above).
      if (auto) {
        try {
          const discs = rt.useAll<DiscoveryApi>("agents.discovery");
          const dctx = {
            autoDiscover: auto,
            has,
            loadConfigFile: () => ({ peers: loadConfigFile(configPath).peers as any }),
          };
          for (const d of discs) {
            try {
              const found = await d.discover(dctx as any);
              if (Array.isArray(found)) {
                for (const pd of found) {
                  try {
                    addPeer(pd as unknown as PeerDef);
                  } catch {}
                }
              }
            } catch {}
          }
        } catch {}
      }
      // Live-store read-through hydration (boot + post-swap share it).
      hydrateFromStore();
      tenonBooted = true;
    })();
    tenonReady.catch(() => {
      tenonBooted = true;
    });
  }

  return {
    peers,
    tasks,
    get tenon(): TenonRuntime {
      return tenon;
    },
    tenonReady,
    listAgents,
    ask,
    listTasks,
    getTask,
    cancelTask,
    waitTasks,
    respondTask,
    sessionAction,
    listEvents,
    onEvent,
    setPublicUrl,
    getPublicUrl,
    handleFetch,
    serve,
    upsertPeer,
    removePeer,
  };
}
