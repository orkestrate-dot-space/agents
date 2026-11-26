// Local daemon: owns peer state, tasks, pairing, and the event log.
// Listens on 127.0.0.1:19888. Auto-started by the CLI / MCP server.
//
// Peers:
// - Local ACP binaries auto-discovered on PATH (opencode, agy, fx).
// - Custom/paired peers from ~/.config/orkestrate/agents.json:
//   stdio ACP ({acp:{command,args}}), ACP-over-WebSocket ({ws:{url,token}}),
//   or plain HTTP POST /ask ({http:{url,token}}).
// - Inbound ACP agents behind NAT: WebSocket GET /join (Bearer auth).
//   They send {"t":"hello","id":"...","name":"..."} then exchange raw
//   ACP JSON-RPC 2.0 frames. Status "online" while connected.
// - Outbound exposure of local ACP agents: WebSocket GET /acp?agent=<id>.

import { chmodSync, existsSync, mkdirSync, readFileSync, renameSync, unlinkSync, writeFileSync } from "node:fs";
import { timingSafeEqual } from "node:crypto";
import { dirname } from "node:path";
import { AcpClient, WsAcpTransport, getAcpClient } from "./acp";

export const DAEMON_HOST = "127.0.0.1";
export const DAEMON_PORT = Number(process.env.AGENTS_PORT ?? "19888");

export function defaultConfigPath(): string {
  return process.env.AGENTS_CONFIG ?? `${process.env.HOME ?? "/root"}/.config/orkestrate/agents.json`;
}

export const MAX_TRACE_HOPS = 3;

export type PeerKind = "acp" | "http" | "ws";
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
  inbound?: boolean;
}

export interface AgentInfo {
  id: string;
  kind: PeerKind;
  status: PeerStatus;
  detail?: string;
}

export type TaskStatus = "running" | "done" | "failed" | "cancelled";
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
}

export interface EventEntry {
  seq: number;
  ts: number;
  type: string;
  [k: string]: unknown;
}

export class DaemonError extends Error {
  status: number;
  constructor(status: number, message: string) {
    super(message);
    this.status = status;
  }
}

export type AcpAskFn = (
  peer: PeerDef,
  prompt: string,
  opts: { sessionId?: string; signal?: AbortSignal },
) => Promise<{ text: string; sessionId: string }>;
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
}

interface PeerState extends PeerDef {
  busy: number;
  lastFailure?: string;
  lastFailureAt?: number;
  /** Live ACP client for inbound (/join) peers. */
  client?: AcpClient;
  /** True while the inbound socket is open. */
  inboundOpen?: boolean;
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
    if (p.acp && typeof p.acp.command === "string") {
      out.push({ id: p.id, kind: "acp", acp: { command: p.acp.command, args: p.acp.args ?? [] } });
    } else if (p.ws && typeof p.ws.url === "string") {
      out.push({ id: p.id, kind: "ws", ws: { url: p.ws.url, token: p.ws.token } });
    } else if (p.http && typeof p.http.url === "string") {
      out.push({ id: p.id, kind: "http", httpUrl: p.http.url, httpToken: p.http.token });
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
 * Prefers AGENTS_TOKEN env (also honored by the daemon), else the persisted
 * `serverToken` in the config file. Returns "" when the config is missing
 * or corrupt (a corrupt config is never auto-minted/overwritten). */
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
  listAgents(): Promise<AgentInfo[]>;
  ask(
    to: string,
    prompt: string,
    opts?: { sessionId?: string; wait?: boolean; from?: string; trace?: string[]; signal?: AbortSignal; caller?: string },
  ): Promise<any>;
  listTasks(caller?: string): Task[];
  getTask(id: string, caller?: string): Task;
  cancelTask(id: string, caller?: string): Promise<Task>;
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

export function createDaemon(opts: DaemonOptions = {}): Daemon {
  const configPath = opts.configPath ?? defaultConfigPath();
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

  const acpAsk: AcpAskFn =
    opts.acpAsk ??
    (async (peer, prompt, o) => {
      if (!peer.acp) throw new Error(`no acp command for ${peer.id}`);
      const c = getAcpClient(peer.acp.command, peer.acp.args);
      return await c.ask(prompt, { sessionId: o.sessionId, signal: o.signal });
    });
  const httpPost: HttpPostFn = opts.httpPost ?? defaultHttpPost;

  const peers = new Map<string, PeerState>();
  const addPeer = (p: PeerDef) => {
    if (!peers.has(p.id)) peers.set(p.id, { ...p, busy: 0 });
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
  function authKind(req: Request): { kind: AuthKind; peerId?: string } {
    // Never fail open: a missing/invalid token is rejected even when no
    // paired peers exist (remote callers reach us via the tunnel).
    const t = bearerToken(req);
    if (!t) return { kind: null };
    if (serverToken && safeEqual(t, serverToken)) return { kind: "owner" };
    for (const [tok, id] of peerTokens) {
      if (safeEqual(tok, t)) return { kind: "peer", peerId: id };
    }
    return { kind: null };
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
    const c = new AcpClient(t);
    wsClients.set(p.id, c);
    return c;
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
    return e;
  }

  function upsertPeer(def: PeerDef): PeerDef {
    if (!PEER_ID_RE.test(def.id)) throw new DaemonError(400, `invalid peer id: ${def.id}`);
    persistConfigPeer(def, configPath);
    const prev = peers.get(def.id);
    peers.set(def.id, { ...def, busy: 0, inbound: false } as PeerState);
    // Preserve busy count if it was actively running? Spec says busy: 0.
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

  async function listAgents(): Promise<AgentInfo[]> {
    const out: AgentInfo[] = [];
    for (const p of peers.values()) {
      if (p.inbound) {
        const open = !!p.inboundOpen && !!p.client && !p.client.closed;
        out.push({
          id: p.id,
          kind: p.kind,
          status: open ? (p.busy > 0 ? "busy" : "online") : "offline",
          detail: open ? undefined : "disconnected",
        });
      } else if (p.kind === "acp") {
        if (p.lastFailureAt && Date.now() - p.lastFailureAt < 60_000) {
          out.push({ id: p.id, kind: p.kind, status: "offline", detail: p.lastFailure });
        } else {
          out.push({ id: p.id, kind: p.kind, status: p.busy > 0 ? "busy" : "ready" });
        }
      } else {
        if (p.lastFailureAt && Date.now() - p.lastFailureAt < 60_000) {
          out.push({ id: p.id, kind: p.kind, status: "offline", detail: p.lastFailure });
        } else {
          out.push({ id: p.id, kind: p.kind, status: p.busy > 0 ? "busy" : "online" });
        }
      }
    }
    return out;
  }

  async function runPeer(
    p: PeerState,
    prompt: string,
    o: { sessionId?: string; from?: string; trace: string[]; signal?: AbortSignal },
  ): Promise<{ text: string; sessionId?: string }> {
    p.busy += 1;
    try {
      if (p.inbound) {
        const c = p.client;
        if (!c || c.closed || !p.inboundOpen) {
          throw new DaemonError(503, `agent offline: ${p.id}`);
        }
        return await c.ask(prompt, { sessionId: o.sessionId, signal: o.signal });
      }
      if (p.kind === "acp") {
        if (!p.acp && !opts.acpAsk) throw new DaemonError(500, `no acp command for ${p.id}`);
        return await acpAsk(p, prompt, { sessionId: o.sessionId, signal: o.signal });
      }
      if (p.kind === "ws") {
        const c = await getWsClient(p);
        return await c.ask(prompt, { sessionId: o.sessionId, signal: o.signal });
      }
      // http
      if (!p.httpUrl) throw new DaemonError(500, `no http url for ${p.id}`);
      const res: any = await httpPost(
        p.httpUrl,
        { prompt, sessionId: o.sessionId, from: o.from, trace: o.trace },
        o.signal,
        p.httpToken,
      );
      const text = typeof res === "string" ? res : String(res?.text ?? res?.answer ?? JSON.stringify(res));
      return { text, sessionId: typeof res?.sessionId === "string" ? res.sessionId : o.sessionId };
    } catch (e) {
      if (!(e instanceof DaemonError)) {
        p.lastFailure = (e as Error).message;
        p.lastFailureAt = Date.now();
      }
      throw e;
    } finally {
      p.busy = Math.max(0, p.busy - 1);
    }
  }

  function toTaskRecord(t: Task): Task {
    return { ...t };
  }

  async function ask(
    to: string,
    prompt: string,
    o: { sessionId?: string; wait?: boolean; from?: string; trace?: string[]; signal?: AbortSignal; caller?: string } = {},
  ): Promise<any> {
    const caller = o.caller ?? "owner";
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
    if (o.sessionId && caller !== "owner") {
      const owner = sessionOwners.get(o.sessionId);
      if (owner && owner !== caller) {
        throw new DaemonError(403, `forbidden: session belongs to another caller`);
      }
    }
    const outgoing = [...trace, to];
    const wait = o.wait ?? true;

    const task: Task = {
      id: newTaskId(),
      to,
      prompt,
      sessionId: o.sessionId,
      status: "running",
      trace: outgoing,
      caller,
      createdAt: Date.now(),
      updatedAt: Date.now(),
    };
    tasks.set(task.id, task);
    evictTasks();
    if (o.sessionId && !sessionOwners.has(o.sessionId)) sessionOwners.set(o.sessionId, caller);
    const controller = new AbortController();
    taskControllers.set(task.id, controller);
    if (o.signal?.aborted) controller.abort();
    o.signal?.addEventListener("abort", () => controller.abort(), { once: true });
    pushEvent("task.created", { taskId: task.id, to, trace: outgoing, from: o.from ?? null });

    const execute = async (): Promise<{ text: string; sessionId?: string }> => {
      try {
        const r = await runPeer(p, prompt, {
          sessionId: o.sessionId,
          from: o.from,
          trace: outgoing,
          signal: controller.signal,
        });
        task.status = "done";
        task.text = r.text;
        if (r.sessionId) task.sessionId = r.sessionId;
        if (task.sessionId && !sessionOwners.has(task.sessionId)) {
          sessionOwners.set(task.sessionId, caller);
        }
        task.updatedAt = Date.now();
        pushEvent("task.completed", { taskId: task.id, to, sessionId: task.sessionId ?? null });
        return { text: r.text, sessionId: task.sessionId };
      } catch (e) {
        const aborted = controller.signal.aborted || (e as Error).message === "aborted";
        task.status = aborted ? "cancelled" : "failed";
        task.error = (e as Error).message;
        task.updatedAt = Date.now();
        pushEvent(aborted ? "task.cancelled" : "task.failed", {
          taskId: task.id,
          to,
          error: task.error,
        });
        throw e;
      } finally {
        taskControllers.delete(task.id);
        // The new task was running at insert time, so re-evict now that it
        // has a final status; keeps the finished cap exact.
        evictTasks();
      }
    };

    if (!wait) {
      // Async: run in background, return taskId immediately.
      void execute().catch(() => {});
      return { taskId: task.id, trace: outgoing };
    }
    const r = await execute();
    return { text: r.text, sessionId: r.sessionId, taskId: task.id, trace: outgoing };
  }

  function listTasks(caller = "owner"): Task[] {
    return [...tasks.values()]
      .filter((t) => caller === "owner" || t.caller === caller)
      .map(toTaskRecord);
  }

  function getTask(id: string, caller = "owner"): Task {
    const t = tasks.get(id);
    if (!t || (caller !== "owner" && t.caller !== caller)) throw new DaemonError(404, `unknown task: ${id}`);
    return toTaskRecord(t);
  }

  async function cancelTask(id: string, caller = "owner"): Promise<Task> {
    const t = tasks.get(id);
    if (!t || (caller !== "owner" && t.caller !== caller)) throw new DaemonError(404, `unknown task: ${id}`);
    if (t.status === "running") {
      taskControllers.get(id)?.abort();
      // Give the background run a tick to mark itself; then force-mark if needed.
      await new Promise((r) => setTimeout(r, 20));
      const cur = tasks.get(id)!;
      if (cur.status === "running") {
        cur.status = "cancelled";
        cur.error = "cancelled";
        cur.updatedAt = Date.now();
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

  async function handleFetch(req: Request): Promise<Response> {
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
      if (req.method === "GET" && (path === "/join" || path === "/acp")) {
        // Non-upgrade probe: still requires auth, like the WS upgrade itself.
        if (!authorized(req)) return json({ error: "unauthorized" }, 401);
        return json({ error: "websocket required: upgrade to WS" }, 426);
      }
      // Everything below (except the two public routes above) requires an
      // owner or paired-peer bearer token. Unknown paths 401 too when
      // unauthenticated so probes learn nothing.
      const auth = authKind(req);
      if (!auth.kind) return json({ error: "unauthorized" }, 401);
      const caller = auth.kind === "owner" ? "owner" : (auth.peerId as string);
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
        let def: PeerDef;
        if (hasAcp) {
          if (typeof body.acp.command !== "string" || !body.acp.command) {
            throw new DaemonError(400, "requires {id, acp: {command, args?}}");
          }
          const args = Array.isArray(body.acp.args) ? body.acp.args.map((x: unknown) => String(x)) : [];
          def = { id, kind: "acp", acp: { command: body.acp.command, args } };
        } else if (hasWs) {
          if (typeof body.ws.url !== "string" || !body.ws.url) {
            throw new DaemonError(400, "requires {id, ws: {url, token?}}");
          }
          def = {
            id,
            kind: "ws",
            ws: { url: body.ws.url, ...(body.ws.token ? { token: String(body.ws.token) } : {}) },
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
        const out: any = { agents: await listAgents() };
        // Owner-only: expose each paired peer's allow list (cheap roster).
        if (auth.kind === "owner") {
          out.paired = [...peerAllows.entries()].map(([id, set]) => ({ id, allow: [...set].sort() }));
        }
        return json(out);
      }
      if (req.method === "POST" && path === "/ask") {
        const body: any = await readJsonBody(req);
        if (typeof body.prompt !== "string" || !body.prompt) {
          throw new DaemonError(400, "prompt is required");
        }
        if (body.prompt.length > MAX_PROMPT_CHARS) {
          throw new DaemonError(400, `prompt too large: max ${MAX_PROMPT_CHARS} chars`);
        }
        const r = await ask(String(body.to ?? ""), body.prompt, {
          sessionId: typeof body.sessionId === "string" ? body.sessionId : undefined,
          wait: body.wait ?? true,
          from: body.from,
          trace: Array.isArray(body.trace)
            ? body.trace.slice(0, MAX_TRACE_HOPS).map((x: unknown) => String(x).slice(0, 64))
            : [],
          signal: req.signal,
          caller,
        });
        return json(r);
      }
      if (req.method === "GET" && path === "/tasks") {
        return json({ tasks: listTasks(caller) });
      }
      const taskMatch = path.match(/^\/tasks\/([^/]+)$/);
      if (req.method === "GET" && taskMatch) {
        return json({ task: getTask(decodeURIComponent(taskMatch[1]), caller) });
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
      return json({ error: (e as Error).message }, status);
    }
  }

  function peerTokensHasPeer(peerId: string): boolean {
    for (const id of peerTokens.values()) {
      if (id === peerId) return true;
    }
    return false;
  }

  function serve(port = DAEMON_PORT): any {
    const server = Bun.serve({
      hostname: DAEMON_HOST,
      port,
      fetch: (req: Request, srv: any) => {
        const u = new URL(req.url);
        if (u.pathname === "/join" || u.pathname === "/acp") {
          prunePairs();
          if (req.headers.get("upgrade")?.toLowerCase() !== "websocket") {
            if (!authorized(req)) return json({ error: "unauthorized" }, 401);
            return json({ error: "websocket required: upgrade to WS" }, 426);
          }
          const auth = authKind(req);
          if (!auth.kind) return json({ error: "unauthorized" }, 401);
          if (u.pathname === "/join") {
            const ok = srv.upgrade(req, {
              data: { route: "join", helloed: false, authPeerId: auth.kind === "peer" ? auth.peerId : undefined },
            });
            if (!ok) return json({ error: "websocket upgrade failed" }, 500);
            return undefined as any;
          }
          const agent = u.searchParams.get("agent") ?? "";
          const p = peers.get(agent);
          if (!p || !p.acp) return json({ error: `unknown agent: ${agent}` }, 404);
          if (auth.kind === "peer" && !peerAllows.get(auth.peerId as string)?.has(agent)) {
            return json({ error: `forbidden: ${auth.peerId} may not ask ${agent}` }, 403);
          }
          const ok = srv.upgrade(req, { data: { route: "acp", agent } });
          if (!ok) return json({ error: "websocket upgrade failed" }, 500);
          return undefined as any;
        }
        return handleFetch(req);
      },
      websocket: {
        open(ws: any) {
          const data = ws.data as any;
          if (data?.route === "acp") {
            void proxyLocalAcp(ws, String(data.agent ?? ""));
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
            data?.transport?.markClosed?.();
          } catch {}
          if (data?.route === "join" && data?.peerId) {
            const set = joinSockets.get(String(data.peerId));
            if (set) {
              set.delete(ws);
              if (set.size === 0) joinSockets.delete(String(data.peerId));
            }
            const p = peers.get(String(data.peerId));
            if (p && p.inbound) {
              p.inboundOpen = false;
              pushEvent("peer.offline", { peerId: p.id });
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
      // A paired peer always joins under the id it paired as; only the owner may pick one.
      const peerId =
        typeof data.authPeerId === "string" && data.authPeerId
          ? data.authPeerId
          : sanitizePeerId(hello.id, `peer_${genToken().slice(0, 6)}`);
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
      data.peerId = peerId;
      data.transport = transport;
      let set = joinSockets.get(peerId);
      if (!set) {
        set = new Set();
        joinSockets.set(peerId, set);
      }
      set.add(ws);
      let p = peers.get(peerId);
      if (!p) {
        p = { id: peerId, kind: "acp", inbound: true, busy: 0 };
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

  return {
    peers,
    tasks,
    listAgents,
    ask,
    listTasks,
    getTask,
    cancelTask,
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
