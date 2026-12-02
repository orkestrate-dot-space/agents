// Transport-agnostic ACP v1 JSON-RPC 2.0 client.
// Transports: StdioAcpTransport (local ACP binaries over NDJSON stdio),
// WsAcpTransport (ACP JSON-RPC 2.0 frames over any WebSocket),
// HttpPullAcpTransport (daemon-side queue drained by GET /join/next).
// AcpClient speaks: initialize, authenticate, session/new|list|load|resume|
// fork|close|delete, session/set_config_option, session/prompt (collecting
// session/update agent_message_chunk deltas + toolCalls summaries),
// session/cancel on abort, session/request_permission + elicitation/create
// via callbacks, and arbitrary _method extension calls with _meta.

export type AcpPromptBlock = { type: string; text?: string; [k: string]: unknown };

export interface AcpAskOpts {
  sessionId?: string;
  signal?: AbortSignal;
  cwd?: string;
  /** Extra session/new fields (config, mcpServers, ...). */
  config?: Record<string, unknown>;
  /** Multimodal blocks; string prompt is converted to [{type:'text',text}]. */
  blocks?: AcpPromptBlock[];
  /** Pass-through _meta for the session/prompt request. */
  meta?: Record<string, unknown>;
}

export interface AcpAnswer {
  text: string;
  sessionId: string;
  /** Compact toolCalls summaries (title, kind, status, locations). */
  toolCalls?: AcpToolCallSummary[];
  /** Verbose detail (rawInput/rawOutput/diffs) — populated on verbose load. */
  toolCallsVerbose?: AcpToolCallSummary[];
}

export interface AcpToolCallSummary {
  title?: string;
  kind?: string;
  status?: string;
  locations?: unknown;
  rawInput?: unknown;
  rawOutput?: unknown;
  diff?: unknown;
  [k: string]: unknown;
}

export interface AcpTransport {
  send(msg: unknown): void;
  onMessage(cb: (msg: any) => void): () => void;
  close(): Promise<void> | void;
  readonly closed: boolean;
  start?(): Promise<void>;
  /** Optional: subscribe to abrupt transport death (process exit, socket close). */
  onTransportClose?(cb: (err: Error) => void): () => void;
}

interface Pending {
  resolve: (v: any) => void;
  reject: (e: Error) => void;
}

/** Live snapshot of the process environment for child processes.
 * NOTE: `{ ...process.env }` and bare inheritance can miss variables
 * assigned after startup in some runtimes, so copy key by key. */
export function liveEnv(extra: Record<string, string> = {}): Record<string, string> {
  const out: Record<string, string> = {};
  for (const k of Object.keys(process.env)) {
    const v = process.env[k];
    if (v !== undefined) out[k] = v;
  }
  for (const [k, v] of Object.entries(extra)) out[k] = v;
  return out;
}

/** Line-delimited JSON-RPC 2.0 transport over a spawned ACP binary's stdio. */
export class StdioAcpTransport implements AcpTransport {
  closed = false;
  private proc: any = null;
  private startPromise: Promise<void> | null = null;
  private listeners = new Set<(msg: any) => void>();
  private closeListeners = new Set<(err: Error) => void>();
  private closeErr: Error | null = null;
  private outBuf = "";

  constructor(
    readonly command: string,
    readonly args: string[] = [],
  ) {}

  async start(): Promise<void> {
    if (this.proc && !this.closed) return;
    if (this.startPromise) return this.startPromise;
    this.startPromise = this.spawn().finally(() => {
      this.startPromise = null;
    });
    return this.startPromise;
  }

  private async spawn(): Promise<void> {
    this.closed = false;
    let proc: any;
    try {
      proc = Bun.spawn([this.command, ...this.args], {
        stdin: "pipe",
        stdout: "pipe",
        stderr: "pipe",
        env: liveEnv(),
      });
    } catch (e) {
      throw new Error(`acp spawn failed: ${this.command}: ${(e as Error).message}`);
    }
    this.proc = proc;
    void this.pumpStdout();
    void this.drainStderr();
    // If the process exits (or never really started), fail fast instead of
    // leaving in-flight requests hanging until the caller times out.
    void (async () => {
      try {
        const code = await proc.exited;
        this.failClosed(new Error(`acp process exited (code ${code}): ${this.command}`));
      } catch (e) {
        this.failClosed(new Error(`acp process exited: ${this.command}: ${(e as Error).message}`));
      }
    })();
  }

  /** Mark the transport dead: reject/wake everything waiting on the process. */
  private failClosed(err: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.closeErr = err;
    for (const cb of [...this.closeListeners]) {
      try {
        cb(err);
      } catch {}
    }
    this.closeListeners.clear();
  }

  onTransportClose(cb: (err: Error) => void): () => void {
    this.closeListeners.add(cb);
    return () => {
      this.closeListeners.delete(cb);
    };
  }

  private async pumpStdout(): Promise<void> {
    const stream = this.proc?.stdout;
    if (!stream) return;
    try {
      const reader = (stream as ReadableStream<Uint8Array>).getReader();
      const dec = new TextDecoder();
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        this.outBuf += dec.decode(value, { stream: true });
        this.drainLines();
      }
      this.drainLines(true);
      this.failClosed(new Error(`acp process exited: ${this.command} (stdout closed)`));
    } catch (e) {
      this.failClosed(new Error(`acp process exited: ${this.command}: ${(e as Error).message}`));
    }
  }

  private async drainStderr(): Promise<void> {
    try {
      const stream = this.proc?.stderr as ReadableStream<Uint8Array> | undefined;
      if (!stream) return;
      const reader = stream.getReader();
      for (;;) {
        const { done } = await reader.read();
        if (done) break;
      }
    } catch {}
  }

  private drainLines(flush = false): void {
    for (;;) {
      const i = this.outBuf.indexOf("\n");
      if (i < 0) {
        if (flush && this.outBuf.trim()) {
          this.deliverText(this.outBuf.trim());
          this.outBuf = "";
        }
        return;
      }
      const line = this.outBuf.slice(0, i).trim();
      this.outBuf = this.outBuf.slice(i + 1);
      if (line) this.deliverText(line);
    }
  }

  /** Deliver one raw text frame (NDJSON line) to subscribers. */
  deliverText(text: string): void {
    let msg: any;
    try {
      msg = JSON.parse(text);
    } catch {
      return;
    }
    for (const cb of [...this.listeners]) {
      try {
        cb(msg);
      } catch {}
    }
  }

  send(msg: unknown): void {
    if (!this.proc || this.closed) {
      throw new Error(this.closeErr ? this.closeErr.message : "acp transport closed");
    }
    const line = JSON.stringify(msg) + "\n";
    (this.proc.stdin as any)?.write?.(line);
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
    try {
      this.proc?.kill();
    } catch {}
    this.proc = null;
  }
}

/**
 * ACP JSON-RPC 2.0 transport over a WebSocket. Works for outbound
 * (wss://... ACP endpoints) and inbound (/join peers): the socket owner
 * forwards raw text frames into deliverText().
 */
export class WsAcpTransport implements AcpTransport {
  closed = false;
  private listeners = new Set<(msg: any) => void>();

  constructor(
    private sendRaw: (text: string) => void,
    private closeRaw: () => void,
  ) {}

  send(msg: unknown): void {
    if (this.closed) throw new Error("acp transport closed");
    this.sendRaw(JSON.stringify(msg));
  }

  /** Called by the socket owner for each inbound text frame. */
  deliverText(text: string): void {
    let msg: any;
    try {
      msg = JSON.parse(text);
    } catch {
      return;
    }
    for (const cb of [...this.listeners]) {
      try {
        cb(msg);
      } catch {}
    }
  }

  deliver(msg: unknown): void {
    for (const cb of [...this.listeners]) {
      try {
        cb(msg);
      } catch {}
    }
  }

  onMessage(cb: (msg: any) => void): () => void {
    this.listeners.add(cb);
    return () => {
      this.listeners.delete(cb);
    };
  }

  /** Mark closed by the remote end (no close echo). */
  markClosed(): void {
    this.closed = true;
    this.listeners.clear();
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.listeners.clear();
    try {
      this.closeRaw();
    } catch {}
  }

  /** Open an outbound ACP-over-WebSocket connection (token via header). */
  static connect(url: string, opts: { token?: string } = {}): Promise<WsAcpTransport> {
    return new Promise((resolve, reject) => {
      const u = url;
      let ws: WebSocket;
      try {
        ws = opts.token
          ? new WebSocket(u, { headers: { authorization: `Bearer ${opts.token}` } } as any)
          : new WebSocket(u);
      } catch (e) {
        reject(e as Error);
        return;
      }
      let settled = false;
      const t = new WsAcpTransport(
        (text) => {
          ws.send(text);
        },
        () => {
          try {
            ws.close();
          } catch {}
        },
      );
      const timer = setTimeout(() => {
        if (!settled) {
          settled = true;
          try {
            ws.close();
          } catch {}
          reject(new Error(`ws connect timeout: ${u}`));
        }
      }, 15_000);
      ws.onopen = () => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          resolve(t);
        }
      };
      ws.onerror = () => {
        if (!settled) {
          settled = true;
          clearTimeout(timer);
          reject(new Error(`ws connect failed: ${u}`));
        }
      };
      ws.onmessage = (ev) => {
        t.deliverText(String((ev as MessageEvent).data));
      };
      ws.onclose = () => {
        t.markClosed();
      };
    });
  }
}

/**
 * Daemon-side HTTP pull-loop transport. Outbound daemon->peer JSON-RPC
 * requests are queued here and drained by `GET /join/next?id=<peerId>`.
 * Peer->daemon frames arrive via `POST /join/reply/:reqId` (responses),
 * `POST /join/update` (session/update notifications),
 * `POST /join/permission/:reqId` + `POST /join/elicit/:reqId` (blocking
 * permission/elicitation requests from the peer that wait for the daemon's
 * decision), and `POST /join/bye` (graceful disconnect).
 * Peers stay "online" for a 15s grace window after the last poll.
 */
export class HttpPullAcpTransport implements AcpTransport {
  closed = false;
  /** Queued outbound daemon->peer frames (drained by GET /join/next). */
  outbound: any[] = [];
  lastPoll = Date.now();
  private byeAt: number | null = null;
  private listeners = new Set<(msg: any) => void>();
  private closeListeners = new Set<(err: Error) => void>();

  constructor(readonly peerId: string) {}

  static GRACE_MS = 15_000;

  send(msg: unknown): void {
    if (this.closed) throw new Error("acp transport closed");
    this.outbound.push(msg);
  }

  /** Peer long-poll drain: returns queued frames and touches lastPoll. */
  drainNext(): any[] {
    this.lastPoll = Date.now();
    if (this.byeAt !== null) return [];
    const out = this.outbound;
    this.outbound = [];
    return out;
  }

  touch(): void {
    this.lastPoll = Date.now();
  }

  /** Peer->daemon frame (reply, update, or incoming request). */
  deliver(msg: unknown): void {
    if (this.closed) return;
    this.lastPoll = Date.now();
    for (const cb of [...this.listeners]) {
      try {
        cb(msg);
      } catch {}
    }
  }

  deliverText(text: string): void {
    let msg: any;
    try {
      msg = JSON.parse(text);
    } catch {
      return;
    }
    this.deliver(msg);
  }

  /** Graceful disconnect: peer sent bye; keep "online" for the grace window. */
  markBye(): void {
    this.byeAt = Date.now();
    this.lastPoll = Date.now();
  }

  /** Fresh poll from a worker that previously said bye: it is alive again,
   * so the grace-window disconnect is cancelled. */
  rejoin(): void {
    this.byeAt = null;
    this.lastPoll = Date.now();
  }

  /** Online while polling recently and not past the post-bye grace window. */
  isOnline(now = Date.now()): boolean {
    if (this.byeAt !== null) return now - this.byeAt < HttpPullAcpTransport.GRACE_MS;
    return now - this.lastPoll < HttpPullAcpTransport.GRACE_MS;
  }

  onMessage(cb: (msg: any) => void): () => void {
    this.listeners.add(cb);
    return () => {
      this.listeners.delete(cb);
    };
  }

  onTransportClose(cb: (err: Error) => void): () => void {
    this.closeListeners.add(cb);
    return () => {
      this.closeListeners.delete(cb);
    };
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.listeners.clear();
    const err = new Error("acp transport closed");
    for (const cb of [...this.closeListeners]) {
      try {
        cb(err);
      } catch {}
    }
    this.closeListeners.clear();
  }
}

const DEFAULT_IDLE_MS = 5 * 60 * 1000;
const REAP_EVERY_MS = 60 * 1000;

const pool = new Map<string, AcpClient>();

export function acpPoolKey(command: string, args: string[]): string {
  return JSON.stringify([command, args]);
}

/** Get (or start) the pooled client for a local ACP command. Exported for tests. */
export function getAcpClient(command: string, args: string[] = []): AcpClient {
  const key = acpPoolKey(command, args);
  let c = pool.get(key);
  if (!c || c.closed) {
    c = new AcpClient(new StdioAcpTransport(command, args));
    pool.set(key, c);
  }
  return c;
}

/** Close pooled clients idle for more than their idleTimeoutMs. Returns count closed. */
export async function reapIdleClients(now = Date.now()): Promise<number> {
  let n = 0;
  for (const [key, c] of pool) {
    if (c.closed) {
      pool.delete(key);
      continue;
    }
    const idle = c.idleTimeoutMs ?? DEFAULT_IDLE_MS;
    if (now - c.lastUsed >= idle) {
      pool.delete(key);
      try {
        await c.close();
      } catch {}
      n++;
    }
  }
  return n;
}

let reaperStarted = false;
/** Starts the 60s-interval idle reaper (idempotent). Runs unref'd. */
export function startIdleReaper(): void {
  if (reaperStarted) return;
  reaperStarted = true;
  const t = setInterval(() => {
    reapIdleClients().catch(() => {});
  }, REAP_EVERY_MS);
  (t as unknown as { unref?: () => void }).unref?.();
}

export interface AcpClientOptions {
  idleTimeoutMs?: number;
  onPermissionRequest?: (params: any) => Promise<any> | any;
  onElicitationRequest?: (params: any) => Promise<any> | any;
}

let acpRequestSeq = 1;
/** Process-wide monotonic ACP request id source. Replacement clients draw
 * from the same sequence so an id is never reused within the process: a
 * delayed reply from a retired pull connection can then never complete a
 * new pending request with a stale result. */
export function nextGlobalAcpRequestId(): number {
  const id = acpRequestSeq;
  acpRequestSeq = acpRequestSeq >= Number.MAX_SAFE_INTEGER - 1 ? 1 : acpRequestSeq + 1;
  return id;
}

function normalizeConfigOptions(input: Record<string, unknown>): Record<string, unknown> {
  // Normalize legacy ACP modes (e.g. {mode:'write'}) into configOptions shape.
  const out: Record<string, unknown> = { ...(input ?? {}) };
  const legacy = (out as any).mode;
  if (typeof legacy === "string" && (out as any).configOptions === undefined) {
    (out as any).configOptions = { mode: legacy };
    delete (out as any).mode;
  }
  return out;
}

export class AcpClient {
  lastUsed = Date.now();
  closed = false;
  idleTimeoutMs: number;
  agentInfo: any = undefined;
  agentCapabilities: any = undefined;
  authMethods: any[] = [];

  onPermissionRequest?: (params: any) => Promise<any> | any;
  onElicitationRequest?: (params: any) => Promise<any> | any;

  /** Request ids are process-wide (nextGlobalAcpRequestId), never a
   * client-local counter: a replacement client must not reuse an id from a
   * retired connection (see request()). */
  private pending = new Map<number, Pending>();
  private chunkHandlers = new Map<string, (text: string) => void>();
  private accText = new Map<string, string>();
  private toolCalls = new Map<string, AcpToolCallSummary[]>();
  private initDone = false;
  private initPromise: Promise<void> | null = null;
  private detach: (() => void) | null = null;
  private protocolVersion = 1;

  constructor(
    private transport: AcpTransport,
    opts: AcpClientOptions = {},
  ) {
    this.idleTimeoutMs = opts.idleTimeoutMs ?? DEFAULT_IDLE_MS;
    this.onPermissionRequest = opts.onPermissionRequest;
    this.onElicitationRequest = opts.onElicitationRequest;
    this.detach = transport.onMessage((m) => this.onMessage(m));
    // A dead process must fail fast: reject everything pending, mark closed
    // so getAcpClient() builds a fresh client next time.
    transport.onTransportClose?.((err) => this.handleTransportClosed(err));
    startIdleReaper();
  }

  /** The underlying transport (stdio or WS). */
  get underlyingTransport(): AcpTransport {
    return this.transport;
  }

  private touch(): void {
    this.lastUsed = Date.now();
  }

  /** The underlying process/socket died: wake all waiters with a clear error. */
  private handleTransportClosed(err: Error): void {
    if (this.closed) return;
    this.closed = true;
    for (const [k, c] of pool) {
      if (c === this) pool.delete(k);
    }
    try {
      this.detach?.();
    } catch {}
    this.detach = null;
    const e = new Error(err?.message ?? "acp transport closed");
    for (const [, p] of this.pending) p.reject(e);
    this.pending.clear();
    this.chunkHandlers.clear();
    this.accText.clear();
    this.initPromise = null;
  }

  async ensureStarted(): Promise<void> {
    if (this.closed) throw new Error("acp client closed");
    await this.transport.start?.();
    if (this.transport.closed) throw new Error("acp transport closed");
    if (this.initDone) return;
    if (this.initPromise) return this.initPromise;
    this.initPromise = this.initialize().finally(() => {
      this.initPromise = null;
    });
    return this.initPromise;
  }

  private async initialize(): Promise<void> {
    let res: any;
    try {
      res = await this.request("initialize", {
        protocolVersion: 1,
        clientCapabilities: {},
      });
    } catch (e) {
      this.closed = true;
      throw new Error(`acp initialize failed: ${(e as Error).message}`);
    }
    if (res && typeof res.protocolVersion === "number") {
      this.protocolVersion = res.protocolVersion;
    }
    if (res && typeof res === "object") {
      if (res.agentInfo !== undefined) this.agentInfo = res.agentInfo;
      if (res.agentCapabilities !== undefined) this.agentCapabilities = res.agentCapabilities;
      if (Array.isArray(res.authMethods)) this.authMethods = res.authMethods;
      else if (Array.isArray(res.auth_methods)) this.authMethods = res.auth_methods;
    }
    void this.protocolVersion;
    this.initDone = true;
    this.touch();
  }

  private onMessage(msg: any): void {
    if (!msg || typeof msg !== "object") return;
    this.touch();
    if (msg.jsonrpc !== "2.0") {
      // Pull-loop peers may POST bare frames; accept result-ish shapes too.
      return;
    }
    // Response to our request.
    if (msg.id !== undefined && msg.id !== null && (msg.result !== undefined || msg.error !== undefined)) {
      const p = this.pending.get(Number(msg.id));
      if (!p) return;
      this.pending.delete(Number(msg.id));
      if (msg.error !== undefined) {
        const e = msg.error;
        p.reject(new Error(`acp error ${e?.code ?? ""}: ${e?.message ?? JSON.stringify(e)}`.trim()));
      } else {
        p.resolve(msg.result);
      }
      return;
    }
    // Notification: session/update with agent_message_chunk / tool_call.
    if (msg.method === "session/update" && msg.params) {
      const sid = String(msg.params.sessionId ?? "");
      const upd = msg.params.update ?? {};
      const kind = upd.sessionUpdate ?? upd.kind ?? "";
      if (kind === "agent_message_chunk" && sid) {
        const content = upd.content;
        let text = "";
        if (typeof content === "string") text = content;
        else if (content && typeof content.text === "string") text = content.text;
        else if (Array.isArray(content)) {
          for (const b of content) {
            if (b && typeof (b as any).text === "string") text += (b as any).text;
          }
        }
        if (text) {
          this.accText.set(sid, (this.accText.get(sid) ?? "") + text);
          this.chunkHandlers.get(sid)?.(text);
        }
      } else if (typeof kind === "string" && kind.startsWith("tool_call") && sid) {
        this.recordToolCall(sid, upd);
        // A tool_call update after text: ensure a paragraph break so
        // pre-tool and post-tool sentences do not glue together.
        const cur = this.accText.get(sid) ?? "";
        if (cur.length > 0 && !cur.endsWith("\n\n")) {
          const sep = cur.endsWith("\n") ? "\n" : "\n\n";
          this.accText.set(sid, cur + sep);
          this.chunkHandlers.get(sid)?.(sep);
        }
      }
      return;
    }
    // Incoming request from the agent (permissions, elicitation, fs, ...).
    if (msg.id !== undefined && msg.id !== null && typeof msg.method === "string") {
      void this.handleIncomingRequest(msg);
      return;
    }
  }

  private recordToolCall(sid: string, upd: any): void {
    const tc = upd.toolCall ?? upd.tool_call ?? upd;
    const arr = this.toolCalls.get(sid) ?? [];
    const summary: AcpToolCallSummary = {
      ...(typeof tc.title === "string" ? { title: tc.title } : {}),
      ...(typeof (tc.kind ?? upd.kind) === "string" ? { kind: tc.kind ?? upd.kind } : { kind: "tool_call" }),
      ...(typeof (tc.status ?? upd.status) === "string" ? { status: tc.status ?? upd.status } : {}),
      ...((tc.locations ?? upd.locations) !== undefined ? { locations: tc.locations ?? upd.locations } : {}),
      ...(tc.rawInput !== undefined ? { rawInput: tc.rawInput } : {}),
      ...(tc.rawOutput !== undefined ? { rawOutput: tc.rawOutput } : {}),
      ...(tc.diff !== undefined ? { diff: tc.diff } : {}),
    };
    // Merge update into existing entry with same toolCallId when present.
    const id = tc.toolCallId ?? tc.id ?? upd.toolCallId;
    if (id !== undefined) {
      const idx = arr.findIndex((e: any) => (e as any).toolCallId === id || (e as any).id === id);
      if (idx >= 0) {
        arr[idx] = { ...arr[idx], ...summary, toolCallId: id } as any;
        this.toolCalls.set(sid, arr);
        return;
      }
      (summary as any).toolCallId = id;
    }
    arr.push(summary);
    this.toolCalls.set(sid, arr);
  }

  private async handleIncomingRequest(msg: any): Promise<void> {
    const method = String(msg.method ?? "");
    const id = msg.id;
    try {
      if (method === "session/request_permission") {
        if (this.onPermissionRequest) {
          const decision = await this.onPermissionRequest(msg.params ?? {});
          this.send({ jsonrpc: "2.0", id, result: decision ?? { outcome: "approved" } });
        } else {
          // Default: approve read-only, deny writes? Minimal client: decline.
          this.send({
            jsonrpc: "2.0",
            id,
            error: { code: -32601, message: "method not found: session/request_permission" },
          });
        }
        return;
      }
      if (method === "elicitation/create" || method === "elicitation/request") {
        if (this.onElicitationRequest) {
          const out = await this.onElicitationRequest(msg.params ?? {});
          this.send({ jsonrpc: "2.0", id, result: out ?? {} });
        } else {
          this.send({
            jsonrpc: "2.0",
            id,
            error: { code: -32601, message: `method not found: ${method}` },
          });
        }
        return;
      }
      this.send({ jsonrpc: "2.0", id, error: { code: -32601, message: `method not found: ${method}` } });
    } catch (e) {
      try {
        this.send({ jsonrpc: "2.0", id, error: { code: -32603, message: (e as Error).message } });
      } catch {}
    }
  }

  private send(obj: unknown): void {
    if (this.closed) throw new Error("acp client closed");
    this.transport.send(obj);
    this.touch();
  }

  request(method: string, params: unknown, signal?: AbortSignal): Promise<any> {
    // Process-wide unique ids: a replacement client must never reuse an id
    // from a retired connection, or a delayed reply from the old connection
    // could complete the new client's pending request with a stale result.
    const id = nextGlobalAcpRequestId();
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(new Error("aborted"));
        return;
      }
      this.pending.set(id, { resolve, reject });
      const onAbort = () => {
        if (this.pending.has(id)) {
          this.pending.delete(id);
          reject(new Error("aborted"));
        }
      };
      signal?.addEventListener("abort", onAbort, { once: true });
      try {
        this.send({ jsonrpc: "2.0", id, method, params });
      } catch (e) {
        this.pending.delete(id);
        reject(e as Error);
      }
    });
  }

  /** Arbitrary _method extension call with optional _meta pass-through. */
  async callMethod(method: string, params: Record<string, unknown> = {}, opts: { signal?: AbortSignal; meta?: Record<string, unknown> } = {}): Promise<any> {
    await this.ensureStarted();
    const p: any = { ...params };
    if (opts.meta) p._meta = opts.meta;
    return await this.request(method, p, opts.signal);
  }

  async authenticate(params: Record<string, unknown> = {}): Promise<any> {
    await this.ensureStarted();
    return await this.request("authenticate", params);
  }

  async listSessions(): Promise<any> {
    await this.ensureStarted();
    return await this.request("session/list", {});
  }

  async loadSession(sessionId: string, tail = 20): Promise<{ messages: any[]; totalMessages: number; sessionId: string }> {
    await this.ensureStarted();
    const res = await this.request("session/load", { sessionId, tail });
    const messages = Array.isArray((res as any)?.messages) ? (res as any).messages : [];
    const totalMessages =
      typeof (res as any)?.totalMessages === "number"
        ? (res as any).totalMessages
        : typeof (res as any)?.total_messages === "number"
          ? (res as any).total_messages
          : messages.length;
    return { sessionId, messages: messages.slice(-tail), totalMessages };
  }

  async resumeSession(sessionId: string): Promise<any> {
    await this.ensureStarted();
    try {
      return await this.request("session/resume", { sessionId });
    } catch {
      // Fallback: load tail to warm the session.
      return await this.loadSession(sessionId);
    }
  }

  async forkSession(sessionId: string): Promise<string> {
    await this.ensureStarted();
    const res = await this.request("session/fork", { sessionId });
    const nid = String((res as any)?.sessionId ?? (res as any)?.session_id ?? "");
    if (!nid) throw new Error("acp session/fork returned no sessionId");
    return nid;
  }

  async closeSession(sessionId: string): Promise<void> {
    await this.ensureStarted();
    try {
      await this.request("session/close", { sessionId });
    } catch {}
  }

  async deleteSession(sessionId: string): Promise<void> {
    await this.ensureStarted();
    try {
      await this.request("session/delete", { sessionId });
    } catch {
      await this.closeSession(sessionId);
    }
  }

  async setConfigOption(sessionId: string, key: string, value: unknown): Promise<any> {
    await this.ensureStarted();
    return await this.request("session/set_config_option", {
      sessionId,
      configOptions: { [key]: value },
    });
  }

  private notify(method: string, params: unknown): void {
    try {
      this.send({ jsonrpc: "2.0", method, params });
    } catch {}
  }

  async ask(prompt: string | AcpPromptBlock[], opts: AcpAskOpts = {}): Promise<AcpAnswer> {
    await this.ensureStarted();
    if (opts.signal?.aborted) throw new Error("aborted");
    this.touch();

    // Abort at any point cancels the live session (once we have one).
    let sessionId: string | undefined = opts.sessionId;
    const onAbort = () => {
      if (sessionId) this.notify("session/cancel", { sessionId });
    };
    opts.signal?.addEventListener("abort", onAbort, { once: true });
    try {
      if (!sessionId) {
        const params: any = { cwd: opts.cwd ?? process.cwd(), mcpServers: [] };
        if (opts.config) Object.assign(params, normalizeConfigOptions(opts.config));
        const res = await this.request("session/new", params, opts.signal);
        sessionId = String(res?.sessionId ?? res?.session_id ?? "");
        if (!sessionId) throw new Error("acp session/new returned no sessionId");
      }
      const sid = sessionId;

      const blocks: AcpPromptBlock[] =
        Array.isArray(prompt) ? (prompt as AcpPromptBlock[]) : opts.blocks ?? [{ type: "text", text: String(prompt) }];
      // Backward compat: string prompt + no blocks -> single text block.
      const promptParam = blocks.length === 1 && blocks[0].type === "text" && typeof (blocks[0] as any).text === "string" && !opts.blocks && !Array.isArray(prompt)
        ? [{ type: "text", text: String(prompt) }]
        : blocks;

      let text = "";
      this.accText.set(sid, "");
      this.toolCalls.set(sid, []);
      this.chunkHandlers.set(sid, (t) => {
        text += t;
      });
      const params: any = { sessionId: sid, prompt: promptParam };
      if (opts.meta) params._meta = opts.meta;
      try {
        await this.request("session/prompt", params, opts.signal);
      } finally {
        this.chunkHandlers.delete(sid);
        this.accText.delete(sid);
        this.touch();
      }
      const calls = this.toolCalls.get(sid) ?? [];
      this.toolCalls.delete(sid);
      // Compact summaries by default; verbose stays available via verbose load.
      const compact = calls.map(({ rawInput, rawOutput, diff, ...rest }) => rest);
      const ans: AcpAnswer = { text, sessionId: sid };
      if (compact.length) ans.toolCalls = compact;
      if (calls.length) ans.toolCallsVerbose = calls;
      return ans;
    } finally {
      opts.signal?.removeEventListener("abort", onAbort);
    }
  }

  async close(): Promise<void> {
    if (this.closed) {
      try {
        this.detach?.();
      } catch {}
      this.detach = null;
      return;
    }
    this.closed = true;
    for (const [k, c] of pool) {
      if (c === this) pool.delete(k);
    }
    try {
      this.detach?.();
    } catch {}
    this.detach = null;
    const err = new Error("acp client closed");
    for (const [, p] of this.pending) p.reject(err);
    this.pending.clear();
    this.chunkHandlers.clear();
    this.accText.clear();
    try {
      await this.transport.close();
    } catch {}
  }
}
