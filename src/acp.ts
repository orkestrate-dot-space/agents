// Transport-agnostic ACP v1 JSON-RPC 2.0 client.
// Transports: StdioAcpTransport (local ACP binaries over NDJSON stdio),
// WsAcpTransport (ACP JSON-RPC 2.0 frames over any WebSocket).
// AcpClient speaks: initialize, session/new, session/prompt (collecting
// session/update agent_message_chunk deltas), session/cancel on abort.

export interface AcpAskOpts {
  sessionId?: string;
  signal?: AbortSignal;
  cwd?: string;
}

export interface AcpAnswer {
  text: string;
  sessionId: string;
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

const IDLE_MS = 5 * 60 * 1000;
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

/** Close pooled clients idle for more than 5 minutes. Returns count closed. */
export async function reapIdleClients(now = Date.now()): Promise<number> {
  let n = 0;
  for (const [key, c] of pool) {
    if (c.closed) {
      pool.delete(key);
      continue;
    }
    if (now - c.lastUsed >= IDLE_MS) {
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

export class AcpClient {
  lastUsed = Date.now();
  closed = false;

  private nextId = 1;
  private pending = new Map<number, Pending>();
  private chunkHandlers = new Map<string, (text: string) => void>();
  private accText = new Map<string, string>();
  private initDone = false;
  private initPromise: Promise<void> | null = null;
  private detach: (() => void) | null = null;
  private protocolVersion = 1;

  constructor(private transport: AcpTransport) {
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
    void this.protocolVersion;
    this.initDone = true;
    this.touch();
  }

  private onMessage(msg: any): void {
    if (!msg || typeof msg !== "object") return;
    this.touch();
    if (msg.jsonrpc !== "2.0") return;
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
    // Notification: session/update with agent_message_chunk.
    if (msg.method === "session/update" && msg.params) {
      const sid = String(msg.params.sessionId ?? "");
      const upd = msg.params.update ?? {};
      const kind = upd.sessionUpdate ?? upd.kind ?? "";
      if (kind === "agent_message_chunk" && sid) {
        const content = upd.content;
        let text = "";
        if (typeof content === "string") text = content;
        else if (content && typeof content.text === "string") text = content.text;
        if (text) {
          this.accText.set(sid, (this.accText.get(sid) ?? "") + text);
          this.chunkHandlers.get(sid)?.(text);
        }
      } else if (typeof kind === "string" && kind.startsWith("tool_call") && sid) {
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
    // Incoming request from the agent (e.g. fs/read). Minimal client: decline.
    if (msg.id !== undefined && msg.id !== null && typeof msg.method === "string") {
      this.send({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: `method not found: ${msg.method}` } });
    }
  }

  private send(obj: unknown): void {
    if (this.closed) throw new Error("acp client closed");
    this.transport.send(obj);
    this.touch();
  }

  private request(method: string, params: unknown, signal?: AbortSignal): Promise<any> {
    const id = this.nextId++;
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

  private notify(method: string, params: unknown): void {
    try {
      this.send({ jsonrpc: "2.0", method, params });
    } catch {}
  }

  async ask(prompt: string, opts: AcpAskOpts = {}): Promise<AcpAnswer> {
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
        const res = await this.request(
          "session/new",
          { cwd: opts.cwd ?? process.cwd(), mcpServers: [] },
          opts.signal,
        );
        sessionId = String(res?.sessionId ?? res?.session_id ?? "");
        if (!sessionId) throw new Error("acp session/new returned no sessionId");
      }
      const sid = sessionId;

      let text = "";
      this.accText.set(sid, "");
      this.chunkHandlers.set(sid, (t) => {
        text += t;
      });
      try {
        await this.request(
          "session/prompt",
          { sessionId: sid, prompt: [{ type: "text", text: prompt }] },
          opts.signal,
        );
      } finally {
        this.chunkHandlers.delete(sid);
        this.accText.delete(sid);
        this.touch();
      }
      return { text, sessionId: sid };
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
