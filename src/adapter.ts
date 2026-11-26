// Zero-dependency ACP v1 JSON-RPC 2.0 server SDK.
// Pair with AcpClient + StdioAcpTransport in ./acp.ts for round-trips.

export interface AcpPromptContext {
  prompt: string;
  sessionId: string;
  cwd: string;
  signal: AbortSignal;
  emit: (text: string) => void;
}

export type AcpAskResult = string | void | AsyncIterable<string>;

export interface AcpAdapterOptions {
  name: string;
  version?: string;
  ask: (ctx: AcpPromptContext) => Promise<AcpAskResult> | AcpAskResult;
}

export function createAcpServer(
  opts: AcpAdapterOptions,
  send: (msg: unknown) => void,
): { handleMessage(msg: any): Promise<void>; abortAll(): void } {
  const sessions = new Map<string, { cwd: string }>();
  const active = new Map<string, AbortController>();

  function replyResult(id: unknown, result: unknown): void {
    send({ jsonrpc: "2.0", id, result });
  }

  function replyError(id: unknown, code: number, message: string): void {
    send({ jsonrpc: "2.0", id, error: { code, message } });
  }

  function abortAll(): void {
    for (const ctl of active.values()) {
      try {
        ctl.abort();
      } catch {}
    }
  }

  function extractPromptText(prompt: unknown): string {
    if (typeof prompt === "string") return prompt;
    if (Array.isArray(prompt)) {
      const parts: string[] = [];
      for (const b of prompt) {
        if (b && typeof (b as any).text === "string") parts.push((b as any).text);
      }
      return parts.join("\n");
    }
    return "";
  }

  async function handleMessage(msg: any): Promise<void> {
    if (!msg || typeof msg !== "object" || typeof msg.method !== "string") return;
    const method: string = msg.method;
    const id: unknown = (msg as any).id;
    const hasId = id !== undefined && id !== null;
    const params: any = (msg as any).params ?? {};

    if (method === "initialize") {
      if (!hasId) return;
      replyResult(id, {
        protocolVersion: 1,
        agentInfo: { name: opts.name, version: opts.version ?? "0.1.0" },
        agentCapabilities: {},
      });
      return;
    }

    if (method === "session/new") {
      if (!hasId) return;
      const sessionId = "s_" + crypto.randomUUID();
      const cwd =
        typeof params?.cwd === "string" && params.cwd ? params.cwd : process.cwd();
      sessions.set(sessionId, { cwd });
      replyResult(id, { sessionId });
      return;
    }

    if (method === "session/prompt") {
      if (!hasId) return;
      const sessionId = String(params?.sessionId ?? "");
      if (!sessionId) {
        replyError(id, -32602, "sessionId required");
        return;
      }
      if (!sessions.has(sessionId)) sessions.set(sessionId, { cwd: process.cwd() });
      const cwd = sessions.get(sessionId)!.cwd;
      const prompt = extractPromptText(params?.prompt);
      const ctl = new AbortController();
      active.set(sessionId, ctl);

      const emit = (text: string): void => {
        if (!text || ctl.signal.aborted) return;
        send({
          jsonrpc: "2.0",
          method: "session/update",
          params: {
            sessionId,
            update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } },
          },
        });
      };

      try {
        const res = await opts.ask({ prompt, sessionId, cwd, signal: ctl.signal, emit });
        if (typeof res === "string" && res) emit(res);
        else if (res && typeof (res as any)[Symbol.asyncIterator] === "function") {
          for await (const chunk of res as AsyncIterable<string>) {
            if (ctl.signal.aborted) break;
            emit(String(chunk));
          }
        }
        if (!hasId) return;
        // If the caller already went away, still answer; client ignores late replies.
        replyResult(id, { stopReason: ctl.signal.aborted ? "cancelled" : "end_turn" });
      } catch (e) {
        if (ctl.signal.aborted) {
          replyResult(id, { stopReason: "cancelled" });
        } else {
          replyError(id, -32603, (e as Error).message || String(e));
        }
      } finally {
        if (active.get(sessionId) === ctl) active.delete(sessionId);
      }
      return;
    }

    if (method === "session/cancel") {
      const sid = String(params?.sessionId ?? "");
      active.get(sid)?.abort();
      return;
    }

    if (hasId) {
      replyError(id, -32601, "method not found: " + method);
    }
  }

  return { handleMessage, abortAll };
}

/** Serve an ACP agent on stdio (NDJSON lines). Resolves on stdin EOF. */
export async function serveAcp(opts: AcpAdapterOptions): Promise<void> {
  const enc = new TextEncoder();
  const send = (msg: unknown): void => {
    try {
      (process.stdout as any).write(enc.encode(JSON.stringify(msg) + "\n"));
    } catch {}
  };
  const { handleMessage, abortAll } = createAcpServer(opts, send);

  await new Promise<void>((resolve) => {
    let buf = "";
    let done = false;
    const finish = (): void => {
      if (done) return;
      done = true;
      try {
        abortAll();
      } catch {}
      resolve();
    };
    const onLine = (line: string): void => {
      if (!line.trim()) return;
      let msg: any;
      try {
        msg = JSON.parse(line);
      } catch {
        return;
      }
      void handleMessage(msg).catch(() => {});
    };
    try {
      (process.stdin as any).setEncoding?.("utf8");
      (process.stdin as any).resume?.();
      (process.stdin as any).on("data", (chunk: string) => {
        buf += String(chunk);
        let i: number;
        while ((i = buf.indexOf("\n")) >= 0) {
          const line = buf.slice(0, i);
          buf = buf.slice(i + 1);
          onLine(line);
        }
      });
      (process.stdin as any).on("end", finish);
      (process.stdin as any).on("close", finish);
    } catch {
      finish();
    }
  });
}
