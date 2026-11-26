// Stdio JSON-RPC 2.0 MCP server.
// Caller identity: initialize clientInfo.name (or --as <id>).
// Exposes exactly 2 tools: agents_list, agents_ask.
// agents_ask also checks a running task: call it with {taskId}.
// notifications/cancelled aborts an in-flight sync agents_ask.

import { daemonBase, ensureDaemon, loadOwnerToken } from "./daemon";

export const MCP_VERSION = "0.1.0";

export type DaemonTransport = (path: string, init?: RequestInit) => Promise<any>;

export interface McpHandlerOptions {
  daemonBaseUrl?: string;
  as?: string;
  transport?: DaemonTransport;
}

function mcpError(code: number, message: string, data?: unknown): any {
  return { code, message, ...(data !== undefined ? { data } : {}) };
}

export function createMcpHandler(opts: McpHandlerOptions = {}) {
  const base = opts.daemonBaseUrl ?? daemonBase();
  const transport: DaemonTransport =
    opts.transport ??
    (async (path, init) => {
      // Read the owner token on each request so a token minted by the daemon
      // after this process started is picked up without a restart.
      const owner = loadOwnerToken();
      const res = await fetch(base + path, {
        ...init,
        headers: {
          "content-type": "application/json",
          ...(owner ? { authorization: `Bearer ${owner}` } : {}),
          ...((init?.headers as any) ?? {}),
        },
      });
      let body: any = null;
      try {
        body = await res.json();
      } catch {}
      if (!res.ok) throw new Error(body?.error ?? `daemon HTTP ${res.status}`);
      return body;
    });

  let callerId = opts.as ?? "unknown";
  const inflight = new Map<string | number, AbortController>();

  async function dispatch(method: string, params: any = {}, reqId?: string | number): Promise<any> {
    switch (method) {
      case "initialize": {
        const name = params?.clientInfo?.name;
        if (typeof name === "string" && name) callerId = name;
        return {
          protocolVersion: "2024-11-05",
          capabilities: { tools: {} },
          serverInfo: { name: "agents", version: MCP_VERSION },
        };
      }
      case "notifications/initialized":
        return null;
      case "notifications/cancelled": {
        const rid = params?.requestId ?? params?.requestid;
        if (rid !== undefined && inflight.has(rid)) {
          inflight.get(rid)!.abort();
          inflight.delete(rid);
        }
        return null;
      }
      case "tools/list":
        return {
          tools: [
            {
              name: "agents_list",
              description: "List agent peers with status.",
              inputSchema: { type: "object", properties: {}, additionalProperties: false },
            },
            {
              name: "agents_ask",
              description:
                "Ask an agent. Start: {to, prompt, sessionId?, wait?}. Check a task: {taskId}.",
              inputSchema: {
                type: "object",
                properties: {
                  to: { type: "string" },
                  prompt: { type: "string" },
                  sessionId: { type: "string" },
                  wait: { type: "boolean" },
                  taskId: { type: "string" },
                },
                required: [],
                additionalProperties: false,
              },
            },
          ],
        };
      case "tools/call": {
        const name = params?.name;
        const args = params?.arguments ?? {};
        if (name === "agents_list") {
          const r = await transport("/agents");
          return { content: [{ type: "text", text: JSON.stringify(r) }] };
        }
        if (name === "agents_ask") {
          if (typeof args.taskId === "string" && args.taskId) {
            const r = await transport(`/tasks/${encodeURIComponent(args.taskId)}`);
            return { content: [{ type: "text", text: JSON.stringify(r.task ?? r) }] };
          }
          if (typeof args.to !== "string" || typeof args.prompt !== "string") {
            throw mcpError(-32602, "agents_ask needs {taskId} or {to, prompt}");
          }
          const ctl = new AbortController();
          if (reqId !== undefined) inflight.set(reqId, ctl);
          try {
            const r = await transport("/ask", {
              method: "POST",
              body: JSON.stringify({
                to: args.to,
                prompt: args.prompt,
                sessionId: args.sessionId,
                wait: args.wait ?? true,
                from: callerId,
                trace: [callerId],
              }),
              signal: ctl.signal,
            });
            let text = JSON.stringify(r);
            if ((args.wait ?? true) === false && typeof (r as any)?.taskId === "string") {
              text += `\nCheck it later with agents_ask {"taskId": "${(r as any).taskId}"}.`;
            }
            return { content: [{ type: "text", text }] };
          } catch (e) {
            if (ctl.signal.aborted) throw mcpError(-32800, "request cancelled");
            throw mcpError(-32603, (e as Error).message);
          } finally {
            if (reqId !== undefined) inflight.delete(reqId);
          }
        }
        throw mcpError(-32601, `unknown tool: ${name}`);
      }
      default:
        throw mcpError(-32601, `method not found: ${method}`);
    }
  }

  return {
    dispatch,
    getCaller: () => callerId,
    setCaller: (id: string) => {
      callerId = id;
    },
    inflight,
  };
}

export type McpHandler = ReturnType<typeof createMcpHandler>;

/** Run the stdio MCP server. Ensures the daemon is listening first. */
export async function runMcpStdio(argv: string[] = []): Promise<void> {
  let as: string | undefined;
  const ai = argv.indexOf("--as");
  if (ai >= 0 && argv[ai + 1]) as = argv[ai + 1];

  try {
    await ensureDaemon();
  } catch (e) {
    console.error(`[agents mcp] warning: ${(e as Error).message}`);
  }
  const handler = createMcpHandler({ as });
  const enc = new TextEncoder();
  const write = (obj: unknown) => {
    (process.stdout as any).write(enc.encode(JSON.stringify(obj) + "\n"));
  };

  let buf = "";
  const onLine = async (line: string) => {
    if (!line.trim()) return;
    let msg: any;
    try {
      msg = JSON.parse(line);
    } catch {
      write({ jsonrpc: "2.0", id: null, error: mcpError(-32700, "parse error") });
      return;
    }
    if (msg.jsonrpc !== "2.0" || typeof msg.method !== "string") {
      if (msg.id !== undefined) write({ jsonrpc: "2.0", id: msg.id ?? null, error: mcpError(-32600, "invalid request") });
      return;
    }
    const isNotification = msg.id === undefined;
    try {
      const result = await handler.dispatch(msg.method, msg.params ?? {}, msg.id);
      if (!isNotification) write({ jsonrpc: "2.0", id: msg.id, result: result ?? {} });
    } catch (e: any) {
      if (!isNotification) {
        const err = e && typeof e.code === "number" ? e : mcpError(-32603, String(e?.message ?? e));
        write({ jsonrpc: "2.0", id: msg.id, error: err });
      }
    }
  };

  (process.stdin as any).setEncoding?.("utf8");
  (process.stdin as any).on("data", (chunk: string) => {
    buf += String(chunk);
    let i: number;
    while ((i = buf.indexOf("\n")) >= 0) {
      const line = buf.slice(0, i);
      buf = buf.slice(i + 1);
      void onLine(line);
    }
  });
  // Keep the process alive on stdio.
  await new Promise(() => {});
}
