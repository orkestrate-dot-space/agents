// Stdio JSON-RPC 2.0 MCP server.
// Caller identity: initialize clientInfo.name (or --as <id>).
// Exposes 4 sharp tools: agents_list, agents_session, agents_send, agents_task.
// agents_send also checks interactive input ({status:'needs_input'}).
// notifications/cancelled aborts an in-flight sync agents_send.

import { daemonBase, ensureDaemon, loadOwnerToken } from "./daemon";

export const MCP_VERSION = "0.2.0";

export type DaemonTransport = (path: string, init?: RequestInit) => Promise<any>;

export interface McpHandlerOptions {
  daemonBaseUrl?: string;
  as?: string;
  transport?: DaemonTransport;
}

function mcpError(code: number, message: string, data?: unknown): any {
  return { code, message, ...(data !== undefined ? { data } : {}) };
}

function textBlock(text: string): any {
  return { type: "text", text };
}

function toContent(result: any): any[] {
  const content: any[] = [];
  if (Array.isArray(result?.images)) {
    for (const img of result.images) {
      if (img && typeof img.data === "string") {
        content.push({ type: "image", data: img.data, mimeType: img.mimeType ?? "image/png" });
      }
    }
  }
  content.push(textBlock(JSON.stringify(result)));
  return content;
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
  let progressToken: string | number | undefined;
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
      case "notifications/progress":
        // Forwarded progress from agents (no-op acknowledgement).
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
              description:
                "List agent peers (compact roster with description/capabilities). Drill in: {agent, sessions?, refresh?} for configOptions/authMethods/sessions.",
              annotations: { readOnlyHint: true },
              inputSchema: {
                type: "object",
                properties: {
                  agent: { type: "string" },
                  sessions: { type: "boolean" },
                  refresh: { type: "boolean" },
                },
                additionalProperties: false,
              },
            },
            {
              name: "agents_session",
              description:
                "Manage ACP sessions: {agent, action: new|list|load|resume|fork|close|delete|set_config_option, sessionId?, cwd?, tail?, key?, value?}.",
              inputSchema: {
                type: "object",
                properties: {
                  agent: { type: "string" },
                  action: { type: "string" },
                  sessionId: { type: "string" },
                  cwd: { type: "string" },
                  tail: { type: "number" },
                  key: { type: "string" },
                  value: {},
                },
                required: ["agent", "action"],
                additionalProperties: false,
              },
            },
            {
              name: "agents_send",
              description:
                "Start a turn: {to, prompt, sessionId?, wait?, cwd?, config?, blocks?}. Returns text + compact toolCalls; or {status:'needs_input', taskId, pendingInput}.",
              inputSchema: {
                type: "object",
                properties: {
                  to: { type: "string" },
                  prompt: { type: "string" },
                  sessionId: { type: "string" },
                  wait: { type: "boolean" },
                  cwd: { type: "string" },
                  config: { type: "object" },
                  blocks: { type: "array" },
                  taskId: { type: "string" },
                },
                required: [],
                additionalProperties: false,
              },
            },
            {
              name: "agents_task",
              description:
                "Inspect/wait/respond/cancel tasks: {taskId?, taskIds?, wait?: any|all, timeoutMs?, verbose?, respond?, cancel?}.",
              inputSchema: {
                type: "object",
                properties: {
                  taskId: { type: "string" },
                  taskIds: { type: "array" },
                  wait: { type: ["string", "boolean"] },
                  timeoutMs: { type: "number" },
                  verbose: { type: "boolean" },
                  respond: {},
                  cancel: { type: "boolean" },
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
          if (typeof args.agent === "string" && args.agent) {
            const r = await transport(`/agents/${encodeURIComponent(args.agent)}${args.refresh ? "?refresh=1" : ""}`);
            let sessions: any = undefined;
            if (args.sessions) {
              try {
                sessions = await transport("/sessions/list", {
                  method: "POST",
                  body: JSON.stringify({ to: args.agent }),
                });
              } catch {}
            }
            return { content: [textBlock(JSON.stringify({ ...(r as any)?.agent, ...(sessions ? { sessions } : {}) }))] };
          }
          const r = await transport(`/agents${args.refresh ? "?refresh=1" : ""}`);
          return { content: [textBlock(JSON.stringify(r))] };
        }
        if (name === "agents_session") {
          if (typeof args.agent !== "string" || typeof args.action !== "string") {
            throw mcpError(-32602, "agents_session needs {agent, action}");
          }
          const action = args.action;
          const map: Record<string, string> = {
            new: "new",
            list: "list",
            load: "load",
            resume: "resume",
            fork: "fork",
            close: "close",
            delete: "delete",
            set_config_option: "set_config_option",
          };
          if (!map[action]) throw mcpError(-32602, `unknown session action: ${action}`);
          const r = await transport(`/sessions/${map[action]}`, {
            method: "POST",
            body: JSON.stringify({
              to: args.agent,
              sessionId: args.sessionId,
              cwd: args.cwd,
              tail: args.tail ?? 20,
              key: args.key,
              value: args.value,
            }),
          });
          return { content: [textBlock(JSON.stringify(r))] };
        }
        if (name === "agents_send") {
          if (typeof args.taskId === "string" && args.taskId && !args.to) {
            const r = await transport(`/tasks/${encodeURIComponent(args.taskId)}${args.verbose ? "?verbose=1" : ""}`);
            return { content: toContent(r.task ?? r) };
          }
          if (typeof args.to !== "string" || typeof args.prompt !== "string") {
            throw mcpError(-32602, "agents_send needs {to, prompt} or {taskId}");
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
                cwd: args.cwd,
                config: args.config,
                blocks: args.blocks,
                ...(params?._meta?.progressToken !== undefined ? { _meta: { progressToken: params._meta.progressToken } } : {}),
              }),
              signal: ctl.signal,
            });
            progressToken = params?._meta?.progressToken;
            void progressToken;
            let hint = "";
            if ((r as any)?.status === "needs_input") {
              hint = `Respond with agents_task {"taskId": "${(r as any).taskId}", "respond": ...}.`;
            } else if ((args.wait ?? true) === false && typeof (r as any)?.taskId === "string") {
              hint = `Check it later with agents_task {"taskId": "${(r as any).taskId}"}.`;
            }
            const blocks = toContent(r);
            if (hint) blocks.push(textBlock(hint));
            return { content: blocks };
          } catch (e) {
            if (ctl.signal.aborted) throw mcpError(-32800, "request cancelled");
            throw mcpError(-32603, (e as Error).message);
          } finally {
            if (reqId !== undefined) inflight.delete(reqId);
          }
        }
        if (name === "agents_task") {
          const ids: string[] = Array.isArray(args.taskIds)
            ? args.taskIds.map((x: unknown) => String(x))
            : typeof args.taskId === "string"
              ? [args.taskId]
              : [];
          if (args.cancel) {
            if (!ids.length) throw mcpError(-32602, "agents_task cancel needs {taskId}");
            const r = await transport(`/tasks/${encodeURIComponent(ids[0])}/cancel`, { method: "POST", body: "{}" });
            return { content: [textBlock(JSON.stringify(r.task ?? r))] };
          }
          if (args.respond !== undefined) {
            if (!ids.length) throw mcpError(-32602, "agents_task respond needs {taskId}");
            const r = await transport(`/tasks/${encodeURIComponent(ids[0])}/respond`, {
              method: "POST",
              body: JSON.stringify({ response: args.respond, wait: args.wait !== false }),
            });
            return { content: [textBlock(JSON.stringify(r.task ?? r))] };
          }
          if (ids.length > 1 || args.wait === "any" || args.wait === "all") {
            const r = await transport("/tasks/wait", {
              method: "POST",
              body: JSON.stringify({ taskIds: ids, wait: args.wait ?? "any", timeoutMs: args.timeoutMs ?? 30_000 }),
            });
            return { content: [textBlock(JSON.stringify(r))] };
          }
          if (ids.length === 1) {
            const r = await transport(`/tasks/${encodeURIComponent(ids[0])}${args.verbose ? "?verbose=1" : ""}`);
            return { content: [textBlock(JSON.stringify(r.task ?? r))] };
          }
          throw mcpError(-32602, "agents_task needs {taskId} or {taskIds + wait}");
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
