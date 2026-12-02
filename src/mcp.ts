// Stdio JSON-RPC 2.0 MCP server.
// Caller identity: initialize clientInfo.name (or --as <id>).
// Exposes 4 sharp tools: agents_list, agents_session, agents_send, agents_task.
// agents_send also checks interactive input ({status:'needs_input'}).
// notifications/cancelled aborts an in-flight sync agents_send.

import { daemonBase, ensureDaemon, loadOwnerToken } from "./daemon";

export const MCP_VERSION = "0.3.0";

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

function clampTimeoutMs(v: unknown, fallback = 30_000): number {
  const n = Number(v);
  if (!Number.isFinite(n)) return fallback;
  return Math.max(0, Math.min(120_000, n));
}

function preserveTransportError(e: unknown): any {
  // Cancellation was already checked by the caller. Preserve any thrown
  // value carrying a numeric JSON-RPC code (Error or plain object) with
  // its data; only code-less failures become -32603.
  const code = (e as any)?.code;
  if (typeof code === "number") {
    return { code, message: String((e as any)?.message ?? "transport error"), ...((e as any)?.data !== undefined ? { data: (e as any).data } : {}) };
  }
  return mcpError(-32603, (e as Error)?.message ?? String(e));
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
          // Register even read-only roster fetches so stdin EOF (or a
          // client cancellation) can abort a slow refresh probe.
          const lctl = new AbortController();
          if (reqId !== undefined) inflight.set(reqId, lctl);
          try {
            if (typeof args.agent === "string" && args.agent) {
              const r = await transport(`/agents/${encodeURIComponent(args.agent)}${args.refresh ? "?refresh=1" : ""}`, {
                signal: lctl.signal,
              });
              let sessions: any = undefined;
              if (args.sessions) {
                try {
                  sessions = await transport("/sessions/list", {
                    method: "POST",
                    body: JSON.stringify({ to: args.agent }),
                    signal: lctl.signal,
                  });
                } catch (e) {
                  // Cancellation must propagate as -32800; ordinary
                  // optional-session failures stay best-effort.
                  if (lctl.signal.aborted) throw e;
                }
              }
              return { content: [textBlock(JSON.stringify({ ...(r as any)?.agent, ...(sessions ? { sessions } : {}) }))] };
            }
            const r = await transport(`/agents${args.refresh ? "?refresh=1" : ""}`, { signal: lctl.signal });
            return { content: [textBlock(JSON.stringify(r))] };
          } catch (e) {
            if (lctl.signal.aborted) throw mcpError(-32800, "request cancelled");
            throw preserveTransportError(e);
          } finally {
            if (reqId !== undefined) inflight.delete(reqId);
          }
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
            throw preserveTransportError(e);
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
          if (!ids.length) throw mcpError(-32602, "agents_task needs {taskId} or {taskIds + wait}");
          if (args.cancel) {
            const r = await transport(`/tasks/${encodeURIComponent(ids[0])}/cancel`, { method: "POST", body: "{}" });
            return { content: [textBlock(JSON.stringify(r.task ?? r))] };
          }
          if (args.respond !== undefined) {
            const rctl = new AbortController();
            if (reqId !== undefined) inflight.set(reqId, rctl);
            try {
              const r = await transport(`/tasks/${encodeURIComponent(ids[0])}/respond`, {
                method: "POST",
                body: JSON.stringify({ response: args.respond, wait: args.wait !== false }),
                signal: rctl.signal,
              });
              return { content: [textBlock(JSON.stringify(r.task ?? r))] };
            } catch (e) {
              if (rctl.signal.aborted) throw mcpError(-32800, "request cancelled");
              throw preserveTransportError(e);
            } finally {
              if (reqId !== undefined) inflight.delete(reqId);
            }
          }
          if (ids.length > 1 || args.wait === "any" || args.wait === "all" || args.wait === true) {
            const wctl = new AbortController();
            if (reqId !== undefined) inflight.set(reqId, wctl);
            try {
              const r = await transport("/tasks/wait", {
                method: "POST",
                body: JSON.stringify({
                  taskIds: ids,
                  wait: args.wait === "all" ? "all" : "any",
                  timeoutMs: clampTimeoutMs(args.timeoutMs),
                }),
                signal: wctl.signal,
              });
              // Preserve verbose: /tasks/wait omits toolCallsVerbose, so
              // refetch the record when the caller asked for full detail.
              if (args.verbose && ids.length === 1) {
                const v = await transport(`/tasks/${encodeURIComponent(ids[0])}?verbose=1`, {
                  signal: wctl.signal,
                });
                return { content: [textBlock(JSON.stringify(v.task ?? v))] };
              }
              return { content: [textBlock(JSON.stringify(r))] };
            } catch (e) {
              if (wctl.signal.aborted) throw mcpError(-32800, "request cancelled");
              throw preserveTransportError(e);
            } finally {
              if (reqId !== undefined) inflight.delete(reqId);
            }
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
  (process.stdin as any).resume?.();
  (process.stdin as any).on("data", (chunk: string) => {
    buf += String(chunk);
    let i: number;
    while ((i = buf.indexOf("\n")) >= 0) {
      const line = buf.slice(0, i);
      buf = buf.slice(i + 1);
      void onLine(line);
    }
  });
  // Exit cleanly on stdin EOF: abort in-flight requests so a closed pipe
  // never leaves a zombie process behind.
  await new Promise<void>((resolve) => {
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      for (const ctl of handler.inflight.values()) {
        try {
          ctl.abort();
        } catch {}
      }
      handler.inflight.clear();
      resolve();
    };
    (process.stdin as any).on("end", finish);
    (process.stdin as any).on("close", finish);
    // If stdin is already ended/closed, finish on next tick.
    if ((process.stdin as any).readableEnded || (process.stdin as any).destroyed) {
      setTimeout(finish, 0);
    }
  });
}
