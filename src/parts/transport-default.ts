// Builtin transport parts: transport.acp-stdio (default) + ws / pull / http.
// Standalone: ZERO relative imports; host services via ctx.use("agents.host").

import { definePart } from "@orkestrate/tenon";
import type { TenonContext, PartDef } from "@orkestrate/tenon";
import { fileURLToPath } from "node:url";

function sourceFileOf(url: string): string {
  return fileURLToPath(url.split("?")[0]!);
}

// Inlined minimal contracts (never import ../tenon or ../daemon).
interface PeerDefLike {
  id: string;
  kind: string;
  acp?: { command: string; args: string[] };
  ws?: { url: string; token?: string };
  httpUrl?: string;
  httpToken?: string;
  idleTimeoutMs?: number;
}
interface TransportAskOptsLike {
  sessionId?: string;
  signal?: AbortSignal;
  blocks?: unknown[];
  config?: Record<string, unknown>;
  meta?: Record<string, unknown>;
  from?: string;
  trace?: string[];
  taskId?: string;
  onNeedsInput?: (taskId: string, pending: unknown) => Promise<unknown> | unknown;
}
interface TransportAskResultLike {
  text: string;
  sessionId?: string;
  toolCalls?: unknown[];
  toolCallsVerbose?: unknown[];
  needsInput?: boolean;
  pendingInput?: unknown;
  agentInfo?: unknown;
  agentCapabilities?: unknown;
  authMethods?: unknown;
}
interface TransportApiLike {
  id: string;
  supports(peer: PeerDefLike): boolean;
  ask(peer: PeerDefLike, prompt: string, opts: TransportAskOptsLike): Promise<TransportAskResultLike>;
}
interface HostLike {
  acpAsk: (peer: any, prompt: string, opts: any) => Promise<any>;
  httpPost: (url: string, body: any, signal?: AbortSignal, token?: string) => Promise<any>;
  getWsClient: (peer: any) => Promise<any>;
  getPeerClient: (peer: any) => any;
}

function hostOf(ctx: TenonContext): HostLike {
  return ctx.use<HostLike>("agents.host");
}

export function createStdioTransportPart(): PartDef<TransportApiLike> {
  return definePart<TransportApiLike>({
    id: "transport.acp-stdio",
    slot: "agents.transport",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: TransportApiLike = {
        id: "transport.acp-stdio",
        supports: (peer: PeerDefLike) => peer.kind === "acp" && !!peer.acp,
        ask: async (peer: PeerDefLike, prompt: string, o: TransportAskOptsLike) => {
          const host = hostOf(ctx);
          const r: any = await host.acpAsk(peer, prompt, {
            sessionId: o.sessionId,
            signal: o.signal,
            blocks: o.blocks,
            config: o.config,
            meta: o.meta,
          });
          return {
            text: String(r?.text ?? ""),
            sessionId: typeof r?.sessionId === "string" ? r.sessionId : o.sessionId,
            toolCalls: r?.toolCalls,
            toolCallsVerbose: r?.toolCallsVerbose,
            ...(r?.needsInput ? { needsInput: true as const, pendingInput: r.pendingInput } : {}),
            agentInfo: r?.agentInfo,
            agentCapabilities: r?.agentCapabilities,
            authMethods: r?.authMethods,
          };
        },
      };
      return api;
    },
  });
}

export function createWsTransportPart(): PartDef<TransportApiLike> {
  return definePart<TransportApiLike>({
    id: "transport.acp-ws",
    slot: "agents.transport",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: TransportApiLike = {
        id: "transport.acp-ws",
        supports: (peer: PeerDefLike) => peer.kind === "ws" && !!peer.ws?.url,
        ask: async (peer: PeerDefLike, prompt: string, o: TransportAskOptsLike) => {
          const host = hostOf(ctx);
          const c = await host.getWsClient(peer);
          const r = await c.ask(prompt, {
            sessionId: o.sessionId,
            signal: o.signal,
            blocks: o.blocks as any,
            config: o.config,
            meta: o.meta,
          });
          return { text: String(r?.text ?? ""), sessionId: r?.sessionId ?? o.sessionId, toolCalls: r?.toolCalls };
        },
      };
      return api;
    },
  });
}

export function createPullTransportPart(): PartDef<TransportApiLike> {
  return definePart<TransportApiLike>({
    id: "transport.acp-pull",
    slot: "agents.transport",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: TransportApiLike = {
        id: "transport.acp-pull",
        supports: (peer: PeerDefLike) => (peer as any).pull === true || (peer as any).inbound === true,
        ask: async (peer: PeerDefLike, prompt: string, o: TransportAskOptsLike) => {
          const host = hostOf(ctx);
          const c = host.getPeerClient(peer);
          if (!c || c.closed) throw new Error(`agent offline: ${(peer as any).id}`);
          const prevPerm = c.onPermissionRequest;
          const prevElicit = c.onElicitationRequest;
          if (o.taskId && o.onNeedsInput) {
            c.onPermissionRequest = async (params: any) => await o.onNeedsInput!(o.taskId!, { kind: "permission", ...params });
            c.onElicitationRequest = async (params: any) => await o.onNeedsInput!(o.taskId!, { kind: "elicitation", ...params });
          }
          try {
            const r = await c.ask(prompt, {
              sessionId: o.sessionId,
              signal: o.signal,
              blocks: o.blocks as any,
              config: o.config,
              meta: o.meta,
            });
            return { text: String(r?.text ?? ""), sessionId: r?.sessionId ?? o.sessionId, toolCalls: r?.toolCalls };
          } finally {
            c.onPermissionRequest = prevPerm;
            c.onElicitationRequest = prevElicit;
          }
        },
      };
      return api;
    },
  });
}

export function createHttpTransportPart(): PartDef<TransportApiLike> {
  return definePart<TransportApiLike>({
    id: "transport.http",
    slot: "agents.transport",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: TransportApiLike = {
        id: "transport.http",
        supports: (peer: PeerDefLike) => peer.kind === "http" && !!peer.httpUrl,
        ask: async (peer: PeerDefLike, prompt: string, o: TransportAskOptsLike) => {
          const host = hostOf(ctx);
          const res: any = await host.httpPost(
            (peer as any).httpUrl,
            { prompt, sessionId: o.sessionId, from: o.from, trace: o.trace, blocks: o.blocks, config: o.config, _meta: o.meta },
            o.signal,
            (peer as any).httpToken,
          );
          const text = typeof res === "string" ? res : String(res?.text ?? res?.answer ?? JSON.stringify(res));
          return { text, sessionId: typeof res?.sessionId === "string" ? res.sessionId : o.sessionId, toolCalls: res?.toolCalls };
        },
      };
      return api;
    },
  });
}

export default createStdioTransportPart();
