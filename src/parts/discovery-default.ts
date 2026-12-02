// Builtin discovery parts: discovery.path (default) + discovery.config.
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
  description?: string;
  concurrency?: number;
  idleTimeoutMs?: number;
  capabilities?: string[];
  configOptions?: Record<string, unknown>;
  authMethods?: unknown[];
}
interface DiscoveryContextLike {
  autoDiscover: boolean;
  has: (name: string) => boolean;
  loadConfigFile: () => { peers: PeerDefLike[] };
}
interface DiscoveryApiLike {
  id: string;
  discover(ctx: DiscoveryContextLike): PeerDefLike[] | Promise<PeerDefLike[]>;
}
interface HostLike {
  opts: { autoDiscover?: boolean; hasOpencode?: boolean; hasAgy?: boolean; hasFx?: boolean; has?: Record<string, boolean> };
  onPath: (cmd: string) => boolean;
  loadConfigFile: () => { peers: PeerDefLike[] };
}

function hasWith(host: HostLike, opts: { autoDiscover?: boolean; hasOpencode?: boolean; hasAgy?: boolean; hasFx?: boolean; has?: Record<string, boolean> }) {
  return (name: string, legacy?: boolean): boolean => {
    const o = (opts.has ?? {}) as Record<string, boolean>;
    if (name in o) return !!o[name];
    if (name === "opencode" && typeof opts.hasOpencode === "boolean") return opts.hasOpencode;
    if (name === "agy" && typeof opts.hasAgy === "boolean") return opts.hasAgy;
    if (name === "fx" && typeof opts.hasFx === "boolean") return opts.hasFx;
    if (legacy !== undefined) return legacy;
    try {
      return host.onPath(name);
    } catch {
      return false;
    }
  };
}

export function createPathDiscoveryPart(): PartDef<DiscoveryApiLike> {
  return definePart<DiscoveryApiLike>({
    id: "discovery.path",
    slot: "agents.discovery",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: DiscoveryApiLike = {
        id: "discovery.path",
        discover: (_dctx: DiscoveryContextLike) => {
          let host: HostLike | undefined;
          try {
            host = ctx.use<HostLike>("agents.host");
          } catch {
            host = undefined;
          }
          const out: PeerDefLike[] = [];
          const check = (name: string): boolean => {
            if (_dctx && typeof _dctx.has === "function") {
              try {
                return _dctx.has(name);
              } catch {
                return false;
              }
            }
            if (host) return hasWith(host, host.opts)(name);
            return false;
          };
          if (check("opencode")) out.push({ id: "opencode", kind: "acp", acp: { command: "opencode", args: ["acp"] } });
          if (check("agy")) out.push({ id: "agy", kind: "acp", acp: { command: "agy", args: ["acp"] } });
          if (check("fx")) out.push({ id: "fx", kind: "acp", acp: { command: "fx", args: ["acp"] } });
          return out;
        },
      };
      return api;
    },
  });
}

export function createConfigDiscoveryPart(): PartDef<DiscoveryApiLike> {
  return definePart<DiscoveryApiLike>({
    id: "discovery.config",
    slot: "agents.discovery",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: DiscoveryApiLike = {
        id: "discovery.config",
        discover: (_dctx: DiscoveryContextLike) => {
          try {
            const host = ctx.use<HostLike>("agents.host");
            const cfg = host.loadConfigFile();
            return Array.isArray(cfg.peers) ? cfg.peers : [];
          } catch {
            if (_dctx && typeof _dctx.loadConfigFile === "function") {
              try {
                const cfg = _dctx.loadConfigFile();
                return Array.isArray(cfg.peers) ? cfg.peers : [];
              } catch {
                return [];
              }
            }
            return [];
          }
        },
      };
      return api;
    },
  });
}

export default createPathDiscoveryPart();
