// Showcase Part 2: real agents.router with fallback chains.
// Reads fallback chains from opts?.fallbacks, or the AGENTS_FALLBACKS JSON
// env (e.g. {"primary":["backup1","backup2"]}), or automatically appends any
// healthy peer when the primary is offline/errored.
// Standalone: only @orkestrate/tenon + node:*.

import { definePart } from "@orkestrate/tenon";
import type { TenonContext, PartDef } from "@orkestrate/tenon";
import { fileURLToPath } from "node:url";

function sourceFileOf(url: string): string {
  return fileURLToPath(url.split("?")[0]!);
}

// Inlined contracts (never import ../../src/*).
interface RouteContextLike {
  to: string;
  prompt: string;
  caller: string;
  from?: string;
  trace?: string[];
  sessionId?: string;
}
interface RoutePlanLike {
  peerIds: string[];
}
interface RouterApiLike {
  id: string;
  resolve(ctx: RouteContextLike): RoutePlanLike | Promise<RoutePlanLike>;
}

export interface FallbackRouterOpts {
  fallbacks?: Record<string, string[]>;
}

function readEnvFallbacks(): Record<string, string[]> {
  try {
    const raw = process.env.AGENTS_FALLBACKS;
    if (!raw) return {};
    const j = JSON.parse(raw);
    if (!j || typeof j !== "object") return {};
    const out: Record<string, string[]> = {};
    for (const [k, v] of Object.entries(j)) {
      if (typeof k === "string" && Array.isArray(v)) {
        out[k] = (v as unknown[]).filter((x): x is string => typeof x === "string");
      }
    }
    return out;
  } catch {
    return {};
  }
}

export function createFallbackRouterPart(opts: FallbackRouterOpts = {}): PartDef<RouterApiLike> {
  return definePart<RouterApiLike>({
    id: "router.fallback",
    slot: "agents.router",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: RouterApiLike = {
        id: "router.fallback",
        resolve: (rctx: RouteContextLike) => {
          const configured = opts.fallbacks ?? readEnvFallbacks();
          const chain: string[] = [rctx.to];
          for (const fb of configured[rctx.to] ?? []) {
            if (fb && !chain.includes(fb)) chain.push(fb);
          }
          // Automatic failover: append any healthy peer not already chained.
          // Never propose peers the caller may not ask: paired callers are
          // restricted to their allow list (owner may ask anyone). The daemon
          // re-enforces the same gate at dispatch; this keeps unauthorized
          // peers out of the plan itself.
          try {
            const host = ctx.use<{ peers: Map<string, any>; peerAllows?: Map<string, Set<string>> }>("agents.host");
            const allow = rctx.caller === "owner" ? undefined : host.peerAllows?.get(rctx.caller);
            for (const [id, p] of host.peers) {
              if (!id || chain.includes(id)) continue;
              if (allow && !allow.has(id)) continue;
              const failed = p && typeof p.lastFailureAt === "number" && Date.now() - p.lastFailureAt < 60_000;
              if (!failed) chain.push(id);
            }
          } catch {}
          return { peerIds: chain };
        },
      };
      return api;
    },
  });
}

export default createFallbackRouterPart();
