// Builtin router part: router.direct (default).
// Standalone: ZERO relative imports.

import { definePart } from "@orkestrate/tenon";
import type { TenonContext, PartDef } from "@orkestrate/tenon";
import { fileURLToPath } from "node:url";

function sourceFileOf(url: string): string {
  return fileURLToPath(url.split("?")[0]!);
}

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

export function createDirectRouterPart(): PartDef<RouterApiLike> {
  return definePart<RouterApiLike>({
    id: "router.direct",
    slot: "agents.router",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      void ctx;
      const api: RouterApiLike = {
        id: "router.direct",
        resolve: (ctx: RouteContextLike) => ({ peerIds: [ctx.to] }),
      };
      return api;
    },
  });
}

export default createDirectRouterPart();
