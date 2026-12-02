// Builtin tunnel part: tunnel.opentunnel (wraps host.maybeExpose).
// Standalone: ZERO relative imports; host services via ctx.use("agents.host").

import { definePart } from "@orkestrate/tenon";
import type { TenonContext, PartDef } from "@orkestrate/tenon";
import { fileURLToPath } from "node:url";

function sourceFileOf(url: string): string {
  return fileURLToPath(url.split("?")[0]!);
}

interface ExposedLike {
  url: string;
  exposed: boolean;
  stop: () => Promise<void> | void;
}
interface TunnelApiLike {
  id: string;
  expose(port: number, opts?: { expose?: boolean; host?: string }): Promise<ExposedLike>;
}
interface HostLike {
  maybeExpose: (port: number, opts?: { expose?: boolean; host?: string }) => Promise<ExposedLike>;
}

export function createOpentunnelTunnelPart(): PartDef<TunnelApiLike> {
  return definePart<TunnelApiLike>({
    id: "tunnel.opentunnel",
    slot: "agents.tunnel",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: TunnelApiLike = {
        id: "tunnel.opentunnel",
        expose: async (port: number, opts?: { expose?: boolean; host?: string }) => {
          const host = ctx.use<HostLike>("agents.host");
          return await host.maybeExpose(port, opts);
        },
      };
      return api;
    },
  });
}

export default createOpentunnelTunnelPart();
