// Builtin policy part: policy.default.
// Enforces MAX_TRACE_HOPS, MAX_PROMPT_CHARS, paired allowlist, session caller ownership.
// Standalone: ZERO relative imports; host services via ctx.use("agents.host").

import { definePart, SuspendSignal } from "@orkestrate/tenon";
import type { TenonContext, PartDef } from "@orkestrate/tenon";
import { fileURLToPath } from "node:url";

function sourceFileOf(url: string): string {
  return fileURLToPath(url.split("?")[0]!);
}

// Inlined contracts (never import ../tenon or ../daemon).
interface PolicyAskContextLike {
  to: string;
  prompt: string;
  caller: string;
  from?: string;
  trace?: string[];
  sessionId?: string;
}
type PolicyVerdictLike =
  | { action: "allow" }
  | { action: "deny"; reason: string; status?: number }
  | { action: "suspend"; pendingInput: unknown };
interface PolicyApiLike {
  id: string;
  beforeAsk?(ctx: PolicyAskContextLike): PolicyVerdictLike | void | Promise<PolicyVerdictLike | void>;
  afterAsk?(
    ctx: PolicyAskContextLike,
    result: { text: string; sessionId?: string },
  ): { text: string; sessionId?: string } | void | Promise<{ text: string; sessionId?: string } | void>;
}
interface HostLike {
  peerAllows: Map<string, Set<string>>;
}

const MAX_TRACE_HOPS = 3;
const MAX_PROMPT_CHARS = 200_000;
const MAX_TRACE_ENTRY_CHARS = 64;

export function createDefaultPolicyPart(): PartDef<PolicyApiLike> {
  return definePart<PolicyApiLike>({
    id: "policy.default",
    slot: "agents.policy",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      const api: PolicyApiLike = {
        id: "policy.default",
        beforeAsk: (c: PolicyAskContextLike) => {
          const trace = (c.trace ?? []).slice(0, MAX_TRACE_HOPS).map((s) => String(s).slice(0, MAX_TRACE_ENTRY_CHARS));
          if (trace.length >= MAX_TRACE_HOPS) {
            return { action: "deny", reason: `trace-depth-exceeded: max ${MAX_TRACE_HOPS} hops (trace: ${trace.join("->")})`, status: 400 };
          }
          if (!c.prompt || typeof c.prompt !== "string") {
            return { action: "deny", reason: "prompt is required", status: 400 };
          }
          if (c.prompt.length > MAX_PROMPT_CHARS) {
            return { action: "deny", reason: `prompt too large: max ${MAX_PROMPT_CHARS} chars`, status: 400 };
          }
          const caller = c.caller ?? "owner";
          if (caller !== "owner") {
            try {
              const host = ctx.use<HostLike>("agents.host");
              const allow = host.peerAllows.get(caller);
              if (!allow?.has(c.to)) {
                return { action: "deny", reason: `forbidden: ${caller} may not ask ${c.to}`, status: 403 };
              }
            } catch {
              // No host (eject/swap probes): fail closed for non-owner callers.
              return { action: "deny", reason: `forbidden: ${caller} may not ask ${c.to}`, status: 403 };
            }
          }
          return { action: "allow" };
        },
        afterAsk: () => {},
      };
      void SuspendSignal;
      void ctx;
      return api;
    },
  });
}

export default createDefaultPolicyPart();
