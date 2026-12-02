// Tenon slot wiring for @orkestrate/agents.
// Defines 6 Tenon slots + internal agents.host slot + layer wrappers.

import { defineSlot, definePart, TenonError, TenonRuntime } from "@orkestrate/tenon";
import {
  loadPartFile,
  loadPartsDir,
  loadRepoParts,
  loadLayers,
  isRepoTrusted,
} from "@orkestrate/tenon";
import { disabledPartIds, sha256Hex } from "@orkestrate/tenon";
import type { AppDef, PartDef, TenonContext } from "@orkestrate/tenon";
import { join } from "node:path";
import { homedir } from "node:os";

export { loadPartFile, loadPartsDir, loadRepoParts, loadLayers, disabledPartIds, sha256Hex, isRepoTrusted };
import { createPathDiscoveryPart, createConfigDiscoveryPart } from "./parts/discovery-default.ts";
import { createStdioTransportPart, createWsTransportPart, createPullTransportPart, createHttpTransportPart } from "./parts/transport-default.ts";
import { createDirectRouterPart } from "./parts/router-default.ts";
import { createDefaultPolicyPart } from "./parts/policy-default.ts";
import { createOpentunnelTunnelPart } from "./parts/tunnel-opentunnel.ts";
import { createMemoryStorePart } from "./parts/store-memory.ts";

// --- Slot ids ---
export const HOST_SLOT = "agents.host";
export const DISCOVERY_SLOT = "agents.discovery";
export const TRANSPORT_SLOT = "agents.transport";
export const ROUTER_SLOT = "agents.router";
export const POLICY_SLOT = "agents.policy";
export const TUNNEL_SLOT = "agents.tunnel";
export const STORE_SLOT = "agents.store";

export const APP_NAME = "agents";

// --- Shared record types (mirrored inline in src/parts/*, never imported there) ---
export interface PeerDefLike {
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

export type TaskStatus = "running" | "done" | "failed" | "cancelled" | "needs_input";
export interface Task {
  id: string;
  to: string;
  prompt: string;
  sessionId?: string;
  status: TaskStatus;
  text?: string;
  error?: string;
  trace: string[];
  caller: string;
  createdAt: number;
  updatedAt: number;
  pendingInput?: unknown;
  toolCalls?: unknown[];
  toolCallsVerbose?: unknown[];
  sessionReused?: boolean;
}

export interface EventEntry {
  seq: number;
  ts: number;
  type: string;
  [k: string]: unknown;
}

export interface SessionRecord {
  agent: string;
  caller: string;
  createdAt: number;
  cwd?: string;
}

// --- Slot APIs ---
export interface DiscoveryContext {
  autoDiscover: boolean;
  has: (name: string) => boolean;
  loadConfigFile: () => { peers: PeerDefLike[] };
}
export interface DiscoveryApi {
  id: string;
  discover(ctx: DiscoveryContext): PeerDefLike[] | Promise<PeerDefLike[]>;
}

export interface TransportAskOpts {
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
export interface TransportAskResult {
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
export interface TransportApi {
  id: string;
  supports(peer: PeerDefLike): boolean;
  ask(peer: PeerDefLike, prompt: string, opts: TransportAskOpts): Promise<TransportAskResult>;
}

export interface RouteContext {
  to: string;
  prompt: string;
  caller: string;
  from?: string;
  trace?: string[];
  sessionId?: string;
}
export interface RoutePlan {
  peerIds: string[];
}
export interface RouterApi {
  id: string;
  resolve(ctx: RouteContext): RoutePlan | Promise<RoutePlan>;
}

export type PolicyVerdict =
  | { action: "allow" }
  | { action: "deny"; reason: string; status?: number }
  | { action: "suspend"; pendingInput: unknown };
export interface PolicyAskContext {
  to: string;
  prompt: string;
  caller: string;
  from?: string;
  trace?: string[];
  sessionId?: string;
}
export interface PolicyApi {
  id: string;
  beforeAsk?(ctx: PolicyAskContext): PolicyVerdict | void | Promise<PolicyVerdict | void>;
  afterAsk?(
    ctx: PolicyAskContext,
    result: { text: string; sessionId?: string },
  ): { text: string; sessionId?: string } | void | Promise<{ text: string; sessionId?: string } | void>;
}

export interface Exposed {
  url: string;
  exposed: boolean;
  stop: () => Promise<void> | void;
}
export interface TunnelApi {
  id: string;
  expose(port: number, opts?: { expose?: boolean; host?: string }): Promise<Exposed>;
}

export interface StoreApi {
  id: string;
  getTask(id: string): Task | undefined;
  setTask(task: Task): void;
  deleteTask(id: string): void;
  listTasks(): Task[];
  pushEvent(e: EventEntry): void;
  listEvents(cursor: number, limit: number): EventEntry[];
  getSession(id: string): SessionRecord | undefined;
  setSession(id: string, rec: SessionRecord): void;
  deleteSession(id: string): void;
  listSessions(agent?: string): Array<{ id: string } & SessionRecord>;
  close?(): void;
}

export interface HostApi {
  configPath: string;
  cachePath: string;
  peers: Map<string, any>;
  peerAllows: Map<string, Set<string>>;
  acpAsk: (peer: any, prompt: string, opts: any) => Promise<any>;
  httpPost: (url: string, body: any, signal?: AbortSignal, token?: string) => Promise<any>;
  getWsClient: (peer: any) => Promise<any>;
  getPeerClient: (peer: any) => any;
  onPath: (cmd: string) => boolean;
  loadConfigFile: () => { peers: PeerDefLike[] };
  maybeExpose: (port: number, opts?: { expose?: boolean; host?: string }) => Promise<Exposed>;
  opts: { autoDiscover?: boolean; hasOpencode?: boolean; hasAgy?: boolean; hasFx?: boolean; has?: Record<string, boolean> };
}

// --- Slot defs (all internal: never project as MCP/CLI action tools) ---
function must<T>(slot: string, v: unknown, check: (v: unknown) => v is T): asserts v is T {
  if (!check(v)) throw new TenonError("E_API", `slot ${slot}: provider failed contract verification`);
}

function isRecord(v: unknown): v is Record<string, unknown> {
  return !!v && typeof v === "object";
}
function isFn(v: unknown): v is (...args: never[]) => unknown {
  return typeof v === "function";
}

function isDiscoveryApi(v: unknown): v is DiscoveryApi {
  if (!isRecord(v)) return false;
  return typeof v["id"] === "string" && isFn(v["discover"]);
}
function isTransportApi(v: unknown): v is TransportApi {
  if (!isRecord(v)) return false;
  return typeof v["id"] === "string" && isFn(v["supports"]) && isFn(v["ask"]);
}
function isRouterApi(v: unknown): v is RouterApi {
  if (!isRecord(v)) return false;
  return typeof v["id"] === "string" && isFn(v["resolve"]);
}
function isPolicyApi(v: unknown): v is PolicyApi {
  if (!isRecord(v)) return false;
  if (typeof v["id"] !== "string") return false;
  const b = v["beforeAsk"];
  const a = v["afterAsk"];
  if (b !== undefined && !isFn(b)) return false;
  if (a !== undefined && !isFn(a)) return false;
  return isFn(b) || isFn(a);
}
function isTunnelApi(v: unknown): v is TunnelApi {
  if (!isRecord(v)) return false;
  return typeof v["id"] === "string" && isFn(v["expose"]);
}
function isStoreApi(v: unknown): v is StoreApi {
  if (!isRecord(v)) return false;
  if (typeof v["id"] !== "string") return false;
  for (const k of [
    "getTask",
    "setTask",
    "deleteTask",
    "listTasks",
    "pushEvent",
    "listEvents",
    "getSession",
    "setSession",
    "deleteSession",
    "listSessions",
  ]) {
    if (!isFn(v[k])) return false;
  }
  return v["close"] === undefined || isFn(v["close"]);
}
function isHostApi(v: unknown): v is HostApi {
  if (!isRecord(v)) return false;
  if (typeof v["configPath"] !== "string" || typeof v["cachePath"] !== "string") return false;
  if (!(v["peers"] instanceof Map) || !(v["peerAllows"] instanceof Map)) return false;
  for (const k of ["acpAsk", "httpPost", "getWsClient", "getPeerClient", "onPath", "loadConfigFile", "maybeExpose"]) {
    if (!isFn(v[k])) return false;
  }
  return isRecord(v["opts"]);
}

export const hostSlot = defineSlot<HostApi>({ id: HOST_SLOT, version: "1.0.0", kind: "internal", cardinality: "single", verify: (api) => must(HOST_SLOT, api, isHostApi) });
export const discoverySlot = defineSlot<DiscoveryApi>({ id: DISCOVERY_SLOT, version: "1.0.0", kind: "internal", cardinality: "multi", verify: (api) => must(DISCOVERY_SLOT, api, isDiscoveryApi) });
export const transportSlot = defineSlot<TransportApi>({ id: TRANSPORT_SLOT, version: "1.0.0", kind: "internal", cardinality: "multi", verify: (api) => must(TRANSPORT_SLOT, api, isTransportApi) });
export const routerSlot = defineSlot<RouterApi>({ id: ROUTER_SLOT, version: "1.0.0", kind: "internal", cardinality: "single", verify: (api) => must(ROUTER_SLOT, api, isRouterApi) });
export const policySlot = defineSlot<PolicyApi>({ id: POLICY_SLOT, version: "1.0.0", kind: "internal", cardinality: "multi", verify: (api) => must(POLICY_SLOT, api, isPolicyApi) });
export const tunnelSlot = defineSlot<TunnelApi>({ id: TUNNEL_SLOT, version: "1.0.0", kind: "internal", cardinality: "single", verify: (api) => must(TUNNEL_SLOT, api, isTunnelApi) });
export const storeSlot = defineSlot<StoreApi>({ id: STORE_SLOT, version: "1.0.0", kind: "internal", cardinality: "single", verify: (api) => must(STORE_SLOT, api, isStoreApi) });

// --- Layer paths ---
export function userPartsDir(): string {
  const base = process.env.XDG_CONFIG_HOME || join(process.env.HOME || homedir(), ".config");
  return join(base, "orkestrate", "agents", "parts");
}
export function repoPartsDir(cwd = process.cwd()): string {
  return join(cwd, ".agents", "parts");
}
export function agentsLockFile(): string {
  const base = process.env.XDG_CONFIG_HOME || join(process.env.HOME || homedir(), ".config");
  return join(base, "orkestrate", "agents", "tenon.lock.json");
}
export function agentsLockDir(): string {
  const base = process.env.XDG_CONFIG_HOME || join(process.env.HOME || homedir(), ".config");
  return join(base, "orkestrate", "agents");
}

// --- App builder ---
export function createHostPart(hostApi: HostApi): PartDef<HostApi> {
  return definePart<HostApi>({
    id: "host.default",
    slot: HOST_SLOT,
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    create: () => hostApi,
  });
}

export function buildAgentsApp(hostApi: HostApi, _opts: { cwd?: string } = {}): AppDef {
  return {
    name: APP_NAME,
    version: "0.3.0",
    slots: [hostSlot, discoverySlot, transportSlot, routerSlot, policySlot, tunnelSlot, storeSlot],
    parts: [
      createHostPart(hostApi),
      createPathDiscoveryPart(),
      createConfigDiscoveryPart(),
      createStdioTransportPart(),
      createWsTransportPart(),
      createPullTransportPart(),
      createHttpTransportPart(),
      createDirectRouterPart(),
      createDefaultPolicyPart(),
      createOpentunnelTunnelPart(),
      createMemoryStorePart(),
    ],
  };
}

/** Boot a runtime for the agents app (used by daemon + CLI mechanic paths). */
export async function bootAgentsRuntime(
  hostApi: HostApi,
  opts: { layers?: boolean; extraParts?: PartDef[]; cwd?: string } = {},
): Promise<TenonRuntime> {
  const app = buildAgentsApp(hostApi, { cwd: opts.cwd });
  const rt = new TenonRuntime(app);
  await rt.boot();
  if (opts.extraParts?.length) {
    for (const p of opts.extraParts) {
      try {
        await rt.addPart(p);
      } catch (e) {
        rt.diagnostics.push({
          code: "E_LAYER",
          message: e instanceof Error ? e.message : String(e),
          partId: (p as any)?.id,
        });
      }
    }
  }
  if (opts.layers === true) {
    const cwd = opts.cwd ?? process.cwd();
    try {
      await loadLayers(rt, APP_NAME, {
        cwd,
        userDir: userPartsDir(),
        repoDir: repoPartsDir(cwd),
        lockOpts: { lockPath: agentsLockFile() },
        isTrusted: (root: string) => isRepoTrusted(APP_NAME, root),
      });
    } catch (e) {
      rt.diagnostics.push({
        code: "E_LAYER",
        message: e instanceof Error ? e.message : String(e),
      });
    }
  }
  return rt;
}
