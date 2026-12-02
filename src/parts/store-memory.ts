// Builtin store part: store.memory (in-memory tasks/events/sessions, bounded eviction).
// Standalone: ZERO relative imports.

import { definePart } from "@orkestrate/tenon";
import type { PartDef } from "@orkestrate/tenon";
import { fileURLToPath } from "node:url";

function sourceFileOf(url: string): string {
  return fileURLToPath(url.split("?")[0]!);
}

interface TaskLike {
  id: string;
  to: string;
  prompt: string;
  sessionId?: string;
  status: string;
  text?: string;
  error?: string;
  trace: string[];
  caller: string;
  createdAt: number;
  updatedAt: number;
  pendingInput?: unknown;
  [k: string]: unknown;
}
interface EventEntryLike {
  seq: number;
  ts: number;
  type: string;
  [k: string]: unknown;
}
interface SessionRecordLike {
  agent: string;
  caller: string;
  createdAt: number;
  cwd?: string;
}
interface StoreApiLike {
  id: string;
  getTask(id: string): TaskLike | undefined;
  setTask(task: TaskLike): void;
  deleteTask(id: string): void;
  listTasks(): TaskLike[];
  pushEvent(e: EventEntryLike): void;
  listEvents(cursor: number, limit: number): EventEntryLike[];
  getSession(id: string): SessionRecordLike | undefined;
  setSession(id: string, rec: SessionRecordLike): void;
  deleteSession(id: string): void;
  listSessions(agent?: string): Array<{ id: string } & SessionRecordLike>;
  close?(): void;
}

const FINISHED_TASK_TTL_MS = 60 * 60 * 1000;
const MAX_FINISHED_TASKS = 500;
const MAX_EVENTS = 2000;

export function createMemoryStorePart(): PartDef<StoreApiLike> {
  return definePart<StoreApiLike>({
    id: "store.memory",
    slot: "agents.store",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: () => {
      const tasks = new Map<string, TaskLike>();
      let events: EventEntryLike[] = [];
      const sessions = new Map<string, SessionRecordLike>();
      function evict(): void {
        const now = Date.now();
        for (const [id, t] of tasks) {
          if (t.status !== "running" && now - t.updatedAt > FINISHED_TASK_TTL_MS) tasks.delete(id);
        }
        const finished = [...tasks.values()]
          .filter((t) => t.status !== "running")
          .sort((a, b) => a.updatedAt - b.updatedAt);
        const excess = finished.length - MAX_FINISHED_TASKS;
        for (let i = 0; i < excess; i++) tasks.delete(finished[i].id);
      }
      const api: StoreApiLike = {
        id: "store.memory",
        getTask: (id: string) => tasks.get(id),
        setTask: (task: TaskLike) => {
          tasks.set(task.id, { ...task });
          evict();
        },
        deleteTask: (id: string) => {
          tasks.delete(id);
        },
        listTasks: () => [...tasks.values()].map((t) => ({ ...t })),
        pushEvent: (e: EventEntryLike) => {
          events.push({ ...e });
          if (events.length > MAX_EVENTS) events = events.slice(-MAX_EVENTS);
        },
        listEvents: (cursor: number, limit: number) => {
          const lim = Math.max(1, Math.min(500, limit || 100));
          return events.filter((e) => e.seq > cursor).slice(0, lim).map((e) => ({ ...e }));
        },
        getSession: (id: string) => sessions.get(id),
        setSession: (id: string, rec: SessionRecordLike) => {
          sessions.set(id, { ...rec });
        },
        deleteSession: (id: string) => {
          sessions.delete(id);
        },
        listSessions: (agent?: string) =>
          [...sessions.entries()]
            .filter(([, s]) => !agent || s.agent === agent)
            .map(([id, s]) => ({ id, ...{ ...s } })),
      };
      return api;
    },
  });
}

export default createMemoryStorePart();
