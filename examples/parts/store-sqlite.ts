// Showcase Part 1: real agents.store using bun:sqlite (WAL mode).
// Persists tasks, events, and sessions across daemon restarts.
// DB file: $AGENTS_SQLITE_DB or ~/.config/orkestrate/agents/state.db (mode 0600).
// Standalone: only @orkestrate/tenon + node:* + bun:sqlite.

import { definePart } from "@orkestrate/tenon";
import type { TenonContext, PartDef } from "@orkestrate/tenon";
import { Database } from "bun:sqlite";
import { chmodSync, existsSync, mkdirSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

function sourceFileOf(url: string): string {
  return fileURLToPath(url.split("?")[0]!);
}

function defaultDbPath(): string {
  if (process.env.AGENTS_SQLITE_DB) return process.env.AGENTS_SQLITE_DB;
  const base = process.env.XDG_CONFIG_HOME || join(process.env.HOME || homedir(), ".config");
  return join(base, "orkestrate", "agents", "state.db");
}

// Inlined contracts (never import ../../src/*).
interface TaskLike {
  id: string;
  status: string;
  updatedAt: number;
  [k: string]: unknown;
}
interface EventEntryLike {
  seq: number;
  [k: string]: unknown;
}
interface SessionRecordLike {
  agent: string;
  [k: string]: unknown;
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

export function createSqliteStorePart(dbFile?: string): PartDef<StoreApiLike> {
  return definePart<StoreApiLike>({
    id: "store.sqlite",
    slot: "agents.store",
    version: "1.0.0",
    slotVersion: "1.0.0",
    kind: "internal",
    sourceFile: sourceFileOf(import.meta.url),
    create: (ctx: TenonContext) => {
      // Resolve lazily at create() time so runtime AGENTS_SQLITE_DB changes
      // (after module import) take effect.
      const file = dbFile ?? defaultDbPath();
      const harden = (f: string): void => {
        try {
          if (existsSync(f)) chmodSync(f, 0o600);
        } catch {}
      };
      mkdirSync(dirname(file), { recursive: true, mode: 0o700 });
      try {
        chmodSync(dirname(file), 0o700);
      } catch {}
      const db = new Database(file, { create: true });
      harden(file);
      db.exec("PRAGMA journal_mode=WAL;");
      db.exec(`CREATE TABLE IF NOT EXISTS tasks (id TEXT PRIMARY KEY, status TEXT NOT NULL, updated_at INTEGER NOT NULL, data TEXT NOT NULL)`);
      db.exec(`CREATE TABLE IF NOT EXISTS events (seq INTEGER PRIMARY KEY, data TEXT NOT NULL)`);
      db.exec(`CREATE TABLE IF NOT EXISTS sessions (id TEXT PRIMARY KEY, agent TEXT NOT NULL, data TEXT NOT NULL)`);
      harden(file);
      harden(`${file}-wal`);
      harden(`${file}-shm`);

      const setTaskStmt = db.prepare(`INSERT OR REPLACE INTO tasks (id, status, updated_at, data) VALUES (?, ?, ?, ?)`);
      const getTaskStmt = db.prepare(`SELECT data FROM tasks WHERE id = ?`);
      const delTaskStmt = db.prepare(`DELETE FROM tasks WHERE id = ?`);
      const allTasksStmt = db.prepare(`SELECT data FROM tasks`);
      const pushEventStmt = db.prepare(`INSERT OR REPLACE INTO events (seq, data) VALUES (?, ?)`);
      const listEventsStmt = db.prepare(`SELECT data FROM events WHERE seq > ? ORDER BY seq ASC LIMIT ?`);
      const setSessionStmt = db.prepare(`INSERT OR REPLACE INTO sessions (id, agent, data) VALUES (?, ?, ?)`);
      const getSessionStmt = db.prepare(`SELECT data FROM sessions WHERE id = ?`);
      const delSessionStmt = db.prepare(`DELETE FROM sessions WHERE id = ?`);
      const allSessionsStmt = db.prepare(`SELECT data FROM sessions WHERE (? IS NULL OR agent = ?)`);

      function evictTasks(now = Date.now()): void {
        try {
          db.prepare(`DELETE FROM tasks WHERE status != 'running' AND updated_at < ?`).run(now - FINISHED_TASK_TTL_MS);
          const row = db.prepare(`SELECT COUNT(*) AS n FROM tasks WHERE status != 'running'`).get() as any;
          const excess = Number(row?.n ?? 0) - MAX_FINISHED_TASKS;
          if (excess > 0) {
            db.prepare(
              `DELETE FROM tasks WHERE id IN (SELECT id FROM tasks WHERE status != 'running' ORDER BY updated_at ASC LIMIT ?)`,
            ).run(excess);
          }
        } catch {}
      }

      function evictEvents(): void {
        try {
          const row = db.prepare(`SELECT COUNT(*) AS n FROM events`).get() as any;
          const excess = Number(row?.n ?? 0) - MAX_EVENTS;
          if (excess > 0) {
            db.prepare(`DELETE FROM events WHERE seq IN (SELECT seq FROM events ORDER BY seq ASC LIMIT ?)`).run(excess);
          }
        } catch {}
      }

      const parse = (v: unknown): any => {
        try {
          return JSON.parse(String((v as any)?.data ?? (v as any)));
        } catch {
          return undefined;
        }
      };

      const api: StoreApiLike = {
        id: "store.sqlite",
        getTask: (id: string) => {
          const row = getTaskStmt.get(id) as any;
          if (!row) return undefined;
          return parse(row) as TaskLike | undefined;
        },
        setTask: (task: TaskLike) => {
          setTaskStmt.run(task.id, String(task.status ?? ""), Number(task.updatedAt ?? Date.now()), JSON.stringify(task));
          evictTasks();
        },
        deleteTask: (id: string) => {
          delTaskStmt.run(id);
        },
        listTasks: () => {
          const rows = allTasksStmt.all() as any[];
          const out: TaskLike[] = [];
          for (const r of rows) {
            const t = parse(r);
            if (t && typeof t.id === "string") out.push(t);
          }
          return out;
        },
        pushEvent: (e: EventEntryLike) => {
          pushEventStmt.run(Number(e.seq), JSON.stringify(e));
          evictEvents();
        },
        listEvents: (cursor: number, limit: number) => {
          const lim = Math.max(1, Math.min(500, limit || 100));
          const rows = listEventsStmt.all(Number(cursor) || 0, lim) as any[];
          const out: EventEntryLike[] = [];
          for (const r of rows) {
            const e = parse(r);
            if (e && typeof e.seq === "number") out.push(e);
          }
          return out;
        },
        getSession: (id: string) => {
          const row = getSessionStmt.get(id) as any;
          if (!row) return undefined;
          return parse(row) as SessionRecordLike | undefined;
        },
        setSession: (id: string, rec: SessionRecordLike) => {
          setSessionStmt.run(id, String(rec.agent ?? ""), JSON.stringify({ id, ...rec }));
        },
        deleteSession: (id: string) => {
          delSessionStmt.run(id);
        },
        listSessions: (agent?: string) => {
          const rows = allSessionsStmt.all(agent ?? null, agent ?? null) as any[];
          const out: Array<{ id: string } & SessionRecordLike> = [];
          for (const r of rows) {
            const s = parse(r);
            if (s && typeof s.id === "string") out.push(s);
          }
          return out;
        },
        close: () => {
          try {
            db.close();
          } catch {}
        },
      };
      ctx.effect(() => () => {
        try {
          db.close();
        } catch {}
      });
      return api;
    },
  });
}

export default createSqliteStorePart();
