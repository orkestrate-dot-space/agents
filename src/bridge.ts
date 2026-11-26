// agents bridge: standalone CLI turning non-ACP programs into standard ACP.
// Two modes:
//   agents bridge -- <cmd...>            one-shot CLI (agents wrap = alias)
//   agents bridge --worker -- <cmd...>   local pull-loop worker mode: spawns
//     the child with $ACP_RUNTIME + $ACP_RUNTIME_TOKEN pointing at a local
//     HTTP runtime; the child polls GET /join/next and POSTs replies.
import { serveAcp } from "./adapter";
import { parseWrapArgs, extractJsonPath, type WrapArgs } from "./wrap";

export interface BridgeArgs extends WrapArgs {
  worker: boolean;
  runtimeToken: string;
}

export const BRIDGE_USAGE =
  "usage: agents bridge [--worker] [--name <name>] [--extract <dot.path>] [--timeout <ms>] -- <command> [args...]";

export function parseBridgeArgs(argv: string[]): BridgeArgs {
  const workerIdx = argv.indexOf("--worker");
  const worker = workerIdx >= 0;
  const rest = worker ? [...argv.slice(0, workerIdx), ...argv.slice(workerIdx + 1)] : argv;
  const w = parseWrapArgs(rest);
  return { ...w, worker, runtimeToken: "" };
}

function genToken(): string {
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  return [...bytes].map((b) => b.toString(16).padStart(2, "0")).join("");
}

interface WorkerJob {
  jobId: string;
  prompt: string;
  sessionId: string;
  cwd: string;
  resolve: (text: string) => void;
  reject: (e: Error) => void;
}

/** Local pull-loop runtime for --worker children. */
function startWorkerRuntime(token: string): { url: string; nextJob: () => WorkerJob | null; pushJob: (j: Omit<WorkerJob, "jobId"> & { jobId?: string }) => string; takeReply: (jobId: string) => { text: string } | null; stop: () => void } {
  const pending: WorkerJob[] = [];
  const replies = new Map<string, { text: string }>();
  const waiters: Array<() => void> = [];
  let seq = 0;

  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch: async (req: Request) => {
      const u = new URL(req.url);
      const auth = req.headers.get("authorization") ?? "";
      if (auth !== `Bearer ${token}`) return Response.json({ error: "unauthorized" }, { status: 401 });
      if (req.method === "GET" && u.pathname === "/join/next") {
        const t0 = Date.now();
        for (;;) {
          const j = pending.shift();
          if (j) {
            for (const w of waiters.splice(0)) {
              try {
                w();
              } catch {}
            }
            return Response.json({ jobId: j.jobId, prompt: j.prompt, sessionId: j.sessionId, cwd: j.cwd });
          }
          if (Date.now() - t0 > 20_000) return Response.json({ empty: true });
          await new Promise((r) => setTimeout(r, 50));
          if ((req.signal as AbortSignal)?.aborted) return Response.json({ empty: true });
        }
      }
      const m = u.pathname.match(/^\/join\/reply\/([^/]+)$/);
      if (req.method === "POST" && m) {
        const jobId = decodeURIComponent(m[1]);
        let body: any = {};
        try {
          body = await req.json();
        } catch {}
        const text = typeof body === "string" ? body : String(body?.text ?? body?.reply ?? "");
        replies.set(jobId, { text });
        const idx = pending.findIndex((j) => j.jobId === jobId);
        void idx;
        for (const w of waiters.splice(0)) {
          try {
            w();
          } catch {}
        }
        // Resolve the matching blocked ask directly.
        pendingResolve(jobId, text);
        return Response.json({ ok: true });
      }
      if (req.method === "POST" && u.pathname === "/join/bye") return Response.json({ ok: true });
      return Response.json({ error: "not found" }, { status: 404 });
    },
  });

  // jobId -> resolver for live asks.
  const liveResolvers = new Map<string, (text: string) => void>();
  function pendingResolve(jobId: string, text: string): void {
    const r = liveResolvers.get(jobId);
    if (r) {
      liveResolvers.delete(jobId);
      try {
        r(text);
      } catch {}
    }
  }

  return {
    url: `http://127.0.0.1:${(server as any).port}`,
    nextJob: () => pending.shift() ?? null,
    pushJob: (j) => {
      seq += 1;
      const jobId = j.jobId ?? `job_${Date.now().toString(36)}_${seq}`;
      const job: WorkerJob = { ...(j as any), jobId, resolve: (j as any).resolve, reject: (j as any).reject };
      pending.push(job);
      if ((j as any).resolve) liveResolvers.set(jobId, (j as any).resolve);
      return jobId;
    },
    takeReply: (jobId: string) => replies.get(jobId) ?? null,
    stop: () => {
      try {
        server.stop();
      } catch {}
    },
  };
}

async function runOneShot(name: string, extract: string | undefined, timeout: number | undefined, command: string[]): Promise<void> {
  const { serveAcp } = await import("./adapter");
  await serveAcp({
    name,
    ask: async ({ prompt, sessionId, cwd, signal, emit }) => {
      const rawArgs = command.slice(1);
      const usesArgPlaceholder = rawArgs.some(
        (a) => a.includes("{prompt}") || a.includes("{prompt_json}"),
      );
      const expandedArgs = rawArgs.map((a) =>
        a
          .split("{prompt_json}").join(JSON.stringify(prompt))
          .split("{prompt}").join(prompt)
          .split("{session}").join(sessionId)
          .split("{cwd}").join(cwd),
      );
      let proc: any;
      try {
        proc = Bun.spawn([command[0], ...expandedArgs], {
          cwd,
          stdin: usesArgPlaceholder ? "ignore" : "pipe",
          stdout: "pipe",
          stderr: "pipe",
          env: { ...process.env, AGENTS_PROMPT: prompt, AGENTS_SESSION_ID: sessionId, AGENTS_CWD: cwd },
        });
      } catch (e) {
        throw new Error(`bridge spawn failed: ${command[0]}: ${(e as Error).message}`);
      }
      if (!usesArgPlaceholder) {
        try {
          (proc.stdin as any)?.write?.(prompt);
          (proc.stdin as any)?.end?.();
        } catch {}
      }
      let timedOut = false;
      const killChild = (sig: "SIGTERM" | "SIGKILL"): void => {
        try {
          proc.kill(sig);
        } catch {}
      };
      const onAbort = (): void => {
        killChild("SIGTERM");
        setTimeout(() => {
          try {
            if (proc.exitCode === null || proc.exitCode === undefined) killChild("SIGKILL");
          } catch {}
        }, 500);
      };
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
      let timer: ReturnType<typeof setTimeout> | undefined;
      if (timeout !== undefined && Number.isFinite(timeout) && timeout > 0) {
        timer = setTimeout(() => {
          timedOut = true;
          onAbort();
        }, timeout);
      }
      const stderrPromise: Promise<string> = (async () => {
        try {
          const stream = proc.stdout ? (proc.stderr as ReadableStream<Uint8Array> | undefined) : undefined;
          if (!stream) return "";
          const reader = stream.getReader();
          const dec = new TextDecoder();
          let acc = "";
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            acc += dec.decode(value, { stream: true });
            if (acc.length > 8192) break;
          }
          return acc;
        } catch {
          return "";
        }
      })();
      const dec = new TextDecoder();
      if (!extract) {
        try {
          const stream = proc.stdout as ReadableStream<Uint8Array> | undefined;
          if (stream) {
            const reader = stream.getReader();
            for (;;) {
              const { done, value } = await reader.read();
              if (done) break;
              if (signal.aborted) break;
              const chunk = dec.decode(value, { stream: true });
              if (chunk) emit(chunk);
            }
          }
        } catch (e) {
          if (!signal.aborted) throw e;
        }
        const code = await proc.exited;
        const stderr = await stderrPromise;
        if (timer) clearTimeout(timer);
        signal.removeEventListener("abort", onAbort);
        if (signal.aborted) throw new Error("aborted");
        if (timedOut) throw new Error(`bridge timeout after ${timeout}ms${stderr.trim() ? `: ${stderr.trim().slice(0, 2000)}` : ""}`);
        if (code !== 0) throw new Error(`bridge command exited (${code}): ${(stderr.trim() || "").slice(0, 2000)}`);
        return;
      }
      let out = "";
      try {
        const stream = proc.stdout as ReadableStream<Uint8Array> | undefined;
        if (stream) {
          const reader = stream.getReader();
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            out += dec.decode(value, { stream: true });
          }
          out += dec.decode();
        }
      } catch (e) {
        if (!signal.aborted) throw e;
      }
      const code = await proc.exited;
      const stderr = await stderrPromise;
      if (timer) clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      if (signal.aborted) throw new Error("aborted");
      if (timedOut) throw new Error(`bridge timeout after ${timeout}ms`);
      if (code !== 0) throw new Error(`bridge command exited (${code}): ${(stderr.trim() || out.trim().slice(-2000)).slice(0, 2000)}`);
      emit(extractJsonPath(out, extract));
    },
  });
}

async function runWorker(name: string, timeout: number | undefined, command: string[]): Promise<void> {
  const token = genToken();
  const rt = startWorkerRuntime(token);
  const url = rt.url;
  let child: any = null;
  try {
    child = Bun.spawn(command, {
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
      env: { ...process.env, ACP_RUNTIME: url, ACP_RUNTIME_TOKEN: token },
    });
    // Drain child stdio to avoid backpressure deadlock.
    void (async () => {
      try {
        const r = (child.stdout as ReadableStream<Uint8Array>).getReader();
        for (;;) {
          const { done } = await r.read();
          if (done) break;
        }
      } catch {}
    })();
    void (async () => {
      try {
        const r = (child.stderr as ReadableStream<Uint8Array>).getReader();
        for (;;) {
          const { done } = await r.read();
          if (done) break;
        }
      } catch {}
    })();

    await serveAcp({
      name,
      ask: async ({ prompt, sessionId, cwd, signal }) => {
        const text: string = await new Promise((resolve, reject) => {
          const jobId = rt.pushJob({ prompt, sessionId, cwd, resolve, reject } as any);
          void jobId;
          const onAbort = () => {
            reject(new Error("aborted"));
          };
          if (signal.aborted) onAbort();
          else signal.addEventListener("abort", onAbort, { once: true });
          if (timeout !== undefined && Number.isFinite(timeout) && timeout > 0) {
            setTimeout(() => reject(new Error(`bridge timeout after ${timeout}ms`)), timeout);
          }
        });
        return text;
      },
    });
  } finally {
    rt.stop();
    try {
      child?.kill();
    } catch {}
  }
}

export async function runBridge(argv: string[]): Promise<void> {
  const parsed = parseBridgeArgs(argv);
  if (!parsed.command.length) {
    console.error(BRIDGE_USAGE);
    process.exit(2);
  }
  if (parsed.worker) {
    await runWorker(parsed.name, parsed.timeout, parsed.command);
    return;
  }
  await runOneShot(parsed.name, parsed.extract, parsed.timeout, parsed.command);
}
