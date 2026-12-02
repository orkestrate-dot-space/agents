// agents bridge: standalone CLI turning non-ACP programs into standard ACP.
// Two modes:
//   agents bridge -- <cmd...>            one-shot CLI (agents wrap = alias)
//   agents bridge --worker -- <cmd...>   local pull-loop worker mode: spawns
//     the child with $ACP_RUNTIME + $ACP_RUNTIME_TOKEN pointing at a local
//     HTTP runtime; the child polls GET /join/next and POSTs replies.
import { serveAcp } from "./adapter";
import { parseWrapArgs, createExtractCollector, type WrapArgs } from "./wrap";
import { liveEnv } from "./acp";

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
  emit?: (text: string) => void;
}

/** Local pull-loop runtime for --worker children. */
function startWorkerRuntime(token: string): {
  url: string;
  nextJob: () => WorkerJob | null;
  pushJob: (j: Omit<WorkerJob, "jobId"> & { jobId?: string }) => string;
  takeReply: (jobId: string) => { text: string } | null;
  updateJob: (jobId: string, text: string) => boolean;
  removeJob: (jobId: string) => boolean;
  clearResolver: (jobId: string) => void;
  failAll: (err: Error) => void;
  pendingCount: () => number;
  stop: () => void;
} {
  const pending: WorkerJob[] = [];
  const replies = new Map<string, { text: string }>();
  const waiters: Array<() => void> = [];
  let seq = 0;

  // jobId -> live handlers for in-flight asks (queued or already polled).
  const live = new Map<string, { resolve: (t: string) => void; reject: (e: Error) => void; emit?: (t: string) => void }>();
  function pendingResolve(jobId: string, text: string): void {
    const r = live.get(jobId);
    if (r) {
      live.delete(jobId);
      // Finished replies must not accumulate: drop any cached reply.
      replies.delete(jobId);
      try {
        r.resolve(text);
      } catch {}
    } else {
      // No live waiter (e.g. takeReply-style consumer): cache bounded.
      replies.set(jobId, { text });
      if (replies.size > 100) {
        const first = replies.keys().next().value as string | undefined;
        if (first !== undefined) replies.delete(first);
      }
    }
  }
  function pendingReject(jobId: string, err: Error): void {
    const r = live.get(jobId);
    if (r) {
      live.delete(jobId);
      replies.delete(jobId);
      try {
        r.reject(err);
      } catch {}
    }
  }

  const server = Bun.serve({
    hostname: "127.0.0.1",
    port: 0,
    fetch: async (req: Request, srv: any) => {
      const u = new URL(req.url);
      const auth = req.headers.get("authorization") ?? "";
      if (auth !== `Bearer ${token}`) return Response.json({ error: "unauthorized" }, { status: 401 });
      if (req.method === "GET" && u.pathname === "/join/next") {
        // The empty poll holds the response up to 20s: opt out of Bun's
        // ~10s idle connection timeout for this request, or workers would
        // see idle gaps as connection resets.
        try {
          srv?.timeout?.(req, 30);
        } catch {}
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
        for (const w of waiters.splice(0)) {
          try {
            w();
          } catch {}
        }
        // Resolve the matching blocked ask directly.
        pendingResolve(jobId, text);
        return Response.json({ ok: true });
      }
      const um = u.pathname.match(/^\/join\/update\/([^/]+)$/);
      if (req.method === "POST" && um) {
        const jobId = decodeURIComponent(um[1]);
        let body: any = {};
        try {
          body = await req.json();
        } catch {}
        const text =
          typeof body === "string" ? body : String(body?.text ?? body?.chunk ?? body?.update ?? "");
        const h = live.get(jobId);
        // An explicit URL target that is not live is a client bug: fail
        // loudly (like the jobId-bodied route) instead of dropping text.
        if (!h) return Response.json({ error: `unknown job: ${jobId}` }, { status: 404 });
        if (text) {
          try {
            h.emit?.(text);
          } catch {}
        }
        return Response.json({ ok: true });
      }
      if (req.method === "POST" && u.pathname === "/join/update") {
        // No untargeted fan-out: an update must name its job
        // (POST /join/update/:jobId). Spraying one job's chunk across every
        // live job would mix output into other callers' sessions, including
        // a newer job that started after the sender's turn was cancelled.
        // Every worker learns its jobId from GET /join/next, so targeting
        // costs nothing. Reject loudly to surface worker bugs.
        return Response.json({ error: "jobId is required: POST /join/update/:jobId" }, { status: 400 });
      }
      if (req.method === "POST" && u.pathname === "/join/bye") return Response.json({ ok: true });
      return Response.json({ error: "not found" }, { status: 404 });
    },
  });

  return {
    url: `http://127.0.0.1:${(server as any).port}`,
    nextJob: () => pending.shift() ?? null,
    pushJob: (j) => {
      seq += 1;
      const jobId = (j as any).jobId ?? `job_${Date.now().toString(36)}_${seq}`;
      const job: WorkerJob = { ...(j as any), jobId, resolve: (j as any).resolve, reject: (j as any).reject, emit: (j as any).emit };
      pending.push(job);
      if ((j as any).resolve) {
        live.set(jobId, { resolve: (j as any).resolve, reject: (j as any).reject, emit: (j as any).emit });
      }
      return jobId;
    },
    takeReply: (jobId: string) => {
      const r = replies.get(jobId) ?? null;
      if (r) replies.delete(jobId);
      return r;
    },
    updateJob: (jobId: string, text: string) => {
      const h = live.get(jobId);
      if (!h?.emit) return false;
      try {
        h.emit(text);
      } catch {}
      return true;
    },
    removeJob: (jobId: string) => {
      const idx = pending.findIndex((j) => j.jobId === jobId);
      if (idx >= 0) pending.splice(idx, 1);
      if (live.has(jobId)) {
        // Caller rejects separately; just drop the resolver so a late
        // reply cannot resolve an already-settled promise.
        live.delete(jobId);
        replies.delete(jobId);
        return true;
      }
      return idx >= 0;
    },
    clearResolver: (jobId: string) => {
      live.delete(jobId);
      replies.delete(jobId);
    },
    failAll: (err: Error) => {
      pending.splice(0);
      for (const [id, h] of [...live]) {
        live.delete(id);
        replies.delete(id);
        try {
          h.reject(err);
        } catch {}
      }
      for (const w of waiters.splice(0)) {
        try {
          w();
        } catch {}
      }
    },
    pendingCount: () => pending.length + live.size,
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
          env: liveEnv({ AGENTS_PROMPT: prompt, AGENTS_SESSION_ID: sessionId, AGENTS_CWD: cwd }),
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
      // Drain stderr fully (discard past 8KB) so a chatty child can never
      // block on a full pipe while we stop reading.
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
            if (acc.length < 8192) {
              acc += dec.decode(value, { stream: true });
              if (acc.length > 8192) acc = acc.slice(0, 8192);
            }
            // else: keep draining/discarding without accumulating.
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
      const collector = createExtractCollector();
      try {
        const stream = proc.stdout as ReadableStream<Uint8Array> | undefined;
        if (stream) {
          const reader = stream.getReader();
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            collector.feed(dec.decode(value, { stream: true }));
          }
          collector.feed(dec.decode());
        }
      } catch (e) {
        if (!signal.aborted) throw e;
      }
      const out = collector.tail();
      const code = await proc.exited;
      const stderr = await stderrPromise;
      if (timer) clearTimeout(timer);
      signal.removeEventListener("abort", onAbort);
      if (signal.aborted) throw new Error("aborted");
      if (timedOut) throw new Error(`bridge timeout after ${timeout}ms`);
      if (code !== 0) throw new Error(`bridge command exited (${code}): ${(stderr.trim() || out.trim().slice(-2000)).slice(0, 2000)}`);
      emit(collector.result(extract));
    },
  });
}

async function runWorker(name: string, timeout: number | undefined, command: string[]): Promise<void> {
  const token = genToken();
  const rt = startWorkerRuntime(token);
  const url = rt.url;
  let child: any = null;
  let exited = false;
  try {
    child = Bun.spawn(command, {
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
      env: liveEnv({ ACP_RUNTIME: url, ACP_RUNTIME_TOKEN: token }),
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
    // A crashing/exiting worker must fail in-flight turns immediately
    // instead of hanging until the caller's timeout.
    void (async () => {
      try {
        const code = await child.exited;
        exited = true;
        rt.failAll(new Error(`bridge worker exited (code ${code})`));
      } catch (e) {
        exited = true;
        rt.failAll(new Error(`bridge worker exited: ${(e as Error)?.message ?? e}`));
      }
    })();

    await serveAcp({
      name,
      ask: async ({ prompt, sessionId, cwd, signal, emit }) => {
        const text: string = await new Promise((resolve, reject) => {
          let jobId = "";
          let timer: ReturnType<typeof setTimeout> | undefined;
          const cleanup = () => {
            if (timer) clearTimeout(timer);
            timer = undefined;
            signal.removeEventListener("abort", onAbort);
            if (jobId) rt.clearResolver(jobId);
          };
          const onAbort = () => {
            if (jobId) rt.removeJob(jobId);
            cleanup();
            reject(new Error("aborted"));
          };
          jobId = rt.pushJob({
            prompt,
            sessionId,
            cwd,
            resolve: (t: string) => {
              cleanup();
              resolve(t);
            },
            reject: (e: Error) => {
              cleanup();
              reject(e);
            },
            emit,
          } as any);
          if (exited) {
            rt.removeJob(jobId);
            cleanup();
            reject(new Error("bridge worker exited"));
            return;
          }
          if (signal.aborted) {
            onAbort();
            return;
          }
          signal.addEventListener("abort", onAbort, { once: true });
          if (timeout !== undefined && Number.isFinite(timeout) && timeout > 0) {
            timer = setTimeout(() => {
              rt.removeJob(jobId);
              cleanup();
              reject(new Error(`bridge timeout after ${timeout}ms`));
            }, timeout);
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
