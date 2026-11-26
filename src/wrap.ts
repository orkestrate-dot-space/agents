// Universal CLI-to-ACP shell: turns any stdin/stdout CLI into an ACP agent.
// Syntax: agents wrap [--name <name>] [--extract <dot.path>] [--timeout <ms>] -- <command> [args...]
import { serveAcp } from "./adapter";

export interface WrapArgs {
  name: string;
  extract?: string;
  timeout?: number;
  command: string[];
}

export const WRAP_USAGE =
  "usage: agents wrap [--name <name>] [--extract <dot.path>] [--timeout <ms>] -- <command> [args...]";

export function parseWrapArgs(argv: string[]): WrapArgs {
  let name = "wrap";
  let extract: string | undefined;
  let timeout: number | undefined;
  let cmdStart = -1;
  let i = 0;
  for (; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--") {
      cmdStart = i + 1;
      break;
    } else if (a === "--name") {
      name = argv[++i] ?? name;
    } else if (a.startsWith("--name=")) {
      name = a.slice("--name=".length);
    } else if (a === "--extract") {
      extract = argv[++i];
    } else if (a.startsWith("--extract=")) {
      extract = a.slice("--extract=".length);
    } else if (a === "--timeout") {
      timeout = Number(argv[++i]);
    } else if (a.startsWith("--timeout=")) {
      timeout = Number(a.slice("--timeout=".length));
    } else if (a.startsWith("--")) {
      // Unknown --flag: treat as the start of the wrapped command.
      cmdStart = i;
      break;
    } else {
      cmdStart = i;
      break;
    }
  }
  const command = cmdStart >= 0 ? argv.slice(cmdStart) : [];
  return { name, extract, timeout, command };
}

/** Extract a dot-path field from JSON, with last-valid-line fallback + error surfacing. */
export function extractJsonPath(raw: string, path: string): string {
  let obj: any = null;
  const trimmed = raw.trim();
  try {
    obj = JSON.parse(trimmed);
  } catch {
    const lines = raw.split("\n").map((l) => l.trim()).filter(Boolean);
    for (let li = lines.length - 1; li >= 0; li--) {
      try {
        obj = JSON.parse(lines[li]);
        break;
      } catch {}
    }
    if (obj === null || obj === undefined) {
      throw new Error(`extract: no valid JSON found for path '${path}'`);
    }
  }
  const parts = path.split(".").filter((p) => p.length > 0);
  let cur: any = obj;
  for (const p of parts) {
    cur = cur?.[p];
  }
  if (cur === undefined) {
    if (obj && typeof obj === "object" && (obj as any).error) {
      const bits: string[] = [String((obj as any).error)];
      if ((obj as any).remediation) bits.push(String((obj as any).remediation));
      else if ((obj as any).message) bits.push(String((obj as any).message));
      throw new Error(bits.join(": "));
    }
    throw new Error(`extract: path '${path}' not found`);
  }
  if (typeof cur === "string") return cur;
  return JSON.stringify(cur);
}

export async function runWrap(argv: string[]): Promise<void> {
  const parsed = parseWrapArgs(argv);
  if (!parsed.command.length) {
    console.error(WRAP_USAGE);
    process.exit(2);
  }
  const { name, extract, timeout, command } = parsed;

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
          env: {
            ...process.env,
            AGENTS_PROMPT: prompt,
            AGENTS_SESSION_ID: sessionId,
            AGENTS_CWD: cwd,
          },
        });
      } catch (e) {
        throw new Error(`wrap spawn failed: ${command[0]}: ${(e as Error).message}`);
      }

      if (!usesArgPlaceholder) {
        try {
          (proc.stdin as any)?.write?.(prompt);
          (proc.stdin as any)?.end?.();
        } catch {}
        try {
          await (proc.stdin as any)?.flush?.();
        } catch {}
        // Best-effort close for Bun FileSink without end().
        try {
          if (typeof (proc.stdin as any)?.close === "function") {
            // FileSink close would break .end flows; only used when end missing.
          }
        } catch {}
      }

      let timedOut = false;
      let timer: ReturnType<typeof setTimeout> | undefined;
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
      if (timeout !== undefined && Number.isFinite(timeout) && timeout > 0) {
        timer = setTimeout(() => {
          timedOut = true;
          onAbort();
        }, timeout);
      }

      // Drain stderr concurrently, capped at ~8KB.
      const stderrPromise: Promise<string> = (async () => {
        try {
          const stream = proc.stderr as ReadableStream<Uint8Array> | undefined;
          if (!stream) return "";
          const reader = stream.getReader();
          const dec = new TextDecoder();
          let acc = "";
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            acc += dec.decode(value, { stream: true });
            if (acc.length > 8192) {
              acc = acc.slice(0, 8192);
              // Keep draining to avoid backpressure deadlock, but discard extra.
              try {
                reader.cancel();
              } catch {}
              break;
            }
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
        if (timedOut) throw new Error(`wrap timeout after ${timeout}ms${stderr.trim() ? `: ${stderr.trim().slice(0, 2000)}` : ""}`);
        if (code !== 0) {
          const detail = (stderr.trim() || "").slice(0, 2000);
          throw new Error(`wrap command exited (${code}): ${detail}`);
        }
        return;
      }

      // --extract mode: collect stdout, check exit code, extract path.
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
      if (timedOut) throw new Error(`wrap timeout after ${timeout}ms${stderr.trim() ? `: ${stderr.trim().slice(0, 2000)}` : ""}`);
      if (code !== 0) {
        const tail = stderr.trim() || out.trim().slice(-2000);
        throw new Error(`wrap command exited (${code}): ${tail.slice(0, 2000)}`);
      }
      const result = extractJsonPath(out, extract);
      emit(result);
      return;
    },
  });
}
