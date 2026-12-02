// Universal CLI-to-ACP shell: turns any stdin/stdout CLI into an ACP agent.
// Syntax: agents wrap [--name <name>] [--extract <dot.path>] [--timeout <ms>] -- <command> [args...]
import { serveAcp } from "./adapter";
import { liveEnv } from "./acp";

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

/** Bounded stdout collector for --extract: keeps a bounded complete-output
 * candidate for whole-document JSON (used only when never truncated), a
 * bounded raw tail for exit diagnostics, and the last standalone record:
 * a complete line that parses as JSON while the bracket depth is zero
 * (JSONL streams, indented or not, scalars included). Lines nested inside
 * a pretty-printed document are excluded by depth, not by indentation.
 * Contract: later diagnostic output never discards a valid reply, but when
 * the most recent record itself exceeds the record limit extraction fails
 * with an explicit size error instead of returning a stale earlier reply.
 * Only JSON-looking lines count as records: huge diagnostic lines are
 * ignored. */
export const MAX_EXTRACT_TAIL = 1 << 20; // 1 MiB raw tail (exit diagnostics)
export const MAX_EXTRACT_RECORD = 8 << 20; // 8 MiB cap for one JSON record
export const MAX_EXTRACT_TOTAL = 8 << 20; // 8 MiB cap for the whole document

export function createExtractCollector(): {
  feed: (chunk: string) => void;
  tail: () => string;
  result: (path: string) => string;
} {
  let tail = "";
  // Complete output retained only while it fits the bound; once truncated,
  // whole-document parsing falls back to tail/lastJson (see result).
  let full = "";
  let fullTruncated = false;
  let lineBuf = "";
  // While true, bytes are part of an oversized record: ignore everything
  // through its next newline so a later fragment can never parse as a
  // reply, and exclude it from the tail fallback (see feed).
  let discarding = false;
  let lastJson = "";
  let oversizeRecord = false;
  // Bracket depth at the current position (string-aware, reset per line:
  // raw newlines cannot occur inside JSON strings, so every line starts
  // outside a string). A line that starts at depth 0 is a standalone
  // record candidate; nested pretty-print lines are excluded even when
  // they happen to parse as JSON. Diagnostics with unbalanced braces can
  // poison the depth until the next accepted candidate re-syncs it; the
  // whole-document path is unaffected.
  let depth = 0;
  const scanLine = (line: string): void => {
    let inStr = false;
    let esc = false;
    for (let i = 0; i < line.length; i++) {
      const ch = line[i];
      if (inStr) {
        if (esc) esc = false;
        else if (ch === "\\") esc = true;
        else if (ch === '"') inStr = false;
      } else if (ch === '"') inStr = true;
      else if (ch === "{" || ch === "[") depth += 1;
      else if (ch === "}" || ch === "]") depth = Math.max(0, depth - 1);
    }
  };
  // One trailing CR belongs to the line break, not the record: strip it
  // before measuring so a chunk split between \r and \n cannot push an
  // exactly-at-limit record over the cap.
  const stripCR = (line: string): string => (line.endsWith("\r") ? line.slice(0, -1) : line);
  // A line is a record candidate when it starts a top-level value: depth 0
  // with optional leading whitespace, then {, [, or a scalar start. The
  // value itself must still parse (checked by callers).
  const isRecordStart = (line: string): boolean => {
    if (depth !== 0) return false;
    const t = line.trimStart();
    if (!t) return false;
    const c = t[0];
    return c === "{" || c === "[" || c === '"' || c === "-" || (c >= "0" && c <= "9") || c === "t" || c === "f" || c === "n";
  };
  return {
    feed: (chunk: string): void => {
      if (!fullTruncated) {
        if (full.length + chunk.length <= MAX_EXTRACT_TOTAL) full += chunk;
        else fullTruncated = true;
      }
      tail += chunk;
      if (tail.length > MAX_EXTRACT_TAIL) tail = tail.slice(-MAX_EXTRACT_TAIL);
      let text = lineBuf + chunk;
      lineBuf = "";
      if (discarding) {
        const nl = text.indexOf("\n");
        if (nl < 0) return; // still inside the oversized record
        text = text.slice(nl + 1);
        discarding = false;
      }
      const parts = text.split("\n");
      lineBuf = parts.pop() ?? "";
      // Complete lines are processed in stdout order BEFORE the trailing
      // partial line is evaluated below: a later oversized record must not
      // set the flag before an earlier valid reply is parsed (only a later
      // valid record clears it).
      for (const part of parts) {
        const line = stripCR(part);
        if (!line.trim()) {
          scanLine(part);
          continue;
        }
        const topLevel = depth === 0;
        // Only top-level lines qualify as records; oversized JSON-looking
        // lines set the size flag; huge diagnostic lines are ignored.
        if (line.length > MAX_EXTRACT_RECORD) {
          if (isRecordStart(line)) oversizeRecord = true;
        } else if (topLevel && parsesAsJson(line)) {
          lastJson = line.trim();
          oversizeRecord = false;
        }
        scanLine(part);
      }
      // The trailing partial line is evaluated only after all complete
      // lines, in stdout order.
      const bufLen = lineBuf.endsWith("\r") ? lineBuf.length - 1 : lineBuf.length;
      if (bufLen > MAX_EXTRACT_RECORD) {
        // A single record bigger than the cap: drop it through its next
        // newline and report oversize at extract time.
        if (isRecordStart(lineBuf)) oversizeRecord = true;
        lineBuf = "";
        discarding = true;
      }
    },
    tail: (): string => tail,
    result: (path: string): string => {
      // A pending final line (stdout without trailing newline) is the
      // newest record: consider it before the last newline-terminated one.
      // Never while discarding (it would be a fragment of the oversized
      // record, not a new line).
      if (!discarding) {
        const pendingLine = lineBuf.trim();
        if (pendingLine && pendingLine.length <= MAX_EXTRACT_RECORD && isRecordStart(lineBuf) && parsesAsJson(pendingLine)) {
          lastJson = pendingLine;
          oversizeRecord = false;
        }
      }
      // Whole-document (possibly multi-line) JSON wins when the complete
      // output was retained: propagate extractJsonPath errors (missing
      // path, surfaced error/remediation) exactly as before.
      if (!fullTruncated && parsesAsJson(full)) return extractJsonPath(full, path);
      // Otherwise the most recent oversized record fails instead of
      // returning a stale earlier reply...
      if (oversizeRecord) {
        throw new Error(`extract: a JSON record exceeded the ${MAX_EXTRACT_RECORD}-byte limit for path '${path}'`);
      }
      // ...and only complete, size-checked records qualify: the raw tail
      // is kept for exit diagnostics, never parsed (it may start inside
      // a discarded record and shadow the real reply).
      if (lastJson) return extractJsonPath(lastJson, path);
      if (fullTruncated) {
        throw new Error(`extract: output exceeded the ${MAX_EXTRACT_TOTAL}-byte total limit for path '${path}'`);
      }
      return extractJsonPath(full, path);
    },
  };
}

function parsesAsJson(doc: string): boolean {
  const t = doc.trim();
  if (!t) return false;
  try {
    JSON.parse(t);
    return true;
  } catch {
    return false;
  }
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
          env: liveEnv({
            AGENTS_PROMPT: prompt,
            AGENTS_SESSION_ID: sessionId,
            AGENTS_CWD: cwd,
          }),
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

      // --extract mode: collect stdout (bounded), check exit code, extract path.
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
      if (timedOut) throw new Error(`wrap timeout after ${timeout}ms${stderr.trim() ? `: ${stderr.trim().slice(0, 2000)}` : ""}`);
      if (code !== 0) {
        const tail = stderr.trim() || out.trim().slice(-2000);
        throw new Error(`wrap command exited (${code}): ${tail.slice(0, 2000)}`);
      }
      emit(collector.result(extract));
      return;
    },
  });
}
