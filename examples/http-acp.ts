#!/usr/bin/env bun
// Generic HTTP-agent to ACP template (Vercel Eve / AI SDK / custom HTTP).
// Env: AGENT_URL (POST endpoint), AGENT_TOKEN (optional Bearer).
// Expects: POST {prompt, sessionId} -> {text} or SSE `data: {"text":...}`.
// Run: AGENT_URL=http://127.0.0.1:3000/ask bun examples/http-acp.ts
import { serveAcp } from "../src/adapter";

const url = process.env.AGENT_URL ?? "";
const token = process.env.AGENT_TOKEN ?? "";
if (!url) {
  console.error("AGENT_URL is required");
  process.exit(1);
}

await serveAcp({
  name: "http-agent",
  ask: async ({ prompt, sessionId, signal, emit }) => {
    const res = await fetch(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(token ? { authorization: `Bearer ${token}` } : {}),
      },
      body: JSON.stringify({ prompt, sessionId }),
      signal,
    });
    if (!res.ok) throw new Error(`http agent ${res.status}`);
    const ctype = res.headers.get("content-type") ?? "";
    if (!ctype.includes("text/event-stream") || !res.body) {
      const j: any = await res.json().catch(() => ({}));
      const text = typeof j === "string" ? j : String(j.text ?? j.answer ?? "");
      if (text) emit(text);
      return;
    }
    const reader = res.body.getReader();
    const dec = new TextDecoder();
    let buf = "";
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      buf += dec.decode(value, { stream: true });
      let i: number;
      while ((i = buf.indexOf("\n")) >= 0) {
        emit(buf.slice(0, i).trim());
        buf = buf.slice(i + 1);
      }
    }
  },
});
