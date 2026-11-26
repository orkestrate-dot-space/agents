#!/usr/bin/env bun
// Mintlify ACP adapter: wraps Mintlify assistant SSE API as an ACP agent.
// Env: MINTLIFY_DOMAIN, MINTLIFY_API_KEY
// Run: MINTLIFY_DOMAIN=docs.example.com bun examples/mintlify-acp.ts
import { serveAcp } from "../src/adapter";

const domain = process.env.MINTLIFY_DOMAIN ?? "";
const apiKey = process.env.MINTLIFY_API_KEY ?? "";
if (!domain) {
  console.error("MINTLIFY_DOMAIN is required");
  process.exit(1);
}

await serveAcp({
  name: "mintlify",
  ask: async ({ prompt, signal, emit }) => {
    const url = `https://api.mintlify.com/discovery/v2/assistant/${domain}/message`;
    const res = await fetch(url, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(apiKey ? { authorization: `Bearer ${apiKey}` } : {}),
      },
      body: JSON.stringify({ message: prompt }),
      signal,
    });
    if (!res.ok) throw new Error(`mintlify ${res.status}: ${await res.text().catch(() => "")}`);
    const reader = res.body?.getReader();
    if (!reader) return;
    const dec = new TextDecoder();
    let buf = "";
    const flushLine = (line: string) => {
      const t = line.trim();
      if (!t.startsWith("data:")) return;
      const data = t.slice(5).trim();
      if (!data || data === "[DONE]") return;
      try {
        const j = JSON.parse(data);
        const text = j.text ?? j.delta ?? j.content ?? "";
        if (text) emit(String(text));
      } catch {
        emit(data);
      }
    };
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      buf += dec.decode(value, { stream: true });
      let i: number;
      while ((i = buf.indexOf("\n")) >= 0) {
        flushLine(buf.slice(0, i));
        buf = buf.slice(i + 1);
      }
    }
  },
});
