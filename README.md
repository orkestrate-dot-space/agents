# @orkestrate/agents

Zero-config multi-agent router (Bun + TypeScript, zero external npm dependencies).
Pure ACP + OpenTunnel core.

Peers are auto-discovered: local ACP binaries on `PATH` (`opencode`, `agy`,
`fx`, spoken to over stdio), plus custom peers from
`~/.config/orkestrate/agents.json` (ACP-over-WebSocket or plain HTTP
`POST /ask`), plus inbound ACP agents behind NAT that connect over WebSocket
`GET /join`. A local daemon on `127.0.0.1:19888` owns peer state, pairing,
tasks, and the event log. The CLI and the MCP server auto-start the daemon
if it isn't listening.

## Usage

```bash
agents pair                              # start 10-min pairing, print code + URL
agents link <url> <code> [id]            # pair with a daemon, save the peer
agents list                              # honest peer status
agents ask <to> <prompt...> [--no-wait]  # sync ask, or async with --no-wait
agents allow <peerId> <agent...>         # let a paired peer ask agents (owner only)
agents deny <peerId> <agent...>          # remove agents from a peer's allow list
agents revoke <peerId>                   # revoke a paired peer (owner only)
agents wrap [--name <n>] [--extract <p>] [--timeout <ms>] -- <cmd...>
agents add <id> --wrap ... -- <cmd...> | -- <acp-cmd...> | --http <url> | --ws <url>
agents remove <id>                       # alias: agents rm <id>
agents mcp [--as <caller-id>]            # stdio MCP server (2 tools)
agents serve [--port 19888] [--expose]   # run the daemon (auto-started otherwise)
agents --version | --help
```

`--expose` (or `AGENTS_EXPOSE=1`) publishes the daemon through OpenTunnel
(`opentunnel`); without it (or when `opentunnel` is not installed) the local
URL is used. The pairing `url` reflects the public URL when exposed.

As an MCP server it exposes exactly 2 tools:

- `agents_list` → peer roster with status
- `agents_ask` → ask an agent, or check a task
  - Start: `{to, prompt, sessionId?, wait?}` — sync (`wait:true`, default)
    or async (`wait:false` → `{ taskId }`)
  - Check: `{taskId}` → that task's current record (status; `text` when
    done, `error` when failed)

It also speaks `notifications/cancelled` (aborts an in-flight sync
`agents_ask`). Caller identity comes from the MCP `initialize`
`clientInfo.name` (or `--as <id>`) and is forwarded as the first hop of
the 3-hop loop-guard trace.

Non-blocking asks: run `agents_ask` with `wait:true` inside a background
subagent, or run it with `wait:false` and then check the task with
`agents_ask {"taskId": "<id>"}`.

## Custom peers

`~/.config/orkestrate/agents.json`:

```json
{
  "peers": [
    { "id": "mybot", "acp": { "command": "mybot", "args": ["acp"] } },
    { "id": "edge", "ws": { "url": "wss://edge.example.com/acp", "token": "..." } },
    { "id": "svc", "http": { "url": "http://127.0.0.1:19001", "token": "..." } }
  ]
}
```

`ws` peers speak ACP JSON-RPC 2.0 over WebSocket. `http` peers receive
`POST {url}/ask` with `{ to, prompt, sessionId?, from?, trace? }`.

## Pairing + inbound agents

On the public daemon: `agents pair` prints an 8-char code (40 bits, 10-min
TTL, voided after 5 wrong attempts) plus the URL to link against. On the
other machine: `agents link <url> <code>` registers and saves the peer.

Behind-NAT ACP agents connect with a pairing token instead:

```bash
# Bearer auth; first frame must be {"t":"hello","id":"...","name":"..."},
# then raw ACP JSON-RPC 2.0 frames.
wscat -H "Authorization: Bearer <token>" -c 'wss://host/join'
```

The agent shows as `online` while the socket is open and `offline` on close.
Local ACP agents can be exposed upstream over `GET /acp?agent=<id>`
(Bearer auth), which proxies raw ACP frames to the local binary.

## Auth (owner token) + peer allow lists

The daemon may be published publicly through the tunnel, so every route
except `GET /health` and `POST /pair/<code>` requires a bearer token sent
as the `Authorization: Bearer <token>` header. Query-string tokens
(`?token=...`) are never accepted. Missing/invalid tokens get
`401 {"error":"unauthorized"}`; a valid paired-peer token used on an
owner-only route gets `403`. Tokens are compared in constant time.

- On first start the daemon mints an owner token and persists it as
  `serverToken` in `~/.config/orkestrate/agents.json` (or `AGENTS_TOKEN`
  when set). The file is written with mode `0600`, atomically (temp file +
  rename), as are all token writes (`link`, pairing, `allow`, revoke).
- If the config file exists but is not valid JSON, the daemon refuses to
  start (`config at <path> is not valid JSON; fix or move it`) instead of
  minting a new token over it.
- Local clients (`agents pair/list/ask/allow/deny/revoke`, the MCP server)
  send `Authorization: Bearer <owner-token>`, read from the config file (or
  `AGENTS_TOKEN`) on each call.
- `agents link <url> <code>` hits the remote public `POST /pair/<code>`
  and saves the returned peer token; HTTP peers send it as Bearer auth
  on remote `/ask`.

A paired peer may only reach agents the owner allowed
(`paired: [{id, token, allow?: [<agent-id>]}]`, default empty = may ask
nothing). The allow list gates `POST /ask` (`to`) and the `/acp`
WebSocket upgrade (`agent`); anything else gets
`403 {"error":"forbidden: <peer> may not ask <agent>"}`. The owner is
unrestricted. `agents allow <peerId> <agent...>` /
`agents deny <peerId> <agent...>` (owner-only `POST /allow`) update the
list in memory and in the config file; `agents list` prints each paired
peer's allow list.

Caller scoping: every task records its caller (`"owner"` or the paired
peer id). Paired peers only see their own tasks (`/tasks`, `/tasks/<id>`,
cancel) and only their own events (events whose `taskId` belongs to them,
or whose `peerId` is them); the owner sees everything. Sessions are also
caller-bound: once a session id is created by one caller, a different
non-owner caller passing the same `sessionId` gets `403`.

Request limits: POST bodies over 1 MiB are rejected with `413`;
`prompt` must be a string of at most 200,000 chars; `trace` is capped at
3 hops of at most 64 chars each.

Loop-guard trace inheritance: an agent reached over ACP cannot echo the
trace back (prompts carry no trace field), so when a paired peer calls
`POST /ask` while one or more tasks addressed to it are still `running`,
the daemon prepends the most recently created such task's trace to the
caller's trace (order kept, nothing deduped) before the 3-hop check.
An owner call inherits the same way by name (`from`, else the first trace
entry); the combined trace is capped before it is echoed in
`trace-depth-exceeded` errors.

Route table:

| Route | Auth |
| --- | --- |
| `GET /health` | public |
| `POST /pair/<code>` | public (5 wrong attempts void pairing) |
| `POST /pair/start` | owner only |
| `POST /revoke` (`{"id":"<peerId>"}`) | owner only |
| `POST /allow` (`{"id","agents","allow"}`) | owner only |
| `POST /ask`, `GET /acp?agent=<id>` (WS upgrade) | owner, or paired peer allowed for that agent |
| everything else (`/agents`, `/tasks*`, `/events*`, `/join`) | owner or paired peer (tasks/events caller-scoped; `GET /agents` adds a `paired` allow-list roster for the owner) |

`agents revoke <peerId>` deletes that peer's tokens from memory and the
config file, closes its open `/join` socket (peer shows `offline`,
`peer.revoked` event), and returns `{ok:true, id}` (`404` when unknown).

## agents wrap

Turn any stdin/stdout CLI into an ACP agent on stdio:

```bash
agents wrap -- echo hello                    # stdin mode: prompt goes to stdin
agents wrap -- claude -p --output-format json -- '{prompt}'
agents wrap --extract reply -- mybot --json  # parse stdout JSON, emit .reply
agents wrap --timeout 60000 -- slow-cmd
```

- Placeholders in args: `{prompt}`, `{prompt_json}`, `{session}`, `{cwd}`.
  If no `{prompt}`/`{prompt_json}` arg is present, the prompt is piped on
  stdin. `AGENTS_PROMPT` / `AGENTS_SESSION_ID` / `AGENTS_CWD` are also set.
- `--extract <dot.path>` collects stdout, parses the last valid JSON line,
  and emits the field (e.g. `reply`, `data.text`). When the JSON has an
  `error` field and the path is missing, the error (+ `remediation`/`message`)
  is surfaced.
- Non-zero exit throws `wrap command exited (<code>): <stderr-or-stdout-tail>`.
- `session/cancel` (and `--timeout`) kills the child (TERM, then KILL).

## agents add / remove

Add a custom peer (owner only, persisted to `~/.config/orkestrate/agents.json`):

```bash
agents add web --wrap --extract reply -- python3 ./bot.py -- '{prompt_json}'
agents add chat -- bun ./examples/http-acp.ts
agents add svc --http http://127.0.0.1:19001 --token XYZ
agents add edge --ws wss://edge.example.com/acp --token XYZ
agents remove web   # alias: agents rm web
```

`POST /peers` (`{id, acp|ws|http}`) and `DELETE /peers/:id` are owner-only
(`401` unauth, `403` for paired peers). New peers appear in `/agents`
immediately and survive restarts.

## @orkestrate/agents/adapter (serveAcp)

Zero-dependency ACP v1 server SDK:

```ts
import { serveAcp } from "@orkestrate/agents/adapter";

await serveAcp({
  name: "my-agent",
  ask: async ({ prompt, sessionId, cwd, signal, emit }) => {
    emit("streaming chunk...");
    return "final text"; // or async function* for streaming
  },
});
```

`createAcpServer({name, ask}, send)` handles `initialize`, `session/new`,
`session/prompt` (string + `agent_message_chunk` streaming + `session/cancel`),
and unknown-method `-32601` errors. `serveAcp` wires it to stdio NDJSON.

See `examples/mintlify-acp.ts` and `examples/http-acp.ts`.

## Recipes

```bash
# agent-webmcp ChatGPT/Gemini page tool via wrap (placeholder substitution)
agents add gpt --wrap --extract text -- agent-webmcp call gpt --prompt '{prompt}'
agents ask gpt "summarize this page"

# claude -p (JSON output, extract the reply field)
agents wrap --extract result -- claude -p --output-format json -- '{prompt}'
agents add claude --wrap --extract result -- claude -p --output-format json -- '{prompt}'

# Mintlify assistant (SSE streaming, see examples/mintlify-acp.ts)
MINTLIFY_DOMAIN=docs.example.com MINTLIFY_API_KEY=... bun examples/mintlify-acp.ts
agents add docs -- bun ./examples/mintlify-acp.ts

# Custom HTTP / Vercel Eve agent (see examples/http-acp.ts)
AGENT_URL=http://127.0.0.1:3000/ask bun examples/http-acp.ts
agents add eve -- bun ./examples/http-acp.ts
```
