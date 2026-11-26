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
agents bridge [--worker] [--name <n>] [--extract <p>] [--timeout <ms>] -- <cmd...>
agents wrap [--name <n>] [--extract <p>] [--timeout <ms>] -- <cmd...>  # alias of bridge
agents verify <target> | -- <acp-cmd...>
agents add <id> --bridge|--wrap [--worker] [--extract <p>] [--timeout <ms>] -- <cmd...>
agents add <id> [--description <d>] [--concurrency <n>] -- <acp-cmd...>
agents add <id> [--description <d>] --http <url> [--token <t>]
agents add <id> [--description <d>] --ws <url> [--token <t>]
agents add <id> --worker -- <cmd...>
agents remove <id>                       # alias: agents rm <id>
agents mcp [--as <caller-id>]            # stdio MCP server (4 tools)
agents serve [--port 19888] [--expose]   # run the daemon (auto-started otherwise)
agents --version | --help
```

`--expose` (or `AGENTS_EXPOSE=1`) publishes the daemon through OpenTunnel
(`opentunnel`); without it (or when `opentunnel` is not installed) the local
URL is used. The pairing `url` reflects the public URL when exposed.

As an MCP server it exposes exactly 4 tools:

- `agents_list` → peer roster (compact; drill in with `{agent, sessions?, refresh?}`)
- `agents_session` → explicit session management (`new|list|load|resume|fork|close|delete`)
- `agents_send` → start a turn (sync or async; reports `needs_input` when interactive input is required)
- `agents_task` → check/wait (`any|all`) / respond to / cancel tasks
  - `agents_send`: Start `{to, prompt, sessionId?, wait?, cwd?, config?, blocks?}` —
    sync (`wait:true`, default) or async (`wait:false` → `{ taskId }`).
    Returns compact `toolCalls` summaries; `{ status: 'needs_input', taskId,
    pendingInput }` when interactive input (permission/elicitation) is required.
  - `agents_task`: Check `{taskId}` (add `verbose:true` for full
    `rawInput`/`rawOutput`/diffs), wait `{taskIds, wait: 'any'|'all', timeoutMs}`,
    answer `{taskId, respond}`, cancel `{taskId, cancel:true}`.
  - `agents_session`: `{agent, action: new|list|load|resume|fork|close|delete,
    sessionId?, cwd?, tail?}` (`tail` defaults to 20 with `totalMessages`).
  - `agents_list`: default compact roster (`id`, `status`, `description`,
    capability tags); `{agent, sessions?, refresh?}` drills into
    `configOptions`, `authMethods`, and live sessions.

It also speaks `notifications/cancelled` (aborts an in-flight sync
`agents_send`) and forwards `notifications/progress`. Caller identity comes
from the MCP `initialize` `clientInfo.name` (or `--as <id>`) and is forwarded
as the first hop of the 3-hop loop-guard trace.

Non-blocking asks: run `agents_send` with `wait:true` inside a background
subagent, or run it with `wait:false` and then check the task with
`agents_task {"taskId": "<id>"}`.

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

Headerless browsers/extensions (no custom headers) connect without
`Authorization` and prove the token in the first frame instead:
`{"t":"hello","id":"...","name":"...","token":"<pairing-token>"}` (strict 5s
hello timeout; missing/invalid tokens close with `4401`). `?token=` query
params are always rejected with `401`. A paired token binds the socket to the
registered peer id (hello `id` spoofing is ignored).

Library-free workers (Selenium in `tmux`, bash loops, Workers, CI) use the
HTTP pull-loop instead (Bearer auth): `GET /join/next?id=<peerId>`
(long-poll) drains daemon→peer requests; `POST /join/reply/:reqId`,
`POST /join/update`, `POST /join/permission/:reqId`,
`POST /join/elicit/:reqId` answer; `POST /join/bye` leaves (15s grace window
keeps the peer `online`).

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

## Peer description, concurrency & capability cache

Peers may declare `description` (routing signal), `concurrency` (max parallel
turns; default 1 for stateful inbound/pull workers, unlimited for native ACP —
extra turns queue FIFO and honor abort), and `idleTimeoutMs`. `GET /agents`
serves the roster from a disk cache (`~/.config/orkestrate/cache.json` or
`AGENTS_CACHE`) and never cold-spawns binaries; `GET /agents?refresh=1` or
`GET /agents/:id` probes live (`agentInfo`, `agentCapabilities`,
`authMethods`, `configOptions`).

Implicit turns reuse the caller's idle sticky session (`sessionReused: true`)
or auto-open a parallel session while it is busy (`sessionReused: false`); an
explicit busy `sessionId` fails fast with `409 { error: 'session busy',
blockingTaskId }`.

Tasks waiting on interactive input report `status: 'needs_input'` with
`pendingInput`; wake them with `POST /tasks/:id/respond` or wait efficiently
with `POST /tasks/wait { taskIds, wait: 'any'|'all', timeoutMs }`.
`GET /tasks/:id?verbose=1` returns full tool-call detail.

## agents bridge (agents wrap is its alias)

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

## agents verify

ACP TCK against a stdio command, a `ws://` URL, or a live daemon peer:

```bash
agents verify -- ./my-agent --acp
agents verify ws://edge.example.com/acp
agents verify mybot
```

Checks `initialize`, declared `agentCapabilities`, `session/new`,
`session/prompt`, and `session/cancel`. Authors: see
`skills/create-acp-agent/SKILL.md` for the full contract (native SDKs,
`/join` first-frame auth, `/join/next` pull-loop, `agents bridge --worker`,
one-shot CLI, adapter) and close the loop with `agents verify`.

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
