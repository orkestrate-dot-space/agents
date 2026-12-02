<p align="center">
  <a href="https://github.com/orkestrate-dot-space/agents/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/orkestrate-dot-space/agents/ci.yml?color=000&label=ci" alt="CI status"></a>
  <img src="https://img.shields.io/badge/built%20on-Tenon-000" alt="built on Tenon">
  <img src="https://img.shields.io/badge/bun-%3E%3D1.4-000" alt="Bun >= 1.4">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-000" alt="MIT license"></a>
</p>

# @orkestrate/agents

Zero-config multi-agent router over pure ACP JSON-RPC 2.0 — local CLIs on `PATH` plus WebSocket and HTTP peers, fronted by one daemon, one CLI, and one 4-tool MCP server. Built on [@orkestrate/tenon](https://github.com/orkestrate-dot-space/tenon).

Peers are auto-discovered: local ACP binaries (`opencode`, `agy`, `fx` over stdio), custom peers from `~/.config/orkestrate/agents.json` (ACP-over-WebSocket or plain HTTP `POST /ask`), plus inbound agents behind NAT over WebSocket `GET /join` or the HTTP pull-loop `GET /join/next`. A local daemon on `127.0.0.1:19888` owns peer state, pairing, tasks (incl. `needs_input`), sessions, and the event log. The CLI and the MCP server auto-start it when needed.

| Isolated agent harnesses | With @orkestrate/agents |
| --- | --- |
| One harness, one model, no delegation | Route any prompt to any peer: `agents ask <to> <prompt>` across local, ws, and http agents |
| Hand-rolled fan-out, sticky sessions, retries | Sticky sessions, FIFO queuing, abort, and failover chains via Tenon slots |
| Secrets and tokens scattered per integration | `0o600` owner/peer tokens, paired allowlists, caller scoping, 3-hop loop guard |
| Rewire code to add a backend or store | `swap` a Tenon part live — sqlite persistence, fallback routing, no rewire |

## Quickstart

Requires **Bun >= 1.4**. Zero external npm dependencies.

```sh
bun add -g @orkestrate/agents

agents list                              # honest peer roster (auto-starts daemon)
agents ask opencode "summarize this repo"
agents ask edge "draft the changelog" --no-wait
agents mcp                               # stdio MCP server for any harness
```

Custom peers in `~/.config/orkestrate/agents.json`:

```json
{
  "peers": [
    { "id": "mybot", "acp": { "command": "mybot", "args": ["acp"] } },
    { "id": "edge", "ws": { "url": "wss://edge.example.com/acp", "token": "..." } },
    { "id": "svc", "http": { "url": "http://127.0.0.1:19001", "token": "..." } }
  ]
}
```

Agent onboarding: see `skills/create-acp-agent/SKILL.md`, then close the loop with `agents verify`.

## MCP surface (4 tools)

`agents mcp [--as <caller-id>]` speaks stdio JSON-RPC (`initialize`, `tools/list`, `tools/call`, plus `notifications/cancelled` abort and `notifications/progress` forwarding). Caller identity comes from `initialize` `clientInfo.name` (or `--as`) and seeds the 3-hop loop-guard trace.

- `agents_list` → peer roster (compact; drill in with `{agent, sessions?, refresh?}` for `configOptions`, `authMethods`, live sessions).
- `agents_session` → `{agent, action: new|list|load|resume|fork|close|delete|set_config_option, sessionId?, cwd?, tail?, key?, value?}` (`tail` defaults to 20).
- `agents_send` → start a turn: `{to, prompt, sessionId?, wait?, cwd?, config?, blocks?}` (sync `wait:true` default, async `wait:false` → `{taskId}`); returns text + compact `toolCalls`, or `{status:'needs_input', taskId, pendingInput}`; `{taskId}` alone fetches a finished turn.
- `agents_task` → `{taskId?, taskIds?, wait?: any|all, timeoutMs?, verbose?, respond?, cancel?}` — check one, wait efficiently, answer interactive input, or cancel.

Non-blocking pattern: `agents_send` with `wait:false`, then `agents_task {"taskId": "<id>"}` — or run the sync call inside a background subagent.

## CLI

```
agents pair                              start 10-min pairing, print code + URL
agents link <url> <code> [id]            pair with a daemon, save the peer
agents list                              peer roster with honest status
agents ask <to> <prompt...> [--no-wait] [--session <id>]
agents allow <peerId> <agent...>         let a paired peer ask agents (owner only)
agents deny <peerId> <agent...>          remove agents from a peer's allow list
agents revoke <peerId>                   revoke a paired peer (owner only)
agents bridge [--worker] [--name <n>] [--extract <p>] [--timeout <ms>] -- <cmd...>
agents wrap ...                          alias of bridge (one-shot mode)
agents verify <target> | -- <acp-cmd...> ACP TCK: initialize/capabilities/session/prompt/cancel
agents add <id> --bridge|--wrap [--worker] [--extract <p>] [--timeout <ms>] -- <cmd...>
agents add <id> [--description <d>] [--concurrency <n>] -- <acp-cmd...>
agents add <id> [--description <d>] --http <url> [--token <t>]
agents add <id> [--description <d>] --ws <url> [--token <t>]
agents add <id> --worker -- <cmd...>      add a pull-loop worker peer
agents remove <id> | agents rm <id>      remove a custom peer (owner only)
agents mcp [--as <caller-id>]            stdio MCP server (4 tools)
agents serve [--port 19888] [--expose]   run the daemon (auto-started otherwise)
agents inspect [--json]                  tenon slots (live daemon, else local runtime)
agents eject <slot|part> [--out <f>] [--force]
agents swap <slot|part> --with <file> [--no-persist] --yes
agents share <slot|part> [--out <f>] [--force]
agents trust [dir]                       trust repo layer for Tenon parts
agents part <add|remove|list|enable|disable|verify> ...
agents --version | --help
```

`--expose` (or `AGENTS_EXPOSE=1`) publishes the daemon through OpenTunnel; otherwise the pairing `url` is the local URL.

## Built on @orkestrate/tenon

The daemon runs on Tenon slots (`agents.host` internal plus 6 public slots). Builtins live in `src/parts/` (standalone, zero `../` imports); showcases live in `examples/parts/`. Layers load from `~/.config/orkestrate/agents/parts/` plus trust-gated `<cwd>/.agents/parts/` (`agents trust`).

| Slot | Cardinality | Builtin | Role |
| --- | --- | --- | --- |
| `agents.discovery` | multi | `discovery.path`, `discovery.config` | Find peers: binaries on `PATH` + `agents.json` |
| `agents.transport` | multi | `transport.stdio`, `transport.ws`, `transport.pull`, `transport.http` | Speak ACP: stdio / ws / pull-loop / `POST /ask` |
| `agents.router` | single | `router.direct` | Resolve `to` → peer chain (swap for failover) |
| `agents.policy` | multi | `policy.default` | Gate asks: auth, allowlists, loop guard, limits |
| `agents.tunnel` | single | `tunnel.opentunnel` | Expose daemon publicly or stay loopback |
| `agents.store` | single | `store.memory` | Tasks, events, sessions (swap for persistence) |

Swap in the showcases without touching the core:

- `examples/parts/store-sqlite.ts` (`store.sqlite`, `agents.store`) — real persistence via `bun:sqlite` WAL at `$AGENTS_SQLITE_DB` (or `~/.config/orkestrate/agents/state.db`, `0600`): tasks survive restarts with TTL/count eviction, events capped at 2000, sessions persisted.
- `examples/parts/router-fallback.ts` (`router.fallback`, `agents.router`) — failover chains from `opts.fallbacks` or `AGENTS_FALLBACKS` JSON (e.g. `{"primary":["backup1","backup2"]}`), plus automatic failover appending any healthy peer.

```sh
agents swap agents.store --with examples/parts/store-sqlite.ts --yes
agents swap agents.router --with examples/parts/router-fallback.ts --yes
agents inspect   # verify the live daemon picked them up
```

Mechanic routes are owner-only and loopback: `GET /tenon/inspect`, `POST /tenon/swap`.

## Pairing

On the public daemon `agents pair` prints an 8-char code (40 bits, 10-min TTL, voided after 5 wrong attempts) plus the URL to link against. On the other machine `agents link <url> <code> [id]` registers and saves the peer.

Behind-NAT agents join with a pairing token: `wscat -H "Authorization: Bearer <token>" -c 'wss://host/join'` (first frame `{"t":"hello","id":...,"name":...}`, strict 5s hello timeout, `?token=` rejected with `401`). Headerless clients send the token in the hello frame instead. Library-free workers (tmux/CI/Workers) use the HTTP pull-loop (Bearer auth): `GET /join/next?id=<peerId>` long-polls, `POST /join/reply/:reqId` answers, `POST /join/update` streams `session/update`, `POST /join/permission/:reqId` and `POST /join/elicit/:reqId` block on the caller, `POST /join/bye` leaves. Presence grace is 15s; `GET /acp?agent=<id>` (Bearer) proxies raw ACP frames to a local binary.

## Auth

Every route except `GET /health` and `POST /pair/<code>` requires `Authorization: Bearer <token>` (query-string tokens rejected; constant-time compare; `401` unauth, `403` for paired peers on owner-only routes). First start mints an owner token persisted as `serverToken` in `agents.json` (`0600`, atomic write; `AGENTS_TOKEN` overrides; daemon refuses to start over invalid JSON). `agents link` saves the returned peer token; HTTP peers forward it as Bearer on `/ask`. Paired peers default to allow-nothing and are gated per-agent (`403 {"error":"forbidden: <peer> may not ask <agent>"}`); `agents allow/deny` (owner-only `POST /allow`) update memory + config. Every task records its caller; paired peers see only their own tasks/events/sessions (explicit `sessionId` reuse across callers → `403`). Bodies over 1 MiB → `413`; `prompt` ≤ 200,000 chars; `trace` ≤ 3 hops × 64 chars with inheritance for in-flight turns.

## Bridge

Turn any stdin/stdout CLI into an ACP agent on stdio (`wrap` is the one-shot alias; `--worker` serves the pull-loop instead):

```sh
agents wrap -- echo hello
agents wrap -- claude -p --output-format json -- '{prompt}'
agents wrap --extract reply -- mybot --json
agents add gpt --wrap --extract text -- agent-webmcp call gpt --prompt '{prompt}'
```

Placeholders `{prompt}`, `{prompt_json}`, `{session}`, `{cwd}` (else prompt on stdin; `AGENTS_PROMPT`/`AGENTS_SESSION_ID`/`AGENTS_CWD` set); `--extract <dot.path>` emits the last valid JSON line's field; non-zero exit throws; `session/cancel` and `--timeout` kill the child.

## Verify

ACP TCK against a stdio command, a `ws://` URL, or a live daemon peer — checks `initialize`, declared capabilities, `session/new`, `session/prompt`, `session/cancel`:

```sh
agents verify -- ./my-agent --acp
agents verify ws://edge.example.com/acp
agents verify mybot
```

## Security

`0o600` owner/peer tokens, paired allowlists with caller scoping, 3-hop loop guard, 4-tool-only MCP wall, loopback + owner-only `/tenon/*` mechanic endpoints, and the `.agents/parts/` trust gate. See [SECURITY.md](SECURITY.md) to report vulnerabilities to `support@orkestrate.space`.

## Architecture

```
peers (stdio ACP | ws ACP | http POST /ask | join socket | join pull-loop)
  └─▶ daemon 127.0.0.1:19888 ── Tenon runtime (6 slots + agents.host)
        ├─ tasks / sessions / events (store slot, default memory)
        ├─ pairing + allowlists + caller scoping (policy slot)
        └─ CLI ──▶ HTTP ──▶ daemon ◀── MCP (4 tools: list/session/send/task)
```

| Module | Role |
| --- | --- |
| `src/index.ts` | CLI verbs (`pair/link/list/ask/allow/deny/revoke/add/remove/mcp/serve/inspect/eject/swap/share/trust/part`) |
| `src/daemon.ts` | Daemon: HTTP routes, pairing, tasks, sessions, events, `/join`, `/acp`, `/tenon/*` |
| `src/mcp.ts` | Stdio MCP server: exactly 4 tools + cancel/progress notifications |
| `src/tenon.ts` | Slot defs, builtin app builder, layer-aware runtime boot |
| `src/acp.ts` | ACP client: stdio/ws framing, `session/*` turns, cancel |
| `src/adapter.ts` | `serveAcp` / `createAcpServer`: zero-dep ACP v1 server SDK |
| `src/bridge.ts` / `src/wrap.ts` | Wrap any CLI as an ACP agent (one-shot + `--worker` pull-loop) |
| `src/verify.ts` | ACP TCK runner |
| `src/tunnel.ts` | OpenTunnel expose helper |
| `src/qr.ts` / `src/qrcodegen.ts` | Pairing-URL QR rendering |
| `src/parts/*` | Builtin slot parts (discovery/transport/router/policy/tunnel/store) |

## License

[MIT](LICENSE)
