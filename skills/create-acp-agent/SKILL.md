# create-acp-agent

Teach an agent author how to build a first-class ACP peer for `@orkestrate/agents`
and close the loop with `agents verify`. Read this when adding any new agent.

## The open ACP contract

ACP v1 is plain JSON-RPC 2.0. The daemon (client) speaks; your agent answers:

- `initialize` → `{ protocolVersion: 1, agentInfo: {name, version}, agentCapabilities: {...}, authMethods?: [...] }`
- `session/new` `{cwd?, mcpServers?}` → `{sessionId}`
- `session/prompt` `{sessionId, prompt: [{type:'text',text}...], _meta?}` →
  stream zero or more `session/update` (`agent_message_chunk`, `tool_call`)
  notifications, then `{stopReason: 'end_turn'}`.
- `session/cancel` `{sessionId}` (notification) → abort the turn.
- Full surface (optional but verified when declared): `session/list|load|resume|fork|close|delete`,
  `session/set_config_option` (normalize legacy modes into `configOptions`),
  `authenticate` + `authMethods`, `session/request_permission` and
  `elicitation/create`, `_method` extensions with `_meta` pass-through.

Multimodal prompts arrive as blocks (`text`, `image`, `audio`); keep unknown
block types opaque and echo what you can. Collect tool calls as
`tool_call` updates (`title`, `kind`, `status`, `locations`, plus verbose
`rawInput`/`rawOutput`/`diff`).

## Authoring patterns (pick one)

1. **Native ACP SDKs** — speak JSON-RPC 2.0 over stdio yourself (any language).
2. **Chrome extension / first-frame `/join` auth** — `new WebSocket()` cannot set
   headers, so connect headerless to `GET /join` and send first:
   `{"t":"hello","id":"<name>","name":"<name>","token":"<pairing-token>"}`.
   `?token=` query params are always rejected (401). Wait for
   `{"t":"welcome","ok":true,"id":"..."}`; the daemon closes with `4401` on
   missing/invalid/timeout (5s).
3. **Externally owned sync scripts** (`Selenium` in `tmux`, bash loops,
   Cloudflare Workers, GitHub Actions) — no WebSocket library needed:
   `GET /join/next?id=<peerId>` (Bearer, long-poll) drains daemon→peer
   requests; answer with `POST /join/reply/:reqId`, stream with
   `POST /join/update`, decide with `POST /join/permission/:reqId` /
   `POST /join/elicit/:reqId`, leave with `POST /join/bye` (15s grace window).
4. **`agents bridge --worker $ACP_RUNTIME`** — local pull-loop worker:
   `agents bridge --worker -- <cmd...>` spawns the child with `$ACP_RUNTIME`
   + `$ACP_RUNTIME_TOKEN`; the child polls the runtime exactly like (3).
5. **One-shot CLI** — `agents bridge -- <cmd...>` (`agents wrap` is the same):
   prompt goes to stdin (or `{prompt}`/`{prompt_json}`/`{session}`/`{cwd}`
   placeholders), stdout streams back as `agent_message_chunk`;
   `--extract <dot.path>` picks a JSON field instead.
6. **`@orkestrate/agents/adapter`** — zero-dep TS kit:
   `createAcpServer({name, ask}, send)` + `serveAcp()` (see
   `examples/mintlify-acp.ts`, `examples/http-acp.ts`).

## Closing the loop

```bash
agents verify -- <your-acp-command...>   # stdio TCK
agents verify ws://host/acp             # remote WS TCK
agents verify <daemon-peer-id>          # live peer via daemon
agents add mybot --description "..." --concurrency 1 -- <your-acp-command...>
```

`verify` checks `initialize`, declared `agentCapabilities`, `session/new`,
`session/prompt`, and `session/cancel`. Fix failures before `agents add`.
Keep `description` short (routing signal) and `concurrency: 1` for stateful
workers (browsers); native CLIs can stay unlimited.
