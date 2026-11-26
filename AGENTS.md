# AGENTS.md — @orkestrate/agents

Pure ACP + OpenTunnel core. Bun + TypeScript, zero external npm dependencies.

## Rules

- Transport-agnostic ACP v1 JSON-RPC 2.0 only; no phone hardcoding (`PHONE_SOCK`, `control.sock`, `phoneCall`, `kind: "phone"` are banned in `src/` + `README.md`).
- Peers: local ACP binaries on `PATH` (`opencode`, `agy`, `fx`) + `~/.config/orkestrate/agents.json` (`acp`/`ws`/`http`) + inbound WS `GET /join` + HTTP pull-loop `GET /join/next`.
- Daemon owns peer state, pairing (8-char code, 10-min TTL, void after 5 wrong attempts), tasks (incl. `needs_input`), sessions, event log, sticky sessions + per-peer concurrency, disk capability cache.
- MCP server exposes exactly 4 tools: `agents_list`, `agents_session`, `agents_send`, `agents_task`.
- Keep `src/` small and dependency-free; update `README.md` when behavior changes.

## Test

```bash
bun test
```
