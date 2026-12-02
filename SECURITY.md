# Security

Report vulnerabilities to support@orkestrate.space. Include what you ran,
what you expected, and what happened; reports are kept confidential.

In scope:

- `0o600` owner/peer tokens (owner `serverToken` and paired peer tokens persisted atomically with mode `0600`; query-string tokens never accepted; constant-time bearer comparison).
- Paired allowlists & caller scoping (paired peers reach only owner-allowed agents; tasks, sessions, and events are caller-scoped — paired peers see only their own).
- 3-hop loop guard (caller trace capped at 3 hops of 64 chars; trace inheritance for paired-peer and owner calls; `trace-depth-exceeded` enforcement).
- 4-tool-only MCP wall (stdio MCP server exposes exactly `agents_list`, `agents_session`, `agents_send`, `agents_task`; no mechanic verbs over MCP).
- Loopback + owner-only `/tenon/*` mechanic endpoints (`GET /tenon/inspect`, `POST /tenon/swap` require the owner bearer token; daemon binds loopback).
- `.agents/parts/` trust gate (repo-layer parts never load without `agents trust`; user layer `~/.config/orkestrate/agents/parts` only).

Out of scope: third-party peer agents and the actions performed by their tools, upstream tunnel/network hosts, and local binaries on `PATH` once added as peers.

There is no bounty program.
