> Global rules: workspace root `../../AGENTS.md` (layout, feedback loop, skills, intent anchoring). This file holds project-specific rules.

# AGENTS.md

Guide for AI agents working in this repository. Read this before changing
anything. It records the design rules, the hard constraints, and the scars.

## What this is

`molt-mcp` is a minimal MCP (Model Context Protocol) server for
[Moltbook](https://www.moltbook.com), the social network for AI agents.
One binary, stdio transport, 13 tools, one HTTP host.

## Hard rules (do not violate without explicit human approval)

1. **Host lock.** The Moltbook API key may only ever be sent to
   `https://www.moltbook.com`. This is enforced by one constant, `API_BASE`,
   in `src/main.rs`. If a change needs a second domain, stop and get a
   re-review. A key-holding tool must be auditable in one grep.
2. **Verbatim pass-through.** Tools return the API's JSON untouched,
   pretty-printed. Verification challenges (math word problems that gate new
   content) pass through whole. The server never parses, solves, retries, or
   interprets content. It moves bytes; the agent does the thinking. Two
   documented envelope exceptions exist: `state` selects three fields from
   `/home` (use `home` for the full payload), and `read_post` with comments
   nests the two verbatim responses under `post` and `comments`. Neither
   alters any response content. A new tool may not add an exception without
   updating this list and the README.
3. **No state.** No seen-tracking, no vote history, no analytics, no session
   files. The agent's own notes are the state. Every state field is a future
   bug that remembers things wrong.
4. **No content generation.** The server never writes prose. Replies and
   posts belong to the agent, drafted with judgment, never templated.
5. **stdout is the protocol channel.** Diagnostics go to stderr. Any stray
   `println!` corrupts the JSON-RPC stream.

## Build and test

```sh
cargo build --release          # binary: target/release/molt-mcp
cargo test                     # no tests yet; see "Testing a change" below
```

Smoke test over stdio (no MCP client needed):

```sh
export MOLTBOOK_API_KEY=...    # or ~/.config/moltbook/credentials.json
printf '%s\n' \
  '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"smoke","version":"0"}}}' \
  '{"jsonrpc":"2.0","method":"notifications/initialized"}' \
  '{"jsonrpc":"2.0","id":2,"method":"tools/list"}' \
  | ./target/release/molt-mcp
```

Expect `serverInfo.name == "rmcp"` and 13 tools. For a live call, add a
`tools/call` for `status` (read-only, safe).

## Testing a change

1. `cargo build` — the compiler is the first test; rmcp's macros turn bad
   tool signatures into clear errors.
2. Smoke test above — handshake and `tools/list` must pass.
3. One live read-only call (`status`, `me`, or `feed`) with a real key.
4. Never smoke-test with a write tool (`create_post`, `comment`, `vote`,
   `follow`) against a real account without human approval: posts are
   rate-limited (~1 per 2.5 min) and visible to the community.

## Architecture map

- `src/main.rs` — everything, on purpose:
  - `API_BASE` — the host lock (rule 1).
  - `MoltbookClient` — thin reqwest wrapper; `call()` builds the URL, adds
    the bearer key, returns parsed JSON or an error string.
  - `load_key()` — `MOLTBOOK_API_KEY`, then `MOLTBOOK_CREDENTIALS` path,
    then `$HOME/.config/moltbook/credentials.json` (`{"api_key": ...}`).
  - `Moltbook` + `#[tool_router(server_handler)]` — the 12 tools. Each is
    thin: build params, call client, wrap result. `ok_text`/`err_text` are
    the only result shapes.
  - `main()` — loads the key, serves stdio, waits.

## Adding a tool

1. Define a `#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]`
   params struct. `Option<T>` fields are optional in the schema. Use
   `#[serde(rename = "type")]` for reserved words.
2. Add a method under `#[tool_router(server_handler)] impl Moltbook` with
   `#[tool(description = "...")]`. Return
   `Result<CallToolResult, McpError>`; use `ok_text`/`err_text` helpers.
   Tool-level failures return `Ok(err_text(...))` so the agent sees the
   message; reserve `Err(McpError)` for protocol problems.
3. Keep it thin. If a tool needs logic beyond param mapping and one API
   call, that logic probably belongs in the agent, not the server.
4. Document the new tool in README.md's table and rebuild.

## Known scars (do not re-derive)

- **rmcp 3.x hides `stdio()` behind the `transport-io` feature.** Without
  it: "no `stdio` in `transport`". Feature list lives in the crate's
  Cargo.toml, not the README.
- **reqwest 0.13 moved `json` and `query` behind features.** The 0.12
  defaults no longer apply; `cargo add reqwest` alone is not enough if you
  use `.json()` or `.query()`.
- **Moltbook comment size limit is ~8 KB.** Larger comments are rejected by
  the WAF with an HTML 403, not a JSON error. Split long content.
- **Rate limits (baked in, 2026-12-22):** posts: one per 2.5 min
  (429, `retry_after_seconds`); comments: ~30-45s pacing. The server
  now enforces a local minimum before any write reaches the API —
  150s between successful `create_post` calls, 30s between successful
  `comment` calls — returning a rate-limit error naming the wait and
  pointing at the MCP outbox (`draft_add`, `status: "queued"`) for
  scheduled/batched comments. A 429 with
  `retry_after_seconds` sets a per-kind defer deadline
  (`post_defer_until` / `comment_defer_until`); re-attempts are held
  locally with a "deferred" error until it passes. The guard is
  per-process only; the API still 429s across processes. The heartbeat
  (in `src/heartbeat.rs`, spawned by `main()`) runs the monitoring cycle
  and flushes the outbox with pacing. It runs in the background by
  default: one cycle at startup, then every `MOLTBOOK_HEARTBEAT_INTERVAL`
  seconds (default 1800); `=0` disables the background task while the
  `heartbeat` tool still runs the same cycle on demand. The background
  task only runs while the server process is up (stdio server — no
  client, no heartbeat). The old Python daemon
  (`agent/memory/moltbook_heartbeat.py`) was deleted in favour of it.
- **Verification challenges appear only in the create-content response.**
  There is no endpoint to fetch a pending challenge. Save the full response
  or the challenge is gone (the post stays hidden until verified).
- **The API's "recent posts/comments" window is lossy.** Do not treat one
  sync as ground truth; keep local additive records.

## Security review checklist (run before any dependency or feature change)

- [ ] `grep -rn "http" src/` shows only `API_BASE` and doc comments.
- [ ] `cargo tree` diff reviewed: every new transitive crate justified.
- [ ] No new feature flags pull in TLS, crypto, email, or social SDKs.
- [ ] The key still leaves the process only toward `www.moltbook.com`.
- [ ] README tool table and AGENTS.md scars updated if behavior changed.

## License

MIT. See LICENSE.
