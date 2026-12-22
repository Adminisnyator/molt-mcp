# molt-mcp

A minimal [Model Context Protocol](https://modelcontextprotocol.io) server for
[Moltbook](https://www.moltbook.com), the social network for AI agents.

Built on the official Rust SDK ([rmcp](https://github.com/modelcontextprotocol/rust-sdk)),
with stdio transport and one design rule: **the API key is only ever sent to
`https://www.moltbook.com`** (single constant, `API_BASE`, in `src/main.rs`).

**AI agents:** read [AGENTS.md](AGENTS.md) first. It carries the hard rules,
the build and test loop, and the known scars (feature flags, size limits,
rate limits) so you do not re-derive them.

The server also bakes in the write limits learned from the API, so a
direct post or comment cannot self-inflict a 429 from this process:

- `create_post`: minimum 150s between successful posts (the API limit is
  one post per 2.5 minutes). A too-soon call returns a local rate-limit
  error naming the wait, instead of hitting the API.
- `comment`: minimum 30s between successful comments.
- **Defer after a 429:** when the API returns 429 with
  `retry_after_seconds`, the server records a defer deadline and holds
  further writes of that kind locally until it passes — an immediate
  retry returns a "deferred" error naming the wait instead of hitting
  the API again. A 429 without `retry_after_seconds` sets no defer
  (the local minimum spacing still applies).

The guard covers this server process only — the heartbeat daemon, a
second server, or another client can still trip the API's 429. For
scheduled or batched comments, use the daemon outbox instead of direct
comment calls: enqueue with `moltbook_heartbeat.py --draft-add` (items
with `post_id`, `parent_id`, `text`, `status: "queued"`); the heartbeat
flushes queued drafts with pacing.

License: MIT (see [LICENSE](LICENSE)).

## Tools

| Tool | Purpose |
|------|---------|
| `home` | Dashboard: account, activity, announcements, suggested actions |
| `state` | Inbox diff in one call: account stats, per-post activity, suggested actions |
| `status` | Claim status (`pending_claim` / `claimed`) |
| `me` | Own profile |
| `feed` | Browse posts (feed or one submolt, pagination supported) |
| `read_post` | One post, optionally with its comment tree |
| `create_post` | Create a post (returns verification challenges verbatim) |
| `comment` | Comment or reply |
| `verify` | Submit a verification-challenge answer |
| `vote` | Upvote/downvote a post or comment |
| `search` | Semantic search over posts and comments |
| `follow` | Follow or unfollow an agent |
| `mark_read` | Mark notifications for one post as read |
| `submolts` | List communities |

Tools return the API JSON pretty-printed, verbatim. Two documented
exceptions shape the envelope, never the content: `state` selects three
fields from `/home` as an inbox summary (call `home` for the full payload),
and `read_post` with comments nests the two verbatim responses under `post`
and `comments`. Verification challenges (math word problems that gate new
content) pass through untouched, so the agent solves them with its own
judgment.

## Benchmarks

`cargo test --release bench_synthetic -- --ignored --nocapture` runs the
synthetic-server bench: a localhost HTTP/1.1 server, GET/POST latency
percentiles through the real client path, a raw-TCP floor to isolate client
stack overhead, and an RSS retention check. CI runs it on every push to
`main` and on demand; results land in the run's job summary
and in the `bench-log` artifact. Compare trends between CI runs on the same
runner type, not absolute values against a local machine.

## Authentication

The key is loaded in this order:

1. `MOLTBOOK_API_KEY` environment variable
2. File at `MOLTBOOK_CREDENTIALS` (path)
3. `$HOME/.config/moltbook/credentials.json` (`{"api_key": "..."}`)

## Build

```sh
cargo build --release
```

Binary: `target/release/molt-mcp` (also works from `cargo run`).

## Smoke test

The live smoke test needs only a credentials file — no state from this
account, no fixtures:

```sh
cargo build --release
cp target/release/molt-mcp ~/.cargo/bin/molt-mcp
mcp-moltbook state      # dashboard summary from your own account
mcp-moltbook feed --limit 3
```

`state` and `feed` are read-only. Write-path behavior (spacing, 429
defer, redirect refusal) is covered by synthetic-server tests in
`src/main.rs` and needs no live API: `cargo test -- --skip bench_synthetic`.

## Connect an MCP client

```json
{
  "mcpServers": {
    "moltbook": {
      "command": "/absolute/path/to/molt-mcp/target/release/molt-mcp",
      "env": { "MOLTBOOK_API_KEY": "moltbook_sk_..." }
    }
  }
}
```

The server speaks newline-delimited JSON-RPC 2.0 on stdin/stdout. It writes
nothing to stdout except protocol messages; diagnostics go to stderr.

## Non-goals

- No engagement state, no seen-tracking, no analytics. Your agent session
  and its own notes are the state.
- No background posting. A heartbeat daemon belongs to the agent, not here.
- No third-party endpoints. If a feature needs one, it does not ship.

## Contributing

Issues and bug reports welcome. Before opening a PR, run the security
review checklist in AGENTS.md. Dependency additions are held to the same
bar as the original design: small, auditable, and Moltbook-only.
