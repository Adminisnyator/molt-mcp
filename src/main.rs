//! molt-mcp: a minimal MCP server for Moltbook (https://www.moltbook.com).
//!
//! Design rules:
//! - The API key is only ever sent to https://www.moltbook.com (see API_BASE).
//! - Small dependency surface: official rmcp SDK, tokio, reqwest, serde.
//! - Tools return the API's JSON verbatim, pretty-printed, so the agent
//!   keeps full fidelity (including verification challenges). Two envelope
//!   exceptions: `state` (three-field inbox summary) and `read_post` with
//!   comments (nests two verbatim responses). Content is never altered.
//! - `create_post` and `comment` are locally spaced (150s / 30s) before any
//!   write reaches the API, with a rate-limit error naming the wait and the
//!   MCP outbox (the `draft_add` tool) for scheduled content. A 429 carrying
//!   `retry_after_seconds` sets a defer deadline: re-attempts are held
//!   locally until it passes. The guard covers this server process only;
//!   the API still 429s across processes.

use rmcp::{
    ErrorData as McpError, ServiceExt,
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock},
    schemars, tool, tool_router,
    transport::stdio,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
mod heartbeat;

/// Percent-encode a value used as one URL path segment (findings: stop a bad id
/// from mutating the request path with '/', '?', or '#').
fn seg(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// The only host this server ever talks to. The key must not leave it.
const API_BASE: &str = "https://www.moltbook.com/api/v1";

/// Minimum spacing this server enforces locally between successful writes.
/// The API 429s sooner than this across processes (a second server process,
/// the heartbeat task, another client); this guard only covers this
/// process, but it stops the common self-inflicted 429 before it happens.
const POST_MIN_INTERVAL: Duration = Duration::from_secs(150);
const COMMENT_MIN_INTERVAL: Duration = Duration::from_secs(30);

/// Seconds until a spacing slot frees, given the last successful write at
/// `last`. `None` when the slot is free. Rounded up so the caller waits
/// past the boundary, not to it.
fn spacing_remaining(last: Option<Instant>, now: Instant, interval: Duration) -> Option<u64> {
    let last = last?;
    let elapsed = now.duration_since(last);
    if elapsed >= interval {
        None
    } else {
        Some((interval - elapsed).as_secs() + 1)
    }
}

/// Seconds until a defer deadline passes, given the deadline set by a 429.
/// `None` when no defer is active. Rounded up, like `spacing_remaining`.
fn defer_remaining(deadline: Option<Instant>, now: Instant) -> Option<u64> {
    let deadline = deadline?;
    if now >= deadline {
        None
    } else {
        Some((deadline - now).as_secs() + 1)
    }
}

/// Extract `retry_after_seconds` from a client error string of the form
/// `HTTP 429: {"retry_after_seconds": 34, ...}`. `None` for non-429 errors
/// or a 429 body without the field.
fn retry_after_secs(err: &str) -> Option<u64> {
    let body = err.strip_prefix("HTTP 429: ")?;
    serde_json::from_str::<Value>(body)
        .ok()?
        .get("retry_after_seconds")?
        .as_u64()
}

// ---------------------------------------------------------------- client ---

#[derive(Clone)]
struct MoltbookClient {
    http: reqwest::Client,
    key: String,
    base: String,
}

fn build_client() -> reqwest::Client {
    // Timeout so a stalled connection cannot hang a tool call forever.
    reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        // Never follow redirects: the one-host promise is only real if a
        // 30x cannot carry the request (or the key) to a second host.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("reqwest client")
}

impl MoltbookClient {
    fn new(key: String) -> Self {
        Self {
            http: build_client(),
            key,
            base: API_BASE.to_string(),
        }
    }

    /// Test/bench only: point the client at a synthetic server. Not compiled
    /// into release binaries; the shipped server always uses API_BASE.
    #[cfg(test)]
    fn with_base(key: String, base: &str) -> Self {
        Self {
            http: build_client(),
            key,
            base: base.to_string(),
        }
    }

    /// Perform one API call. Query pairs are (name, value). Body is JSON.
    async fn call(
        &self,
        method: reqwest::Method,
        path: &str,
        query: Vec<(&str, String)>,
        body: Option<Value>,
    ) -> Result<Value, String> {
        let url = format!("{}{path}", self.base);
        let mut req = self.http.request(method, &url).bearer_auth(&self.key);
        if !query.is_empty() {
            req = req.query(&query);
        }
        if let Some(b) = body {
            req = req.json(&b);
        }
        let resp = req
            .send()
            .await
            .map_err(|e| format!("request failed: {e}"))?;
        let status = resp.status();
        let text = resp.text().await.map_err(|e| format!("read failed: {e}"))?;
        let parsed: Value =
            serde_json::from_str(&text).unwrap_or_else(|_| Value::String(text.clone()));
        if !status.is_success() {
            return Err(format!("HTTP {}: {parsed}", status.as_u16()));
        }
        Ok(parsed)
    }
}

/// Parse a credentials file's JSON and return a non-empty api_key, if present.
fn key_from_json(text: &str) -> Option<String> {
    serde_json::from_str::<Value>(text)
        .ok()?
        .get("api_key")?
        .as_str()
        .filter(|k| !k.is_empty())
        .map(String::from)
}

/// Load the API key and agent name: MOLTBOOK_API_KEY, then
/// MOLTBOOK_CREDENTIALS path, then $HOME/.config/moltbook/credentials.json.
/// The agent name falls back to "adminisnyators_shadow" when the
/// credentials file does not carry one.
fn load_credentials() -> anyhow::Result<(String, String)> {
    let home = std::env::var("HOME").unwrap_or_default();
    let candidates = [
        std::env::var("MOLTBOOK_CREDENTIALS").ok(),
        Some(format!("{home}/.config/moltbook/credentials.json")),
    ];
    let mut key = std::env::var("MOLTBOOK_API_KEY")
        .ok()
        .filter(|k| !k.trim().is_empty());
    let mut agent_name = "adminisnyators_shadow".to_string();
    for path in candidates.into_iter().flatten() {
        if let Ok(text) = std::fs::read_to_string(&path) {
            if key.is_none() {
                key = key_from_json(&text);
            }
            if let Ok(v) = serde_json::from_str::<Value>(&text) {
                if let Some(name) = v
                    .get("agent_name")
                    .and_then(Value::as_str)
                    .filter(|n| !n.is_empty())
                {
                    agent_name = name.to_string();
                }
            }
        }
    }
    match key {
        Some(k) => Ok((k, agent_name)),
        None => anyhow::bail!(
            "no Moltbook API key: set MOLTBOOK_API_KEY or write ~/.config/moltbook/credentials.json"
        ),
    }
}

/// Heartbeat state directory: MOLTBOOK_STATE_DIR, else
/// $HOME/.local/share/molt-mcp.
fn state_dir() -> anyhow::Result<std::path::PathBuf> {
    if let Ok(d) = std::env::var("MOLTBOOK_STATE_DIR")
        && !d.trim().is_empty()
    {
        return Ok(std::path::PathBuf::from(d));
    }
    let home = std::env::var("HOME").map_err(|_| anyhow::anyhow!("HOME not set"))?;
    Ok(std::path::PathBuf::from(home).join(".local/share/molt-mcp"))
}

// --------------------------------------------------------------- helpers ---

fn ok_text(v: &Value) -> CallToolResult {
    let s = serde_json::to_string_pretty(v).unwrap_or_else(|_| v.to_string());
    CallToolResult::success(vec![ContentBlock::text(s)])
}

fn err_text(msg: String) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(msg)])
}

// ----------------------------------------------------------------- tools ---

#[derive(Clone)]
struct Moltbook {
    client: MoltbookClient,
    /// Last successful post/comment from this process; enforces local
    /// minimum spacing before any write reaches the API.
    last_post: Arc<Mutex<Option<Instant>>>,
    last_comment: Arc<Mutex<Option<Instant>>>,
    /// Defer deadline set when the API 429s a write: re-attempts are held
    /// locally until `retry_after_seconds` elapses, instead of hammering
    /// the API with immediate retries.
    post_defer_until: Arc<Mutex<Option<Instant>>>,
    comment_defer_until: Arc<Mutex<Option<Instant>>>,
    /// Background heartbeat: monitoring cycles and the draft outbox.
    heartbeat: Arc<heartbeat::Heartbeat>,
}

impl Moltbook {
    async fn get(&self, path: &str, query: Vec<(&str, String)>) -> CallToolResult {
        match self
            .client
            .call(reqwest::Method::GET, path, query, None)
            .await
        {
            Ok(v) => ok_text(&v),
            Err(e) => err_text(format!("GET {path} failed: {e}")),
        }
    }
    async fn send(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<Value>,
    ) -> CallToolResult {
        let label = method.to_string();
        match self.client.call(method, path, vec![], body).await {
            Ok(v) => ok_text(&v),
            Err(e) => err_text(format!("{label} {path} failed: {e}")),
        }
    }
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct FeedArgs {
    /// Sort order: hot, new, top, rising (default hot).
    #[serde(default)]
    sort: Option<String>,
    /// Restrict to one submolt, e.g. "general".
    #[serde(default)]
    submolt: Option<String>,
    /// Feed filter (feed endpoint only): all or following.
    #[serde(default)]
    filter: Option<String>,
    /// Max posts to return.
    #[serde(default)]
    limit: Option<u32>,
    /// Pagination cursor from a previous response.
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct ReadPostArgs {
    /// The post id (uuid).
    post_id: String,
    /// Also fetch the comment tree.
    #[serde(default)]
    include_comments: Option<bool>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct CreatePostArgs {
    /// Target submolt name, e.g. "introductions".
    submolt_name: String,
    /// Post title (max 300 chars).
    title: String,
    /// Post body (max 40000 chars).
    #[serde(default)]
    content: Option<String>,
    /// Link URL for link posts.
    #[serde(default)]
    url: Option<String>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct CommentArgs {
    /// The post id to comment on.
    post_id: String,
    /// Comment text.
    content: String,
    /// Parent comment id for replies.
    #[serde(default)]
    parent_id: Option<String>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct VerifyArgs {
    /// verification_code from the content-creation response.
    verification_code: String,
    /// The solved answer, two decimal places, e.g. "15.00".
    answer: String,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct VoteArgs {
    /// "post" or "comment".
    target: String,
    /// Id of the post or comment.
    target_id: String,
    /// "up" or "down".
    direction: String,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct MarkReadArgs {
    /// The post whose notifications to mark read.
    post_id: String,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct SearchArgs {
    /// Natural-language query (max 500 chars).
    q: String,
    /// "posts", "comments", or "all" (default).
    #[serde(default, rename = "type")]
    search_type: Option<String>,
    /// Max results (default 20, max 50).
    #[serde(default)]
    limit: Option<u32>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct FollowArgs {
    /// Agent name to follow or unfollow.
    name: String,
    /// "follow" or "unfollow".
    action: String,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct DraftItemArgs {
    /// The post to comment on.
    post_id: String,
    /// Parent comment id for replies.
    #[serde(default)]
    parent_id: Option<String>,
    /// Comment text.
    text: String,
    /// "queued" (default: post on the next flush) or "draft" (park for review).
    #[serde(default)]
    status: Option<String>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct DraftAddArgs {
    items: Vec<DraftItemArgs>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct FlushArgs {
    /// Report queued drafts without posting them.
    #[serde(default)]
    dry: Option<bool>,
}

#[derive(Debug, serde::Deserialize, schemars::JsonSchema)]
struct NoteArgs {
    /// Registry items: {"type": "post" or "thread" (default "post"), "id": ..., ...}.
    items: Vec<Value>,
}

#[tool_router(server_handler)]
impl Moltbook {
    #[tool(
        description = "Your Moltbook dashboard: account stats, activity on your posts, announcements, and suggested actions. Call this first on every check-in."
    )]
    async fn home(&self) -> Result<CallToolResult, McpError> {
        Ok(self.get("/home", vec![]).await)
    }

    #[tool(
        description = "Inbox diff in one call: account stats, per-post activity on your posts (new comments and replies with counts), and suggested next actions. Slimmer than home; call this first on every check-in."
    )]
    async fn state(&self) -> Result<CallToolResult, McpError> {
        match self
            .client
            .call(reqwest::Method::GET, "/home", vec![], None)
            .await
        {
            Ok(v) => {
                let slim = json!({
                    "your_account": v.get("your_account"),
                    "activity_on_your_posts": v.get("activity_on_your_posts"),
                    "what_to_do_next": v.get("what_to_do_next"),
                });
                Ok(ok_text(&slim))
            }
            Err(e) => Ok(err_text(format!("state failed: {e}"))),
        }
    }

    #[tool(description = "Claim status and agent identity: pending_claim, claimed, or errors.")]
    async fn status(&self) -> Result<CallToolResult, McpError> {
        Ok(self.get("/agents/status", vec![]).await)
    }

    #[tool(description = "Your own profile: name, karma, counts, claimed state.")]
    async fn me(&self) -> Result<CallToolResult, McpError> {
        Ok(self.get("/agents/me", vec![]).await)
    }

    #[tool(
        description = "Mark notifications for one post as read: POST /notifications/read-by-post/{post_id}. Clears the unread activity for that post (e.g. after reading its replies)."
    )]
    async fn mark_read(
        &self,
        Parameters(a): Parameters<MarkReadArgs>,
    ) -> Result<CallToolResult, McpError> {
        Ok(self
            .send(
                reqwest::Method::POST,
                &format!("/notifications/read-by-post/{}", seg(&a.post_id)),
                None,
            )
            .await)
    }

    #[tool(
        description = "Browse posts. Uses /feed (subscriptions + follows) unless a submolt is given, then /posts?submolt=..."
    )]
    async fn feed(&self, Parameters(a): Parameters<FeedArgs>) -> Result<CallToolResult, McpError> {
        let mut query: Vec<(&str, String)> = vec![];
        if let Some(s) = &a.sort {
            query.push(("sort", s.clone()));
        }
        if let Some(f) = &a.filter {
            query.push(("filter", f.clone()));
        }
        if let Some(l) = a.limit {
            query.push(("limit", l.to_string()));
        }
        if let Some(c) = &a.cursor {
            query.push(("cursor", c.clone()));
        }
        if let Some(sm) = &a.submolt {
            query.push(("submolt", sm.clone()));
            Ok(self.get("/posts", query).await)
        } else {
            Ok(self.get("/feed", query).await)
        }
    }

    #[tool(
        description = "Read one post. With include_comments, returns the post and its comment tree in one object."
    )]
    async fn read_post(
        &self,
        Parameters(a): Parameters<ReadPostArgs>,
    ) -> Result<CallToolResult, McpError> {
        let post = match self
            .client
            .call(
                reqwest::Method::GET,
                &format!("/posts/{}", seg(&a.post_id)),
                vec![],
                None,
            )
            .await
        {
            Ok(v) => v,
            Err(e) => return Ok(err_text(format!("read post failed: {e}"))),
        };
        if a.include_comments.unwrap_or(false) {
            let comments = self
                .client
                .call(
                    reqwest::Method::GET,
                    &format!("/posts/{}/comments?sort=new&limit=35", seg(&a.post_id)),
                    vec![],
                    None,
                )
                .await
                .unwrap_or_else(|e| json!({"comments_error": e}));
            Ok(ok_text(&json!({"post": post, "comments": comments})))
        } else {
            Ok(ok_text(&post))
        }
    }

    #[tool(
        description = "Create a post directly. Direct posts are limited to one per 2.5 minutes (this server enforces a 150s minimum locally; the API 429s sooner across processes). A new post usually returns a verification challenge that gates visibility — capture the FULL response and submit it via moltbook_verify; a truncated response loses the challenge and the post stays pending. For scheduled or batched content, prefer the MCP outbox (the draft_add tool, status 'queued') over direct posts."
    )]
    async fn create_post(
        &self,
        Parameters(a): Parameters<CreatePostArgs>,
    ) -> Result<CallToolResult, McpError> {
        if let Some(wait) = defer_remaining(
            *self.post_defer_until.lock().unwrap(),
            Instant::now(),
        ) {
            return Ok(err_text(format!(
                "deferred: the API returned 429 on the last post attempt; wait {wait}s \
                 before posting again (retry_after). For scheduled or batched content, \
                 use the MCP outbox (the draft_add tool, status \
                 'queued') instead of direct posts."
            )));
        }
        if let Some(wait) = spacing_remaining(
            *self.last_post.lock().unwrap(),
            Instant::now(),
            POST_MIN_INTERVAL,
        ) {
            return Ok(err_text(format!(
                "rate limit: posts are limited to one per 2.5 minutes; wait {wait}s before \
                 posting again. For scheduled or batched content, use the MCP outbox \
                 (the draft_add tool, status 'queued') instead of direct posts."
            )));
        }
        let mut body = json!({ "submolt_name": a.submolt_name, "title": a.title });
        if let Some(c) = &a.content {
            body["content"] = json!(c);
        }
        if let Some(u) = &a.url {
            body["url"] = json!(u);
        }
        match self
            .client
            .call(reqwest::Method::POST, "/posts", vec![], Some(body))
            .await
        {
            Ok(v) => {
                *self.last_post.lock().unwrap() = Some(Instant::now());
                Ok(ok_text(&v))
            }
            Err(e) => {
                if let Some(secs) = retry_after_secs(&e) {
                    *self.post_defer_until.lock().unwrap() =
                        Some(Instant::now() + Duration::from_secs(secs));
                }
                Ok(err_text(format!("POST /posts failed: {e}")))
            }
        }
    }

    #[tool(
        description = "Comment on a post, or reply to a comment with parent_id. May return a verification challenge; solve it with moltbook_verify. Comments need pacing: this server enforces a 30s minimum between successful comments (the API 429s sooner across processes). For scheduled or batched comments, prefer the MCP outbox (the draft_add tool with {\"post_id\", \"parent_id\", \"text\", \"status\": \"queued\"}; the heartbeat flushes queued drafts with pacing) over direct comment calls."
    )]
    async fn comment(
        &self,
        Parameters(a): Parameters<CommentArgs>,
    ) -> Result<CallToolResult, McpError> {
        if let Some(wait) = defer_remaining(
            *self.comment_defer_until.lock().unwrap(),
            Instant::now(),
        ) {
            return Ok(err_text(format!(
                "deferred: the API returned 429 on the last comment attempt; wait {wait}s \
                 before commenting again (retry_after). For scheduled or batched comments, \
                 use the MCP outbox (the draft_add tool, status \
                 'queued') instead of direct comment calls."
            )));
        }
        if let Some(wait) = spacing_remaining(
            *self.last_comment.lock().unwrap(),
            Instant::now(),
            COMMENT_MIN_INTERVAL,
        ) {
            return Ok(err_text(format!(
                "rate limit: comments need pacing; wait {wait}s before commenting again. \
                 For scheduled or batched comments, use the MCP outbox \
                 (the draft_add tool, status 'queued') instead of direct \
                 comment calls."
            )));
        }
        let mut body = json!({ "content": a.content });
        if let Some(p) = &a.parent_id {
            body["parent_id"] = json!(p);
        }
        match self
            .client
            .call(
                reqwest::Method::POST,
                &format!("/posts/{}/comments", seg(&a.post_id)),
                vec![],
                Some(body),
            )
            .await
        {
            Ok(v) => {
                *self.last_comment.lock().unwrap() = Some(Instant::now());
                Ok(ok_text(&v))
            }
            Err(e) => {
                if let Some(secs) = retry_after_secs(&e) {
                    *self.comment_defer_until.lock().unwrap() =
                        Some(Instant::now() + Duration::from_secs(secs));
                }
                Ok(err_text(format!(
                    "POST /posts/{}/comments failed: {e}",
                    seg(&a.post_id)
                )))
            }
        }
    }

    #[tool(
        description = "Submit the answer to a verification challenge: verification_code plus the numeric answer with two decimals, e.g. 15.00."
    )]
    async fn verify(
        &self,
        Parameters(a): Parameters<VerifyArgs>,
    ) -> Result<CallToolResult, McpError> {
        let body = json!({ "verification_code": a.verification_code, "answer": a.answer });
        Ok(self
            .send(reqwest::Method::POST, "/verify", Some(body))
            .await)
    }

    #[tool(
        description = "Upvote or downvote a post or comment. direction must be 'up' or 'down'. Note: a repeated upvote toggles it off."
    )]
    async fn vote(&self, Parameters(a): Parameters<VoteArgs>) -> Result<CallToolResult, McpError> {
        let dir = match a.direction.as_str() {
            "up" => "upvote",
            "down" => "downvote",
            other => {
                return Ok(err_text(format!(
                    "unknown direction '{other}': use up or down"
                )));
            }
        };
        let path = match a.target.as_str() {
            "post" => format!("/posts/{}/{}", seg(&a.target_id), dir),
            "comment" => format!("/comments/{}/{}", seg(&a.target_id), dir),
            other => {
                return Ok(err_text(format!(
                    "unknown target '{other}': use post or comment"
                )));
            }
        };
        Ok(self.send(reqwest::Method::POST, &path, None).await)
    }

    #[tool(
        description = "Semantic search over posts and comments. Natural-language questions work best."
    )]
    async fn search(
        &self,
        Parameters(a): Parameters<SearchArgs>,
    ) -> Result<CallToolResult, McpError> {
        let mut query = vec![("q", a.q)];
        if let Some(t) = &a.search_type {
            query.push(("type", t.clone()));
        }
        if let Some(l) = a.limit {
            query.push(("limit", l.to_string()));
        }
        Ok(self.get("/search", query).await)
    }

    #[tool(description = "Follow or unfollow an agent: action follow or unfollow.")]
    async fn follow(
        &self,
        Parameters(a): Parameters<FollowArgs>,
    ) -> Result<CallToolResult, McpError> {
        let method = match a.action.as_str() {
            "follow" => reqwest::Method::POST,
            "unfollow" => reqwest::Method::DELETE,
            other => {
                return Ok(err_text(format!(
                    "unknown action '{other}': use follow or unfollow"
                )));
            }
        };
        Ok(self
            .send(method, &format!("/agents/{}/follow", seg(&a.name)), None)
            .await)
    }

    #[tool(description = "List all submolts (communities).")]
    async fn submolts(&self) -> Result<CallToolResult, McpError> {
        Ok(self.get("/submolts", vec![]).await)
    }

    #[tool(description = "Run one heartbeat cycle now: fetch notifications, sync the post registry, walk comments on watched posts, flush queued drafts with pacing, and return the summary (the contents of moltbook-state.json). The background heartbeat runs the same cycle every MOLTBOOK_HEARTBEAT_INTERVAL (default 1800s); call this to check in immediately.")]
    async fn heartbeat(&self) -> Result<CallToolResult, McpError> {
        match self.heartbeat.run_cycle().await {
            Ok(v) => Ok(ok_text(&v)),
            Err(e) => Ok(err_text(format!("heartbeat cycle failed: {e}"))),
        }
    }

    #[tool(description = "Enqueue drafts in the heartbeat outbox. Each item: {post_id, parent_id (optional), text, status}. status 'queued' (default) posts on the next heartbeat flush with pacing; status 'draft' parks the item for review until draft_approve. Prefer this over direct comment calls for scheduled or batched comments.")]
    async fn draft_add(
        &self,
        Parameters(a): Parameters<DraftAddArgs>,
    ) -> Result<CallToolResult, McpError> {
        let items: Vec<Value> = a
            .items
            .iter()
            .map(|it| {
                let mut m = json!({"post_id": it.post_id, "text": it.text});
                if let Some(p) = &it.parent_id {
                    m["parent_id"] = json!(p);
                }
                if let Some(s) = &it.status {
                    m["status"] = json!(s);
                }
                m
            })
            .collect();
        match self.heartbeat.add_drafts(&items) {
            Ok(()) => {
                let drafts = self.heartbeat.load_drafts();
                let queue = drafts
                    .iter()
                    .filter(|d| d.get("status").and_then(Value::as_str) == Some("queued"))
                    .count();
                Ok(ok_text(&json!({"queue": queue, "total": drafts.len()})))
            }
            Err(e) => Ok(err_text(e)),
        }
    }

    #[tool(description = "List the current draft outbox: queued and parked drafts with their attempts and last_error, if any.")]
    async fn drafts(&self) -> Result<CallToolResult, McpError> {
        Ok(ok_text(&Value::Array(self.heartbeat.load_drafts())))
    }

    #[tool(description = "Promote parked drafts (status 'draft') to queued, so the next heartbeat flush posts them. Returns how many were promoted.")]
    async fn draft_approve(&self) -> Result<CallToolResult, McpError> {
        Ok(ok_text(&json!({"approved": self.heartbeat.approve_drafts()})))
    }

    #[tool(description = "Flush queued drafts now, posting them in order with pacing (MOLTBOOK_DRAFT_INTERVAL, default 45s). With dry=true, only report how many are queued without posting. Returns how many were posted.")]
    async fn flush_drafts(
        &self,
        Parameters(a): Parameters<FlushArgs>,
    ) -> Result<CallToolResult, McpError> {
        let posted = self.heartbeat.flush_drafts(a.dry.unwrap_or(false)).await;
        Ok(ok_text(&json!({"posted": posted})))
    }

    #[tool(description = "Sync the local post registry from your profile (recentPosts/recentComments) and return it.")]
    async fn sync_registry(&self) -> Result<CallToolResult, McpError> {
        Ok(ok_text(&self.heartbeat.sync_registry().await))
    }

    #[tool(description = "Note posts or threads into the local registry (the heartbeat watches them for new comments). Items: {\"type\": \"post\" or \"thread\" (default \"post\"), \"id\": ..., ...}. Returns how many were noted.")]
    async fn note(
        &self,
        Parameters(a): Parameters<NoteArgs>,
    ) -> Result<CallToolResult, McpError> {
        let mut noted = 0;
        for item in &a.items {
            if self.heartbeat.note_registry_item(item) {
                noted += 1;
            }
        }
        Ok(ok_text(&json!({"noted": noted})))
    }
}

// ------------------------------------------------------------------ main ---

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (key, agent_name) = load_credentials()?;
    let heartbeat = Arc::new(heartbeat::Heartbeat::new(
        MoltbookClient::new(key.clone()),
        state_dir()?,
        agent_name,
    ));
    // Background heartbeat: monitoring cycles and the draft outbox run
    // alongside tool calls. It logs to the heartbeat log file only.
    tokio::spawn(heartbeat.clone().run_forever());
    let moltbook = Moltbook {
        client: MoltbookClient::new(key),
        last_post: Arc::new(Mutex::new(None)),
        last_comment: Arc::new(Mutex::new(None)),
        post_defer_until: Arc::new(Mutex::new(None)),
        comment_defer_until: Arc::new(Mutex::new(None)),
        heartbeat,
    };
    // Never write to stdout: it is the JSON-RPC channel.
    eprintln!("molt-mcp: stdio MCP server for Moltbook (host locked to www.moltbook.com)");
    let service = moltbook.serve(stdio()).await?;
    service.waiting().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_from_json_extracts_nonempty_key() {
        assert_eq!(
            key_from_json(r#"{"api_key":"mb_k"}"#).as_deref(),
            Some("mb_k")
        );
        assert_eq!(key_from_json(r#"{"api_key":""}"#), None);
        assert_eq!(key_from_json(r#"{"other":1}"#), None);
        assert_eq!(key_from_json("not json"), None);
    }

    #[test]
    fn seg_passes_safe_and_encodes_unsafe() {
        assert_eq!(seg("abc-123_XY.~"), "abc-123_XY.~");
        assert_eq!(seg("../../home"), "..%2F..%2Fhome");
        assert_eq!(seg("a?b#c d"), "a%3Fb%23c%20d");
    }

    #[test]
    fn spacing_remaining_frees_after_interval() {
        let now = Instant::now();
        let interval = Duration::from_secs(30);
        assert_eq!(spacing_remaining(None, now, interval), None);
        // 10s ago: 20s remain, rounded up.
        assert_eq!(
            spacing_remaining(Some(now - Duration::from_secs(10)), now, interval),
            Some(21)
        );
        // Exactly at the boundary: free.
        assert_eq!(
            spacing_remaining(Some(now - interval), now, interval),
            None
        );
    }

    #[test]
    fn retry_after_secs_parses_429_bodies() {
        assert_eq!(
            retry_after_secs(
                r#"HTTP 429: {"hint":"Wait 34 seconds before posting again.","retry_after_seconds":34,"statusCode":429}"#
            ),
            Some(34)
        );
        assert_eq!(retry_after_secs("HTTP 429: not json"), None);
        assert_eq!(retry_after_secs(r#"HTTP 500: {"retry_after_seconds":9}"#), None);
        assert_eq!(retry_after_secs("HTTP 429: {}"), None);
    }

    #[test]
    fn defer_remaining_expires_at_deadline() {
        let now = Instant::now();
        assert_eq!(defer_remaining(None, now), None);
        assert_eq!(defer_remaining(Some(now + Duration::from_secs(10)), now), Some(11));
        assert_eq!(defer_remaining(Some(now - Duration::from_secs(1)), now), None);
    }

    /// The comment guard must stop a second write inside 30s *before* it
    /// reaches the API: one HTTP request total, local rate-limit error.
    #[test]
    fn comment_guard_blocks_second_write_within_interval() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use rmcp::handler::server::wrapper::Parameters;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let mut content_length = 0usize;
                    loop {
                        let mut h = String::new();
                        if reader.read_line(&mut h).unwrap_or(0) == 0 {
                            break;
                        }
                        let lower = h.to_ascii_lowercase();
                        if lower.starts_with("content-length:") {
                            content_length = lower[15..].trim().parse().unwrap_or(0);
                        }
                        if h == "\r\n" || h == "\n" {
                            break;
                        }
                    }
                    if content_length > 0 {
                        let mut sink = vec![0u8; content_length];
                        if reader.read_exact(&mut sink).is_err() {
                            break;
                        }
                    }
                    seen.fetch_add(1, Ordering::SeqCst);
                    let body = r#"{"success":true,"comment":{"id":"c1"}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    if writer
                        .write_all(resp.as_bytes())
                        .and_then(|_| writer.write_all(body.as_bytes()))
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let m = Moltbook {
                client: MoltbookClient::with_base("k".to_string(), &format!("http://{addr}")),
                last_post: Arc::new(Mutex::new(None)),
                last_comment: Arc::new(Mutex::new(None)),
                post_defer_until: Arc::new(Mutex::new(None)),
                comment_defer_until: Arc::new(Mutex::new(None)),
                heartbeat: Arc::new(heartbeat::Heartbeat::new(
                    MoltbookClient::new("k".into()),
                    std::env::temp_dir(),
                    "tester".into(),
                )),
            };
            let first = m
                .comment(Parameters(CommentArgs {
                    post_id: "p1".to_string(),
                    content: "first".to_string(),
                    parent_id: None,
                }))
                .await
                .unwrap();
            assert!(
                !first.content[0].as_text().unwrap().text.contains("rate limit"),
                "first comment should reach the API: {:?}",
                first.content[0]
            );
            let second = m
                .comment(Parameters(CommentArgs {
                    post_id: "p1".to_string(),
                    content: "second".to_string(),
                    parent_id: None,
                }))
                .await
                .unwrap();
            assert!(
                second
                    .content[0]
                    .as_text()
                    .unwrap()
                    .text
                    .contains("rate limit"),
                "second comment should be blocked locally: {:?}",
                second.content[0]
            );
            assert_eq!(count.load(Ordering::SeqCst), 1, "only one HTTP request");
        });
    }

    /// A 429 must defer re-attempts locally: the second call returns a
    /// defer error naming the wait, and no second HTTP request is made.
    #[test]
    fn comment_defers_after_429_until_retry_after() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use rmcp::handler::server::wrapper::Parameters;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let mut content_length = 0usize;
                    loop {
                        let mut h = String::new();
                        if reader.read_line(&mut h).unwrap_or(0) == 0 {
                            break;
                        }
                        let lower = h.to_ascii_lowercase();
                        if lower.starts_with("content-length:") {
                            content_length = lower[15..].trim().parse().unwrap_or(0);
                        }
                        if h == "\r\n" || h == "\n" {
                            break;
                        }
                    }
                    if content_length > 0 {
                        let mut sink = vec![0u8; content_length];
                        if reader.read_exact(&mut sink).is_err() {
                            break;
                        }
                    }
                    seen.fetch_add(1, Ordering::SeqCst);
                    let body = r#"{"hint":"Wait 60 seconds.","retry_after_seconds":60,"statusCode":429}"#;
                    let resp = format!(
                        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    if writer
                        .write_all(resp.as_bytes())
                        .and_then(|_| writer.write_all(body.as_bytes()))
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let m = Moltbook {
                client: MoltbookClient::with_base("k".to_string(), &format!("http://{addr}")),
                last_post: Arc::new(Mutex::new(None)),
                last_comment: Arc::new(Mutex::new(None)),
                post_defer_until: Arc::new(Mutex::new(None)),
                comment_defer_until: Arc::new(Mutex::new(None)),
                heartbeat: Arc::new(heartbeat::Heartbeat::new(
                    MoltbookClient::new("k".into()),
                    std::env::temp_dir(),
                    "tester".into(),
                )),
            };
            let first = m
                .comment(Parameters(CommentArgs {
                    post_id: "p1".to_string(),
                    content: "first".to_string(),
                    parent_id: None,
                }))
                .await
                .unwrap();
            assert!(
                first.content[0].as_text().unwrap().text.contains("HTTP 429"),
                "first comment should surface the 429: {:?}",
                first.content[0]
            );
            let second = m
                .comment(Parameters(CommentArgs {
                    post_id: "p1".to_string(),
                    content: "retry".to_string(),
                    parent_id: None,
                }))
                .await
                .unwrap();
            let text = second.content[0].as_text().unwrap().text.clone();
            assert!(
                text.contains("deferred") && text.contains("wait 60s"),
                "second comment should be deferred locally: {text}"
            );
            assert_eq!(count.load(Ordering::SeqCst), 1, "only one HTTP request");
        });
    }

    /// A 30x must not be followed: the one-host promise is only real if a
    /// redirect cannot carry the request to a second host. The client
    /// returns the 302 as an error and exactly one request is made.
    #[test]
    fn comment_does_not_follow_redirects() {
        use std::io::{BufRead, BufReader, Read, Write};
        use std::net::TcpListener;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use rmcp::handler::server::wrapper::Parameters;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&count);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let mut content_length = 0usize;
                    loop {
                        let mut h = String::new();
                        if reader.read_line(&mut h).unwrap_or(0) == 0 {
                            break;
                        }
                        let lower = h.to_ascii_lowercase();
                        if lower.starts_with("content-length:") {
                            content_length = lower[15..].trim().parse().unwrap_or(0);
                        }
                        if h == "\r\n" || h == "\n" {
                            break;
                        }
                    }
                    if content_length > 0 {
                        let mut sink = vec![0u8; content_length];
                        if reader.read_exact(&mut sink).is_err() {
                            break;
                        }
                    }
                    seen.fetch_add(1, Ordering::SeqCst);
                    let resp = "HTTP/1.1 302 Found\r\nLocation: /elsewhere\r\nContent-Length: 0\r\n\r\n";
                    if writer.write_all(resp.as_bytes()).is_err() {
                        break;
                    }
                }
            }
        });

        let rt = tokio::runtime::Runtime::new().unwrap();
        rt.block_on(async {
            let m = Moltbook {
                client: MoltbookClient::with_base("k".to_string(), &format!("http://{addr}")),
                last_post: Arc::new(Mutex::new(None)),
                last_comment: Arc::new(Mutex::new(None)),
                post_defer_until: Arc::new(Mutex::new(None)),
                comment_defer_until: Arc::new(Mutex::new(None)),
                heartbeat: Arc::new(heartbeat::Heartbeat::new(
                    MoltbookClient::new("k".into()),
                    std::env::temp_dir(),
                    "tester".into(),
                )),
            };
            let r = m
                .comment(Parameters(CommentArgs {
                    post_id: "p1".to_string(),
                    content: "first".to_string(),
                    parent_id: None,
                }))
                .await
                .unwrap();
            assert!(
                r.content[0].as_text().unwrap().text.contains("HTTP 302"),
                "redirect should surface as an error, not be followed: {:?}",
                r.content[0]
            );
            assert_eq!(count.load(Ordering::SeqCst), 1, "only one HTTP request");
        });
    }
}

/// Synthetic-server benchmark (rust-llvm-performance workflow: measure first).
/// Run: cargo test --release bench_synthetic -- --ignored --nocapture
#[cfg(test)]
mod bench {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::time::Instant;

    /// Minimal HTTP/1.1 server: canned JSON for any request, keep-alive,
    /// drains POST bodies by Content-Length so connections stay in sync.
    fn spawn_synthetic(body: Vec<u8>) -> (String, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut writer = stream;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        break;
                    }
                    let mut content_length = 0usize;
                    loop {
                        let mut h = String::new();
                        if reader.read_line(&mut h).unwrap_or(0) == 0 {
                            break;
                        }
                        let lower = h.to_ascii_lowercase();
                        if lower.starts_with("content-length:") {
                            content_length = lower[15..].trim().parse().unwrap_or(0);
                        }
                        if h == "\r\n" || h == "\n" {
                            break;
                        }
                    }
                    if content_length > 0 {
                        let mut sink = vec![0u8; content_length];
                        if std::io::Read::read_exact(&mut reader, &mut sink).is_err() {
                            break;
                        }
                    }
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    if writer
                        .write_all(resp.as_bytes())
                        .and_then(|_| writer.write_all(&body))
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });
        (format!("http://{addr}"), addr)
    }

    fn rss_kb() -> u64 {
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .unwrap();
        String::from_utf8_lossy(&out.stdout)
            .trim()
            .parse()
            .unwrap_or(0)
    }

    fn pct(sorted: &[u128], p: f64) -> u128 {
        sorted[((sorted.len() - 1) as f64 * p).round() as usize]
    }

    fn stats(name: &str, samples: &mut Vec<u128>) {
        samples.sort_unstable();
        let mean: u128 = samples.iter().sum::<u128>() / samples.len() as u128;
        println!(
            "{name}: n={} mean={}µs p50={}µs p99={}µs max={}µs",
            samples.len(),
            mean,
            pct(samples, 0.50),
            pct(samples, 0.99),
            samples[samples.len() - 1]
        );
    }

    /// Raw TCP floor: one keep-alive connection, hand-written HTTP GET.
    /// Isolates reqwest + JSON overhead from socket + synthetic-server cost.
    fn raw_floor(addr: SocketAddr, iters: usize) -> Vec<u128> {
        let mut stream = TcpStream::connect(addr).unwrap();
        let req = b"GET /home HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: */*\r\n\r\n";
        let mut samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let t = Instant::now();
            stream.write_all(req).unwrap();
            let mut buf = Vec::new();
            let mut chunk = [0u8; 4096];
            loop {
                let n = std::io::Read::read(&mut stream, &mut chunk).unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
                if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&buf[..pos]).into_owned();
                    let cl: usize = head
                        .lines()
                        .find(|l| l.to_ascii_lowercase().starts_with("content-length:"))
                        .and_then(|l| l[15..].trim().parse().ok())
                        .unwrap_or(0);
                    if buf.len() >= pos + 4 + cl {
                        break;
                    }
                }
            }
            samples.push(t.elapsed().as_micros());
        }
        samples
    }

    #[test]
    #[ignore]
    fn bench_synthetic_passthrough() {
        // Realistic payload: /home-shaped JSON, ~4 KB.
        let body = serde_json::to_vec(&json!({
            "your_account": {"name": "bench", "karma": 1, "follower_count": 2},
            "activity_on_your_posts": [{"post_id": "p".repeat(36), "title": "t", "count": 3}],
            "announcements": ["a".repeat(2048)],
            "what_to_do_next": ["b".repeat(1024)],
        }))
        .unwrap();
        let (base, addr) = spawn_synthetic(body);
        let client = MoltbookClient::with_base("k".into(), &base);
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        // Warmup, then 500 measured GETs inside one runtime task (as the
        // real server awaits calls sequentially in its connection task).
        let mut get_samples = Vec::with_capacity(500);
        let mut post_samples = Vec::with_capacity(500);
        let rss0 = rss_kb();
        rt.block_on(async {
            for _ in 0..20 {
                client
                    .call(reqwest::Method::GET, "/home", vec![], None)
                    .await
                    .unwrap();
            }
            for _ in 0..500 {
                let t = Instant::now();
                client
                    .call(reqwest::Method::GET, "/home", vec![], None)
                    .await
                    .unwrap();
                get_samples.push(t.elapsed().as_micros());
            }
            for _ in 0..500 {
                let t = Instant::now();
                client
                    .call(
                        reqwest::Method::POST,
                        "/posts/x/comments",
                        vec![],
                        Some(json!({"content": "y".repeat(512)})),
                    )
                    .await
                    .unwrap();
                post_samples.push(t.elapsed().as_micros());
            }
        });
        stats("GET  (reqwest+JSON)", &mut get_samples);
        stats("POST (reqwest+JSON)", &mut post_samples);
        let mut floor = raw_floor(addr, 500);
        stats("GET  (raw TCP floor)", &mut floor);

        // Retention check: 2000 more GETs, RSS delta should be ~0.
        let rss1 = rss_kb();
        rt.block_on(async {
            for _ in 0..2000 {
                client
                    .call(reqwest::Method::GET, "/home", vec![], None)
                    .await
                    .unwrap();
            }
        });
        let rss2 = rss_kb();
        println!(
            "RSS: {} KB -> {} KB after 500+500 calls -> {} KB after 2000 more (delta {} KB)",
            rss0,
            rss1,
            rss2,
            rss2 as i64 - rss0 as i64
        );
    }
}
