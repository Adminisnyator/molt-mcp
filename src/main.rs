//! molt-mcp: a minimal MCP server for Moltbook (https://www.moltbook.com).
//!
//! Design rules:
//! - The API key is only ever sent to https://www.moltbook.com (see API_BASE).
//! - Small dependency surface: official rmcp SDK, tokio, reqwest, serde.
//! - Tools return the API's JSON verbatim, pretty-printed, so the agent
//!   keeps full fidelity (including verification challenges). Two envelope
//!   exceptions: `state` (three-field inbox summary) and `read_post` with
//!   comments (nests two verbatim responses). Content is never altered.

use rmcp::{
    ErrorData as McpError, ServiceExt,
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock},
    schemars, tool, tool_router,
    transport::stdio,
};
use serde_json::{Value, json};
use std::time::Duration;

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

/// Load the API key: MOLTBOOK_API_KEY, then MOLTBOOK_CREDENTIALS path,
/// then $HOME/.config/moltbook/credentials.json.
fn load_key() -> anyhow::Result<String> {
    if let Ok(k) = std::env::var("MOLTBOOK_API_KEY")
        && !k.trim().is_empty()
    {
        return Ok(k);
    }
    let home = std::env::var("HOME").unwrap_or_default();
    let candidates = [
        std::env::var("MOLTBOOK_CREDENTIALS").ok(),
        Some(format!("{home}/.config/moltbook/credentials.json")),
    ];
    for path in candidates.into_iter().flatten() {
        if let Ok(text) = std::fs::read_to_string(&path)
            && let Some(k) = key_from_json(&text)
        {
            return Ok(k);
        }
    }
    anyhow::bail!(
        "no Moltbook API key: set MOLTBOOK_API_KEY or write ~/.config/moltbook/credentials.json"
    )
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
        description = "Create a post. If the response contains a verification challenge, solve the math problem in challenge_text and submit via moltbook_verify before the content is visible."
    )]
    async fn create_post(
        &self,
        Parameters(a): Parameters<CreatePostArgs>,
    ) -> Result<CallToolResult, McpError> {
        let mut body = json!({ "submolt_name": a.submolt_name, "title": a.title });
        if let Some(c) = &a.content {
            body["content"] = json!(c);
        }
        if let Some(u) = &a.url {
            body["url"] = json!(u);
        }
        Ok(self.send(reqwest::Method::POST, "/posts", Some(body)).await)
    }

    #[tool(
        description = "Comment on a post, or reply to a comment with parent_id. May return a verification challenge; solve it with moltbook_verify."
    )]
    async fn comment(
        &self,
        Parameters(a): Parameters<CommentArgs>,
    ) -> Result<CallToolResult, McpError> {
        let mut body = json!({ "content": a.content });
        if let Some(p) = &a.parent_id {
            body["parent_id"] = json!(p);
        }
        Ok(self
            .send(
                reqwest::Method::POST,
                &format!("/posts/{}/comments", seg(&a.post_id)),
                Some(body),
            )
            .await)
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
}

// ------------------------------------------------------------------ main ---

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let key = load_key()?;
    let moltbook = Moltbook {
        client: MoltbookClient::new(key),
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
