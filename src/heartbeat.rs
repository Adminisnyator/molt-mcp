//! Heartbeat: background monitoring and the draft outbox, owned by the MCP
//! server.
//!
//! The server runs one cycle every `MOLTBOOK_HEARTBEAT_INTERVAL` (default
//! 1800s) from a background task: it fetches notifications, syncs the local
//! post registry, walks comments on watched posts, flushes queued drafts
//! with pacing, and writes a one-file summary (`moltbook-state.json`) so any
//! session can read what happened since last time. The same operations are
//! exposed as MCP tools (`heartbeat`, `draft_add`, `drafts`, `flush_drafts`,
//! `sync_registry`, `note`, `draft_approve`) so an agent can drive the
//! outbox on demand.
//!
//! State lives in `MOLTBOOK_STATE_DIR` (default `$HOME/.local/share/molt-mcp`):
//! `moltbook-heartbeat.log`, `moltbook-heartbeat-seen.json`,
//! `heartbeat-state.json`, `moltbook-posts.json`, `moltbook-drafts.json`,
//! `moltbook-state.json`, plus `.moltbook-flush.lock` during a flush.
//! Flush pacing: `MOLTBOOK_DRAFT_INTERVAL` (default 45s) between successful
//! posts, `MOLTBOOK_DRAFT_STALE_HOURS` (default 24) for the stale-queue flag.
//! A 429 on flush defers re-attempts by `retry_after_seconds` (default 60s).

use serde_json::{Map, Value, json};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{MoltbookClient, retry_after_secs, seg};

pub struct HeartbeatConfig {
    pub interval: Duration,
    pub draft_interval: Duration,
    pub stale_hours: f64,
    pub confirm_grace_secs: u64,
}

impl Default for HeartbeatConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(env_u64("MOLTBOOK_HEARTBEAT_INTERVAL", 1800)),
            draft_interval: Duration::from_secs(env_u64("MOLTBOOK_DRAFT_INTERVAL", 45)),
            stale_hours: env_f64("MOLTBOOK_DRAFT_STALE_HOURS", 24.0),
            confirm_grace_secs: 60,
        }
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(default)
}

fn env_f64(name: &str, default: f64) -> f64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<f64>().ok())
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(default)
}

pub struct Heartbeat {
    client: MoltbookClient,
    dir: PathBuf,
    agent_name: String,
    cfg: HeartbeatConfig,
}

impl Heartbeat {
    pub fn new(client: MoltbookClient, dir: PathBuf, agent_name: String) -> Self {
        Self {
            client,
            dir,
            agent_name,
            cfg: HeartbeatConfig::default(),
        }
    }

    #[cfg(test)]
    pub fn with_config(
        client: MoltbookClient,
        dir: PathBuf,
        agent_name: String,
        cfg: HeartbeatConfig,
    ) -> Self {
        Self {
            client,
            dir,
            agent_name,
            cfg,
        }
    }

    fn log_file(&self) -> PathBuf {
        self.dir.join("moltbook-heartbeat.log")
    }
    fn seen_file(&self) -> PathBuf {
        self.dir.join("moltbook-heartbeat-seen.json")
    }
    fn state_file(&self) -> PathBuf {
        self.dir.join("heartbeat-state.json")
    }
    fn reg_file(&self) -> PathBuf {
        self.dir.join("moltbook-posts.json")
    }
    fn drafts_file(&self) -> PathBuf {
        self.dir.join("moltbook-drafts.json")
    }
    fn summary_file(&self) -> PathBuf {
        self.dir.join("moltbook-state.json")
    }
    fn lock_file(&self) -> PathBuf {
        self.dir.join(".moltbook-flush.lock")
    }

    fn log(&self, msg: &str) {
        if let Err(e) = std::fs::create_dir_all(&self.dir) {
            eprintln!("heartbeat: cannot create state dir: {e}");
            return;
        }
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_file())
        {
            use std::io::Write as _;
            let _ = writeln!(f, "[{}] {msg}", now_rfc3339());
        }
    }

    fn load_json(path: &Path, default: Value) -> Value {
        match std::fs::read_to_string(path) {
            Ok(text) => serde_json::from_str(&text).unwrap_or(default),
            Err(_) => default,
        }
    }

    fn save_json(path: &Path, value: &Value) -> std::io::Result<()> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_string_pretty(value)?)?;
        std::fs::rename(&tmp, path)
    }

    /// API call returning the parsed JSON, or an error dict
    /// `{"_error": code, "_body": body_text, "_raw": full_error_string}`.
    async fn api(
        &self,
        method: reqwest::Method,
        path: &str,
        query: Vec<(&str, String)>,
        body: Option<Value>,
    ) -> Value {
        match self.client.call(method, path, query, body).await {
            Ok(v) => v,
            Err(e) => {
                let (code, body_text) = match e.strip_prefix("HTTP ") {
                    Some(rest) => match rest.split_once(": ") {
                        Some((code, body)) => (
                            code.parse::<u16>().unwrap_or(0),
                            body.to_string(),
                        ),
                        None => (0, e.clone()),
                    },
                    None => (0, e.clone()),
                };
                json!({"_error": code, "_body": body_text, "_raw": e})
            }
        }
    }
}

// ---------- time helpers ----------

pub fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = y_adj - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

pub fn format_rfc3339(unix: i64) -> String {
    let days = unix.div_euclid(86400);
    let secs = unix.rem_euclid(86400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}+00:00",
        y,
        m,
        d,
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}

pub fn now_rfc3339() -> String {
    format_rfc3339(now_unix())
}

/// Parse an ISO-8601 timestamp to unix seconds. Accepts a fractional
/// second part and a `Z` or `+-HH:MM` offset.
pub fn parse_ts(s: &str) -> Option<i64> {
    let bytes = s.as_bytes();
    if bytes.len() < 19 {
        return None;
    }
    let year: i64 = s.get(0..4)?.parse().ok()?;
    let month: i64 = s.get(5..7)?.parse().ok()?;
    let day: i64 = s.get(8..10)?.parse().ok()?;
    if s.get(10..11)? != "T" {
        return None;
    }
    let hour: i64 = s.get(11..13)?.parse().ok()?;
    let min: i64 = s.get(14..16)?.parse().ok()?;
    let sec: i64 = s.get(17..19)?.parse().ok()?;
    let mut rest = &s[19..];
    if rest.starts_with('.') {
        let end = rest.find(['Z', '+', '-'])?;
        rest = &rest[end..];
    }
    let offset_secs = if rest == "Z" || rest.is_empty() {
        0
    } else {
        let sign: i64 = if rest.starts_with('-') { -1 } else { 1 };
        let oh: i64 = rest.get(1..3)?.parse().ok()?;
        let om: i64 = rest.get(4..6)?.parse().ok()?;
        sign * (oh * 3600 + om * 60)
    };
    let days = days_from_civil(year, month, day);
    Some(days * 86400 + hour * 3600 + min * 60 + sec - offset_secs)
}

fn age_hours(draft: &Value) -> f64 {
    match draft.get("created").and_then(Value::as_str) {
        Some(created) => match parse_ts(created) {
            Some(ts) => (now_unix() - ts) as f64 / 3600.0,
            None => 0.0,
        },
        None => 0.0,
    }
}

// ---------- registry ----------

/// Merge `item` into the bucket of `reg` named by `bucket`, keyed by id.
/// Null fields never overwrite a stored value.
fn upsert(reg: &mut Value, bucket: &str, item: &Value) {
    let Some(obj) = reg.as_object_mut() else {
        return;
    };
    let entry = obj
        .entry(bucket.to_string())
        .or_insert_with(|| json!([]));
    let Some(arr) = entry.as_array_mut() else {
        return;
    };
    let Some(id) = item.get("id").and_then(Value::as_str) else {
        return;
    };
    if let Some(existing) = arr.iter_mut().find(|e| {
        e.get("id").and_then(Value::as_str) == Some(id)
    }) {
        if let (Some(eo), Some(io)) = (existing.as_object_mut(), item.as_object()) {
            for (k, v) in io {
                if !v.is_null() {
                    eo.insert(k.clone(), v.clone());
                }
            }
        }
    } else {
        arr.push(item.clone());
    }
}

impl Heartbeat {
    fn save_seen(&self, seen: &Value) -> bool {
        let path = self.seen_file();
        let prev = Self::load_json(&path, json!({}));
        let prev_len = prev
            .get("comments")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        let new_len = seen
            .get("comments")
            .and_then(Value::as_array)
            .map_or(0, Vec::len);
        if new_len < prev_len && new_len < 500 {
            self.log(&format!(
                "seen guard: refusing to shrink comments {prev_len} -> {new_len}"
            ));
            return false;
        }
        Self::save_json(&path, seen).is_ok()
    }

    pub fn note_registry_item(&self, item: &Value) -> bool {
        let Some(id) = item.get("id").and_then(Value::as_str) else {
            return false;
        };
        let mut reg = Self::load_json(&self.reg_file(), json!({"posts": [], "threads": []}));
        let mut clean = Map::new();
        for (k, v) in item.as_object().cloned().unwrap_or_default() {
            if k != "type" {
                clean.insert(k, v);
            }
        }
        let bucket = match item.get("type").and_then(Value::as_str) {
            Some("thread") => "threads",
            _ => "posts",
        };
        upsert(&mut reg, bucket, &Value::Object(clean));
        if Self::save_json(&self.reg_file(), &reg).is_ok() {
            self.log(&format!("noted: {} {}", bucket, &id[..id.len().min(8)]));
            true
        } else {
            false
        }
    }

    pub async fn sync_registry(&self) -> Value {
        let mut reg = Self::load_json(&self.reg_file(), json!({"posts": [], "threads": []}));
        let mut count = 0usize;
        let profile = self
            .api(
                reqwest::Method::GET,
                "/agents/profile",
                vec![("name", self.agent_name.clone())],
                None,
            )
            .await;
        if profile.get("_error").is_some() {
            self.log(&format!(
                "sync_registry: profile error: {}",
                profile.get("_body").and_then(Value::as_str).unwrap_or("")
            ));
            return reg;
        }
        for key in ["recentPosts", "recentComments"] {
            if let Some(items) = profile.get(key).and_then(Value::as_array) {
                for item in items {
                    let mut item = item.clone();
                    if let Some(obj) = item.as_object_mut() {
                        obj.remove("comments");
                        obj.remove("type");
                    }
                    upsert(&mut reg, "posts", &item);
                    count += 1;
                }
            }
        }
        if let Some(items) = profile.get("recentPosts").and_then(Value::as_array) {
            for item in items {
                if let Some(obj) = item.as_object() {
                    if let (Some(post_id), Some(author)) = (
                        obj.get("post_id").and_then(Value::as_str),
                        obj.get("author").and_then(Value::as_str),
                    ) {
                        if author == self.agent_name {
                            upsert(
                                &mut reg,
                                "posts",
                                &json!({"id": post_id, "author": author}),
                            );
                            count += 1;
                        }
                    }
                }
            }
        }
        if Self::save_json(&self.reg_file(), &reg).is_ok() {
            self.log(&format!("sync_registry: noted {count} registry items"));
        }
        reg
    }
}

// ---------- comment walk ----------

impl Heartbeat {
    fn note_comment(
        &self,
        pid: &str,
        cid: &str,
        seen: &mut Value,
        author: &str,
        text: &str,
        under_mine: bool,
    ) {
        let Some(arr) = seen.get_mut("comments").and_then(Value::as_array_mut) else {
            return;
        };
        if arr.iter().any(|c| c.as_str() == Some(cid)) {
            return;
        }
        arr.push(json!(cid));
        let label = if under_mine { "REPLY" } else { "COMMENT" };
        let preview: String = text.trim().replace('\n', " ").chars().take(80).collect();
        self.log(&format!("{label} on {pid} by {author}: '{preview}'"));
    }

    fn walk_comments(
        &self,
        coms: &[Value],
        pid: &str,
        under_mine: bool,
        seen: &mut Value,
        agent_name: &str,
    ) -> usize {
        let mut n = 0usize;
        for c in coms {
            let author = c
                .get("author")
                .and_then(|a| a.get("name"))
                .and_then(Value::as_str)
                .unwrap_or("");
            let mine = author == agent_name;
            let text = c.get("content").and_then(Value::as_str).unwrap_or("");
            let cid = c.get("id").and_then(Value::as_str).unwrap_or("");
            if !mine {
                let before = seen
                    .get("comments")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len);
                self.note_comment(pid, cid, seen, author, text, under_mine);
                if seen
                    .get("comments")
                    .and_then(Value::as_array)
                    .map_or(0, Vec::len)
                    > before
                {
                    n += 1;
                }
            }
            if let Some(replies) = c.get("replies").and_then(Value::as_array) {
                n += self.walk_comments(replies, pid, under_mine || mine, seen, agent_name);
            }
        }
        n
    }
}

// ---------- draft outbox ----------

impl Heartbeat {
    pub fn load_drafts(&self) -> Vec<Value> {
        match Self::load_json(&self.drafts_file(), json!([])) {
            Value::Array(arr) => arr,
            _ => vec![],
        }
    }

    fn save_drafts(&self, drafts: &[Value]) -> bool {
        Self::save_json(&self.drafts_file(), &Value::Array(drafts.to_vec())).is_ok()
    }

    pub fn add_drafts(&self, items: &[Value]) -> Result<(), String> {
        let mut drafts = self.load_drafts();
        for item in items {
            let post_id = item.get("post_id").and_then(Value::as_str).unwrap_or("");
            let text = item.get("text").and_then(Value::as_str).unwrap_or("");
            if post_id.is_empty() || text.is_empty() {
                return Err("draft items require a non-empty post_id and text".into());
            }
            let status = item
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("queued");
            if status != "queued" && status != "draft" {
                return Err(format!("draft status must be 'queued' or 'draft', got '{status}'"));
            }
            drafts.push(json!({
                "id": format!("d{}-{}", drafts.len() + 1, now_unix()),
                "post_id": post_id,
                "parent_id": item.get("parent_id").cloned().unwrap_or(Value::Null),
                "text": text,
                "status": status,
                "attempts": 0,
                "created": now_rfc3339(),
            }));
        }
        if self.save_drafts(&drafts) {
            Ok(())
        } else {
            Err("failed to save drafts file".into())
        }
    }

    pub fn approve_drafts(&self) -> usize {
        let mut drafts = self.load_drafts();
        let mut n = 0usize;
        for d in &mut drafts {
            if d.get("status").and_then(Value::as_str) == Some("draft") {
                if let Some(obj) = d.as_object_mut() {
                    obj.insert("status".into(), json!("queued"));
                    obj.insert("approved_at".into(), json!(now_rfc3339()));
                }
                n += 1;
            }
        }
        if n > 0 {
            self.save_drafts(&drafts);
        }
        n
    }

    fn take_flush_lock(&self) -> bool {
        if let Some(parent) = self.lock_file().parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.lock_file())
        {
            Ok(mut f) => {
                use std::io::Write as _;
                let _ = writeln!(f, "{}", std::process::id());
                true
            }
            Err(_) => {
                // Held by another flush: steal only if the lock is stale.
                let stale = std::fs::metadata(self.lock_file())
                    .and_then(|m| m.modified())
                    .ok()
                    .and_then(|t| t.elapsed().ok())
                    .map(|age| age > Duration::from_secs(600))
                    .unwrap_or(false);
                if stale {
                    let _ = std::fs::remove_file(self.lock_file());
                    self.take_flush_lock()
                } else {
                    false
                }
            }
        }
    }

    fn release_flush_lock(&self) {
        let _ = std::fs::remove_file(self.lock_file());
    }

    /// Confirm a just-posted comment actually landed, by re-reading the
    /// post's comments. Only a comment whose createdAt is not older than
    /// `attempt_start - confirm_grace_secs` counts as the one we posted;
    /// older sightings are pre-existing comments, not confirmation.
    async fn confirm_posted(
        &self,
        post_id: &str,
        comment_id: Option<&str>,
        attempt_start_unix: i64,
    ) -> Option<Value> {
        let r = self
            .api(
                reqwest::Method::GET,
                &format!("/posts/{}/comments?sort=new&limit=35", seg(post_id)),
                vec![],
                None,
            )
            .await;
        let Some(coms) = r.get("comments").and_then(Value::as_array) else {
            return None;
        };
        let cutoff = attempt_start_unix - self.cfg.confirm_grace_secs as i64;
        Self::find_confirmed(coms, comment_id, cutoff)
    }

    fn find_confirmed(coms: &[Value], comment_id: Option<&str>, cutoff: i64) -> Option<Value> {
        for c in coms {
            let created_unix = c
                .get("created_at")
                .and_then(Value::as_str)
                .and_then(parse_ts)
                .unwrap_or(0);
            if created_unix >= cutoff
                && comment_id.is_none_or(|id| c.get("id").and_then(Value::as_str) == Some(id))
            {
                return Some(c.clone());
            }
            if let Some(replies) = c.get("replies").and_then(Value::as_array) {
                if let Some(found) = Self::find_confirmed(replies, comment_id, cutoff) {
                    return Some(found);
                }
            }
        }
        None
    }

    /// Post queued drafts in order with pacing. A 429 defers re-attempts by
    /// `retry_after_seconds` (default 60s). A draft whose post returns
    /// success but cannot be confirmed on re-read is parked for review.
    pub async fn flush_drafts(&self, dry: bool) -> usize {
        let mut drafts = self.load_drafts();
        let pending: Vec<usize> = drafts
            .iter()
            .enumerate()
            .filter(|(_, d)| d.get("status").and_then(Value::as_str) == Some("queued"))
            .map(|(i, _)| i)
            .collect();
        if pending.is_empty() {
            return 0;
        }
        if dry {
            self.log(&format!(
                "flush dry-run: {} queued drafts, not posting",
                pending.len()
            ));
            return 0;
        }
        if !self.take_flush_lock() {
            self.log("flush skipped: another flush holds the lock");
            return 0;
        }
        let mut posted = 0usize;
        for idx in pending.iter().copied() {
            let attempt_start = now_unix();
            let item = drafts[idx].clone();
            let post_id = item.get("post_id").and_then(Value::as_str).unwrap_or("");
            let text = item.get("text").and_then(Value::as_str).unwrap_or("");
            let mut body = json!({"content": text});
            if let Some(parent_id) = item.get("parent_id").and_then(Value::as_str) {
                if !parent_id.is_empty() {
                    body["parent_id"] = json!(parent_id);
                }
            }
            let r = self
                .api(
                    reqwest::Method::POST,
                    &format!("/posts/{}/comments", seg(post_id)),
                    vec![],
                    Some(body),
                )
                .await;
            if r.get("success") == Some(&json!(true)) {
                let comment_id = r
                    .get("comment")
                    .and_then(|c| c.get("id"))
                    .and_then(Value::as_str);
                let confirmed = self.confirm_posted(post_id, comment_id, attempt_start).await;
                if let Some(obj) = drafts[idx].as_object_mut() {
                    obj.insert("attempts".into(), json!(obj["attempts"].as_u64().unwrap_or(0) + 1));
                    obj.insert("last_attempt".into(), json!(now_rfc3339()));
                    if let Some(c) = &confirmed {
                        obj.insert("posted_comment_id".into(), c["id"].clone());
                        obj.insert("posted_at".into(), json!(now_rfc3339()));
                        obj.insert("status".into(), json!("posted"));
                        obj.insert("verified".into(), json!(true));
                        self.log(&format!(
                            "posted draft {} to {post_id}: verified=true",
                            obj["id"].as_str().unwrap_or("?")
                        ));
                        posted += 1;
                    } else {
                        obj.insert("status".into(), json!("draft"));
                        obj.insert("verify_error".into(), json!(
                            "post returned success but re-read found no matching comment"
                        ));
                        self.log(&format!(
                            "draft {} to {post_id}: posted but not confirmed; parked as draft",
                            obj["id"].as_str().unwrap_or("?")
                        ));
                    }
                }
                self.save_drafts(&drafts);
                if posted > 0 && idx + 1 < pending.len() {
                    tokio::time::sleep(self.cfg.draft_interval).await;
                }
            } else {
                let err_code = r.get("_error").cloned().unwrap_or(json!(0));
                let errbody = r.get("_body").and_then(Value::as_str).unwrap_or("");
                let last_error: String =
                    format!("{err_code} {errbody}").chars().take(2000).collect();
                if let Some(obj) = drafts[idx].as_object_mut() {
                    obj.insert("attempts".into(), json!(obj["attempts"].as_u64().unwrap_or(0) + 1));
                    obj.insert("last_attempt".into(), json!(now_rfc3339()));
                    obj.insert("last_error".into(), json!(last_error));
                }
                let is_429 = err_code == json!(429) || errbody.contains("429");
                if is_429 {
                    let wait = retry_after_secs(r.get("_raw").and_then(Value::as_str).unwrap_or(""))
                        .unwrap_or(60);
                    self.log(&format!(
                        "flush 429 on draft {}: deferring {wait}s",
                        drafts[idx]["id"].as_str().unwrap_or("?")
                    ));
                    self.save_drafts(&drafts);
                    self.release_flush_lock();
                    return posted;
                }
                self.log(&format!(
                    "flush failed draft {}: {err_code} {errbody:.200}",
                    drafts[idx]["id"].as_str().unwrap_or("?")
                ));
                self.save_drafts(&drafts);
            }
        }
        self.release_flush_lock();
        posted
    }
}

// ---------- heartbeat cycle ----------

impl Heartbeat {
    pub async fn run_cycle(&self) -> Result<Value, String> {
        let mut seen = Self::load_json(
            &self.seen_file(),
            json!({"comments": [], "notifications": []}),
        );
        if !seen.is_object() {
            seen = json!({"comments": [], "notifications": []});
        }
        if !seen.get("comments").is_some_and(Value::is_array) {
            seen["comments"] = json!([]);
        }
        if !seen.get("notifications").is_some_and(Value::is_array) {
            seen["notifications"] = json!([]);
        }
        let mut changed = false;
        let mut events = 0usize;

        // 1. Notifications: new followers, comments, DM requests.
        let n = self
            .api(reqwest::Method::GET, "/notifications", vec![], None)
            .await;
        if n.get("_error").is_some() {
            self.log(&format!(
                "notifications error: {} {}",
                n.get("_error").and_then(Value::as_u64).unwrap_or(0),
                n.get("_body").and_then(Value::as_str).unwrap_or("")
            ));
        } else if let Some(items) = n.get("notifications").and_then(Value::as_array) {
            for item in items {
                let nid = item.get("id").and_then(Value::as_str);
                if let Some(nid) = nid {
                    if !seen["notifications"]
                        .as_array()
                        .is_some_and(|arr| arr.iter().any(|x| x.as_str() == Some(nid)))
                    {
                        seen["notifications"]
                            .as_array_mut()
                            .unwrap()
                            .push(json!(nid));
                        changed = true;
                        events += 1;
                        self.log(&format!(
                            "NOTIFY {}: {}",
                            item.get("type").and_then(Value::as_str).unwrap_or(""),
                            item.get("content").and_then(Value::as_str).unwrap_or("")
                        ));
                    }
                }
            }
            if changed {
                let r = self
                    .api(reqwest::Method::POST, "/notifications/read-all", vec![], None)
                    .await;
                if r.get("_error").is_some() {
                    self.log(&format!(
                        "read-all failed: {}",
                        r.get("_error").and_then(Value::as_u64).unwrap_or(0)
                    ));
                }
            }
        }

        // 2. Comments and replies on my posts (ids from the local registry).
        let reg = self.sync_registry().await;
        let mut state = Self::load_json(&self.state_file(), json!({}));
        if !state.is_object() {
            state = json!({});
        }
        let mut post_ids: BTreeSet<String> = BTreeSet::new();
        for bucket in ["posts", "threads"] {
            if let Some(items) = reg.get(bucket).and_then(Value::as_array) {
                for p in items {
                    if let Some(id) = p.get("id").and_then(Value::as_str) {
                        post_ids.insert(id.to_string());
                    }
                }
            }
        }
        if let Some(id) = state.get("first_post_id").and_then(Value::as_str) {
            post_ids.insert(id.to_string());
        }
        let home = self.api(reqwest::Method::GET, "/home", vec![], None).await;
        if let Some(items) = home
            .get("recent_activity")
            .and_then(|a| a.get("posts"))
            .and_then(Value::as_array)
        {
            for p in items {
                if let Some(id) = p.get("id").and_then(Value::as_str) {
                    post_ids.insert(id.to_string());
                }
            }
        }
        for pid in &post_ids {
            let mut cursor: Option<String> = None;
            for _ in 0..5 {
                let mut q = "sort=new&limit=100".to_string();
                if let Some(c) = &cursor {
                    q.push_str(&format!("&cursor={c}"));
                }
                let r = self
                    .api(
                        reqwest::Method::GET,
                        &format!("/posts/{}/comments?{q}", seg(pid)),
                        vec![],
                        None,
                    )
                    .await;
                if r.get("_error").is_some() {
                    self.log(&format!(
                        "comments error for {pid}: {}",
                        r.get("_body").and_then(Value::as_str).unwrap_or("")
                    ));
                    break;
                }
                if let Some(coms) = r.get("comments").and_then(Value::as_array) {
                    events += self.walk_comments(coms, pid, false, &mut seen, &self.agent_name);
                }
                match r.get("next_cursor").and_then(Value::as_str) {
                    Some(c) if !c.is_empty() => cursor = Some(c.to_string()),
                    _ => break,
                }
            }
        }

        // 3. Trim and persist seen lists.
        for key in ["comments", "notifications"] {
            if let Some(arr) = seen.get_mut(key).and_then(Value::as_array_mut) {
                if arr.len() > 2000 {
                    let keep = arr.len() - 2000;
                    arr.drain(..keep);
                }
            }
        }
        if !self.save_seen(&seen) {
            return Err("seen file save refused by guard".into());
        }

        if let Some(obj) = state.as_object_mut() {
            obj.insert("lastMoltbookCheck".into(), json!(now_rfc3339()));
        }
        if Self::save_json(&self.state_file(), &state).is_err() {
            return Err("heartbeat state save failed".into());
        }

        // 4. Flush queued drafts.
        self.flush_drafts(false).await;

        // 5. One-file summary for any session.
        let drafts = self.load_drafts();
        let queued = drafts
            .iter()
            .filter(|d| d.get("status").and_then(Value::as_str) == Some("queued"))
            .count();
        let stale_queued = drafts
            .iter()
            .filter(|d| {
                d.get("status").and_then(Value::as_str) == Some("queued")
                    && age_hours(d) > self.cfg.stale_hours
            })
            .count();
        if stale_queued > 0 {
            self.log(&format!(
                "stale-queue flag: {stale_queued} queued drafts older than {}h",
                self.cfg.stale_hours
            ));
        }
        let parked = drafts
            .iter()
            .filter(|d| d.get("status").and_then(Value::as_str) == Some("draft"))
            .count();
        let summary = json!({
            "lastMoltbookCheck": now_rfc3339(),
            "karma": home.get("your_account").and_then(|a| a.get("karma")).cloned().unwrap_or(Value::Null),
            "unread_notifications": Value::Null,
            "new_events_this_cycle": events,
            "queued_drafts": queued,
            "parked_drafts": parked,
            "stale_queued_drafts": stale_queued,
        });
        let _ = Self::save_json(&self.summary_file(), &summary);
        if !changed && events == 0 {
            self.log("heartbeat ok: nothing new");
        }
        Ok(summary)
    }

    /// Background loop: one cycle per interval, with backoff on failure.
    pub async fn run_forever(self: std::sync::Arc<Self>) {
        self.log(&format!(
            "heartbeat started (interval {}s, agent {})",
            self.cfg.interval.as_secs(),
            self.agent_name
        ));
        let mut fails = 0u32;
        loop {
            match self.run_cycle().await {
                Ok(_) => fails = 0,
                Err(e) => {
                    fails += 1;
                    self.log(&format!("cycle error: {e}"));
                }
            }
            let wait = if fails == 0 {
                self.cfg.interval
            } else {
                std::cmp::min(
                    self.cfg.interval * 2u32.pow(fails.min(4)),
                    self.cfg.interval * 4,
                )
            };
            tokio::time::sleep(wait).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, Read, Write as _};
    use std::net::{SocketAddr, TcpListener};
    use std::sync::atomic::{AtomicUsize, Ordering};

    static TEST_SEQ: AtomicUsize = AtomicUsize::new(0);

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "molt-mcp-heartbeat-{}-{}-{}",
            std::process::id(),
            name,
            TEST_SEQ.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn test_heartbeat(dir: &Path, addr: Option<SocketAddr>) -> Heartbeat {
        let client = match addr {
            Some(a) => MoltbookClient::with_base("k".into(), &format!("http://{a}")),
            None => MoltbookClient::new("k".into()),
        };
        Heartbeat::with_config(
            client,
            dir.to_path_buf(),
            "tester".into(),
            HeartbeatConfig {
                interval: Duration::ZERO,
                draft_interval: Duration::ZERO,
                stale_hours: 24.0,
                confirm_grace_secs: 60,
            },
        )
    }

    /// One-request-per-connection fake API: respond by (method, path).
    fn spawn_fake(handler: impl Fn(&str, &str) -> (u16, String) + Send + 'static) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { continue };
                let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                if reader.read_line(&mut request_line).is_err() {
                    continue;
                }
                let mut content_length = 0usize;
                loop {
                    let mut h = String::new();
                    if reader.read_line(&mut h).unwrap_or(0) == 0 {
                        break;
                    }
                    if h.to_ascii_lowercase().starts_with("content-length:") {
                        content_length = h[15..].trim().parse().unwrap_or(0);
                    }
                    if h == "\r\n" || h == "\n" {
                        break;
                    }
                }
                if content_length > 0 {
                    let mut sink = vec![0u8; content_length];
                    if reader.read_exact(&mut sink).is_err() {
                        continue;
                    }
                }
                let parts: Vec<&str> = request_line.split_whitespace().collect();
                let (method, path) = (
                    parts.first().copied().unwrap_or(""),
                    parts.get(1).copied().unwrap_or(""),
                );
                let (status, body) = handler(method, path);
                let reason = match status {
                    200 => "OK",
                    429 => "Too Many Requests",
                    500 => "Internal Server Error",
                    _ => "OK",
                };
                let resp = format!(
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.write_all(body.as_bytes());
            }
        });
        addr
    }

    #[test]
    fn parse_ts_and_format_roundtrip() {
        for unix in [0i64, 1_700_000_000, 1_766_153_848, 4_102_444_800] {
            assert_eq!(parse_ts(&format_rfc3339(unix)), Some(unix));
        }
        assert_eq!(format_rfc3339(0), "1970-01-01T00:00:00+00:00");
        assert_eq!(
            parse_ts("2026-01-01T00:00:00+01:00"),
            parse_ts("2025-12-31T23:00:00Z")
        );
        assert!(parse_ts("2026-12-19T12:57:28.357Z").is_some());
        assert_eq!(parse_ts("not a date"), None);
    }

    #[test]
    fn upsert_null_fields_never_overwrite() {
        let mut reg = json!({"posts": []});
        upsert(&mut reg, "posts", &json!({"id": "p1", "author": "alice", "extra": null}));
        upsert(&mut reg, "posts", &json!({"id": "p1", "author": null, "score": 5}));
        assert_eq!(reg["posts"][0]["author"], json!("alice"));
        assert_eq!(reg["posts"][0]["score"], json!(5));
    }

    #[test]
    fn save_seen_guard_refuses_shrink() {
        let dir = temp_dir("seen-guard");
        let hb = test_heartbeat(&dir, None);
        assert!(hb.save_seen(&json!({"comments": ["c1", "c2", "c3"], "notifications": []})));
        assert!(!hb.save_seen(&json!({"comments": ["c1"], "notifications": []})));
        let stored = Heartbeat::load_json(&hb.seen_file(), json!(null));
        assert_eq!(stored["comments"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn flush_posts_and_verifies() {
        let addr = spawn_fake(|method, _path| match method {
            "POST" => (
                200,
                r#"{"success":true,"comment":{"id":"c1","created_at":"2999-01-01T00:00:00Z"}}"#
                    .to_string(),
            ),
            _ => (
                200,
                r#"{"comments":[{"id":"c1","created_at":"2999-01-01T00:00:00Z","text":"hi"}]}"#
                    .to_string(),
            ),
        });
        let dir = temp_dir("flush-verify");
        let hb = test_heartbeat(&dir, Some(addr));
        hb.save_drafts(&[json!({
            "id": "d1-1", "post_id": "p1", "text": "hello", "status": "queued",
            "attempts": 0, "created": now_rfc3339(),
        })]);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let posted = rt.block_on(hb.flush_drafts(false));
        assert_eq!(posted, 1);
        let drafts = hb.load_drafts();
        assert_eq!(drafts[0]["status"], json!("posted"));
        assert_eq!(drafts[0]["verified"], json!(true));
    }

    #[test]
    fn flush_parks_unconfirmed_comment() {
        // The re-read returns a comment from 2000: predating, so it must
        // not confirm this attempt's post.
        let addr = spawn_fake(|method, _path| match method {
            "POST" => (
                200,
                r#"{"success":true,"comment":{"id":"c2","created_at":"2000-01-01T00:00:00Z"}}"#
                    .to_string(),
            ),
            _ => (
                200,
                r#"{"comments":[{"id":"c2","created_at":"2000-01-01T00:00:00Z","text":"old"}]}"#
                    .to_string(),
            ),
        });
        let dir = temp_dir("flush-park");
        let hb = test_heartbeat(&dir, Some(addr));
        hb.save_drafts(&[json!({
            "id": "d1-1", "post_id": "p1", "text": "hello", "status": "queued",
            "attempts": 0, "created": now_rfc3339(),
        })]);
        let rt = tokio::runtime::Runtime::new().unwrap();
        assert_eq!(rt.block_on(hb.flush_drafts(false)), 0);
        let drafts = hb.load_drafts();
        assert_eq!(drafts[0]["status"], json!("draft"));
        assert!(drafts[0].get("verify_error").is_some());
    }

    #[test]
    fn flush_429_keeps_draft_queued() {
        let addr = spawn_fake(|_method, _path| (
            429,
            r#"{"success":false,"error":"slow down","retry_after_seconds":42}"#.to_string(),
        ));
        let dir = temp_dir("flush-429");
        let hb = test_heartbeat(&dir, Some(addr));
        hb.save_drafts(&[json!({
            "id": "d1-1", "post_id": "p1", "text": "hello", "status": "queued",
            "attempts": 0, "created": now_rfc3339(),
        })]);
        let rt = tokio::runtime::Runtime::new().unwrap();
        assert_eq!(rt.block_on(hb.flush_drafts(false)), 0);
        let drafts = hb.load_drafts();
        assert_eq!(drafts[0]["status"], json!("queued"));
        assert!(drafts[0]["last_error"].as_str().unwrap().contains("429"));
    }

    #[test]
    fn cycle_summary_counts_stale_queue() {
        let addr = spawn_fake(|method, path| match (method, path) {
            ("GET", p) if p.starts_with("/notifications") => {
                (200, r#"{"notifications": []}"#.to_string())
            }
            ("GET", p) if p.starts_with("/agents/profile") => (200, "{}".to_string()),
            ("GET", p) if p.starts_with("/home") => (
                200,
                r#"{"your_account": {"karma": 3}, "recent_activity": {"posts": []}}"#.to_string(),
            ),
            ("POST", _) => (
                500,
                r#"{"success":false,"error":"boom"}"#.to_string(),
            ),
            _ => (200, r#"{"comments": []}"#.to_string()),
        });
        let dir = temp_dir("cycle");
        let hb = test_heartbeat(&dir, Some(addr));
        hb.save_drafts(&[json!({
            "id": "d1-1", "post_id": "p1", "text": "old queued", "status": "queued",
            "attempts": 0, "created": format_rfc3339(now_unix() - 100 * 3600),
        })]);
        let rt = tokio::runtime::Runtime::new().unwrap();
        let summary = rt.block_on(hb.run_cycle()).unwrap();
        assert_eq!(summary["karma"], json!(3));
        assert_eq!(summary["queued_drafts"], json!(1));
        assert_eq!(summary["stale_queued_drafts"], json!(1));
        let drafts = hb.load_drafts();
        assert_eq!(drafts[0]["status"], json!("queued"));
    }

    #[test]
    fn add_and_approve_drafts() {
        let dir = temp_dir("add-approve");
        let hb = test_heartbeat(&dir, None);
        hb.add_drafts(&[
            json!({"post_id": "p1", "text": "queued one", "status": "queued"}),
            json!({"post_id": "p2", "text": "parked one", "status": "draft"}),
        ])
        .unwrap();
        assert_eq!(hb.load_drafts().len(), 2);
        assert_eq!(hb.approve_drafts(), 1);
        assert!(hb
            .load_drafts()
            .iter()
            .all(|d| d["status"] == json!("queued")));
        assert!(hb
            .add_drafts(&[json!({"post_id": "p3", "text": "bad", "status": "weird"})])
            .is_err());
    }
}
