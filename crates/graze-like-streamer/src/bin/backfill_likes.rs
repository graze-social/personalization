//! Standalone backfill tool for likes data.
//!
//! Connects to Jetstream with a historical cursor and processes likes
//! until reaching the end timestamp. Does NOT update the main cursor,
//! so it can run safely alongside the live like-streamer.
//!
//! Usage:
//!   graze-backfill --start <micros> --end <micros>
//!   graze-backfill --hours 48              # Last 48 hours
//!   graze-backfill --hours 48 --dry-run    # Count events without writing

use std::collections::{HashMap, HashSet};
use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use serde::Deserialize;
use tokio::sync::mpsc::error::TrySendError;
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tracing::{debug, error, info, warn, Level};
use tracing_subscriber::EnvFilter;

use graze_common::services::UriInterner;
use graze_common::{
    author_did_from_at_uri, hash_did, should_process_like_event, Keys, RedisClient,
};
use graze_like_streamer::config::Config;

// ============================================================================
// Jetstream message types (same as like_streamer)
// ============================================================================

#[derive(Debug, Clone)]
struct LikeEvent {
    user_did: String,
    post_uri: String,
    timestamp: i64,
}

#[derive(Debug, Deserialize)]
struct JetstreamMessage {
    kind: String,
    did: Option<String>,
    time_us: Option<i64>,
    commit: Option<JetstreamCommit>,
}

#[derive(Debug, Deserialize)]
struct JetstreamCommit {
    collection: Option<String>,
    operation: Option<String>,
    record: Option<JetstreamRecord>,
}

#[derive(Debug, Deserialize)]
struct JetstreamRecord {
    subject: Option<JetstreamSubject>,
}

#[derive(Debug, Deserialize)]
struct JetstreamSubject {
    uri: Option<String>,
}

fn parse_like_event(message: &str) -> Option<LikeEvent> {
    let msg: JetstreamMessage = serde_json::from_str(message).ok()?;

    if msg.kind != "commit" {
        return None;
    }

    let commit = msg.commit?;
    if commit.collection.as_deref() != Some("app.bsky.feed.like") {
        return None;
    }

    if commit.operation.as_deref() != Some("create") {
        return None;
    }

    let record = commit.record?;
    let subject = record.subject?;
    let post_uri = subject.uri?;
    let user_did = msg.did?;
    let timestamp = msg.time_us.unwrap_or_else(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros() as i64
    });

    Some(LikeEvent {
        user_did,
        post_uri,
        timestamp,
    })
}

// ============================================================================
// Backfill configuration
// ============================================================================

struct BackfillConfig {
    start_cursor: i64,
    end_cursor: i64,
    dry_run: bool,
    batch_size: usize,
    /// Flush workers writing to Redis in parallel.
    concurrency: usize,
}

fn parse_args() -> Result<BackfillConfig, String> {
    let args: Vec<String> = env::args().collect();

    let mut start_cursor: Option<i64> = None;
    let mut end_cursor: Option<i64> = None;
    let mut hours: Option<u64> = None;
    let mut dry_run = false;
    let batch_size = 5000;
    let mut concurrency: usize = 4;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--start" => {
                i += 1;
                if i >= args.len() {
                    return Err("--start requires a value".to_string());
                }
                start_cursor = Some(args[i].parse().map_err(|_| "Invalid --start value")?);
            }
            "--end" => {
                i += 1;
                if i >= args.len() {
                    return Err("--end requires a value".to_string());
                }
                end_cursor = Some(args[i].parse().map_err(|_| "Invalid --end value")?);
            }
            "--hours" => {
                i += 1;
                if i >= args.len() {
                    return Err("--hours requires a value".to_string());
                }
                hours = Some(args[i].parse().map_err(|_| "Invalid --hours value")?);
            }
            "--dry-run" => {
                dry_run = true;
            }
            "--concurrency" => {
                i += 1;
                if i >= args.len() {
                    return Err("--concurrency requires a value".to_string());
                }
                concurrency = args[i].parse().map_err(|_| "Invalid --concurrency value")?;
                if concurrency == 0 || concurrency > 64 {
                    return Err("--concurrency must be between 1 and 64".to_string());
                }
            }
            "--help" | "-h" => {
                print_usage();
                std::process::exit(0);
            }
            _ => {
                return Err(format!("Unknown argument: {}", args[i]));
            }
        }
        i += 1;
    }

    let now_micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64;

    // Handle --hours shorthand
    if let Some(h) = hours {
        let h_micros = h as i64 * 3600 * 1_000_000;
        start_cursor = Some(now_micros - h_micros);
        if end_cursor.is_none() {
            end_cursor = Some(now_micros);
        }
    }

    let start = start_cursor.ok_or("Missing --start or --hours argument")?;
    let end = end_cursor.unwrap_or(now_micros);

    if start >= end {
        return Err("Start cursor must be before end cursor".to_string());
    }

    Ok(BackfillConfig {
        start_cursor: start,
        end_cursor: end,
        dry_run,
        batch_size,
        concurrency,
    })
}

fn print_usage() {
    eprintln!(
        r#"
graze-backfill - Backfill historical likes from Jetstream

USAGE:
    graze-backfill --hours <HOURS>
    graze-backfill --start <MICROS> --end <MICROS>

OPTIONS:
    --hours <N>       Backfill last N hours (shorthand for --start)
    --start <MICROS>  Start timestamp in microseconds
    --end <MICROS>    End timestamp in microseconds (default: now)
    --dry-run         Count events without writing to Redis
    --concurrency <N> Parallel Redis flush workers (default: 4)
    -h, --help        Show this help message

EXAMPLES:
    # Backfill last 24 hours
    graze-backfill --hours 24

    # Backfill specific range
    graze-backfill --start 1769734290703866 --end 1769907090703866

    # Dry run to see how many events
    graze-backfill --hours 12 --dry-run

ENVIRONMENT:
    REDIS_URL        Redis connection URL (required)
    JETSTREAM_URL    Jetstream URL (default: wss://jetstream2.us-west.bsky.network/subscribe)
"#
    );
}

fn micros_to_datetime(micros: i64) -> String {
    let secs = micros / 1_000_000;
    let dt = chrono::DateTime::from_timestamp(secs, 0)
        .map(|dt| dt.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "invalid".to_string());
    dt
}

// ============================================================================
// Backfill runner
// ============================================================================

struct BackfillRunner {
    redis: Arc<RedisClient>,
    interner: Arc<UriInterner>,
    config: Arc<Config>,
    backfill_config: BackfillConfig,
}

impl BackfillRunner {
    fn new(
        redis: Arc<RedisClient>,
        interner: Arc<UriInterner>,
        config: Arc<Config>,
        backfill_config: BackfillConfig,
    ) -> Self {
        Self {
            redis,
            interner,
            config,
            backfill_config,
        }
    }

    /// Read the window from Jetstream and write it with `concurrency` flush workers.
    ///
    /// Reading and writing are decoupled on purpose. A flush takes seconds (14s per 5,000 likes
    /// against the lens Valkey on 2026-11-30), and a replaying Jetstream host resets a socket that
    /// is not being read. The old loop flushed inline, lost the connection after one batch, and
    /// then reported "Backfill complete" with exit 0. Now:
    ///   * flushes run on worker tasks fed by a small bounded channel;
    ///   * when the channel is full the reader closes the socket itself, waits for room, and
    ///     reconnects from the last event it accepted;
    ///   * any other disconnect resumes the same way;
    ///   * the run only succeeds if the end cursor was reached and every batch was written.
    async fn run(self: Arc<Self>) -> anyhow::Result<()> {
        let start_time = Instant::now();
        let start_cursor = self.backfill_config.start_cursor;
        let end_cursor = self.backfill_config.end_cursor;
        let batch_size = self.backfill_config.batch_size;
        let concurrency = self.backfill_config.concurrency.max(1);
        let dry_run = self.backfill_config.dry_run;

        info!(
            start = %micros_to_datetime(start_cursor),
            end = %micros_to_datetime(end_cursor),
            dry_run,
            concurrency,
            "Starting backfill"
        );

        let total_events = Arc::new(AtomicU64::new(0));
        let total_batches = Arc::new(AtomicU64::new(0));

        let (tx, rx) = tokio::sync::mpsc::channel::<Vec<LikeEvent>>(concurrency);
        let rx = Arc::new(tokio::sync::Mutex::new(rx));
        let mut workers = Vec::with_capacity(concurrency);
        for _ in 0..concurrency {
            let runner = self.clone();
            let rx = rx.clone();
            let total_events = total_events.clone();
            let total_batches = total_batches.clone();
            workers.push(tokio::spawn(async move {
                let mut ttl_refresh_times: HashMap<String, Instant> = HashMap::new();
                loop {
                    let next = { rx.lock().await.recv().await };
                    let Some(events) = next else { break };
                    let count = events.len() as u64;
                    let last_ts = events.last().map(|e| e.timestamp).unwrap_or(start_cursor);
                    if !dry_run {
                        runner
                            .flush_with_retry(events, &mut ttl_refresh_times)
                            .await?;
                    }
                    let events_done = total_events.fetch_add(count, Ordering::Relaxed) + count;
                    let batches_done = total_batches.fetch_add(1, Ordering::Relaxed) + 1;
                    let progress_pct = ((last_ts - start_cursor) as f64
                        / (end_cursor - start_cursor) as f64
                        * 100.0) as u32;
                    info!(
                        batches = batches_done,
                        events = events_done,
                        progress = %format!("{}%", progress_pct),
                        cursor = %micros_to_datetime(last_ts),
                        "Progress"
                    );
                }
                anyhow::Ok(())
            }));
        }

        const MAX_CONSECUTIVE_FAILURES: u32 = 30;
        let read_timeout = Duration::from_secs(30);
        let stale_timeout = Duration::from_secs(60);

        // Resume point: time_us of the last event accepted. Jetstream replays from the cursor
        // inclusively, so anything at or before it is skipped after a reconnect.
        let mut cursor: i64 = start_cursor;
        let mut batch: Vec<LikeEvent> = Vec::with_capacity(batch_size);
        let mut consecutive_failures = 0u32;
        let mut reconnects = 0u64;
        let mut first_event_seen = false;
        let mut reached_end = false;
        let mut writers_gone = false;

        while !reached_end && !writers_gone {
            if workers.iter().any(|w| w.is_finished()) {
                // A worker only finishes early on a write error; stop and report it below.
                break;
            }

            let url = format!(
                "{}?wantedCollections=app.bsky.feed.like&cursor={}",
                self.config.jetstream_url, cursor
            );
            info!(url = %url, reconnects, "Connecting to Jetstream");

            let mut blocked: Option<Vec<LikeEvent>> = None;
            let mut failed = false;

            match tokio::time::timeout(Duration::from_secs(30), connect_async(&url)).await {
                Ok(Ok((ws_stream, _))) => {
                    let (_write, mut read) = ws_stream.split();
                    let mut last_event_time = Instant::now();

                    loop {
                        if last_event_time.elapsed() > stale_timeout {
                            warn!("Connection appears stale, reconnecting");
                            failed = true;
                            break;
                        }

                        match tokio::time::timeout(read_timeout, read.next()).await {
                            Ok(Some(Ok(Message::Text(text)))) => {
                                last_event_time = Instant::now();
                                consecutive_failures = 0;

                                let Some(event) = parse_like_event(&text) else {
                                    continue;
                                };
                                if event.timestamp <= cursor {
                                    continue;
                                }
                                if !first_event_seen {
                                    first_event_seen = true;
                                    // A cursor older than Jetstream's retention is not an error
                                    // upstream: it silently starts later. Refuse to "succeed".
                                    if event.timestamp - start_cursor > 120 * 1_000_000 {
                                        anyhow::bail!(
                                            "first event is {} but --start was {}: the window \
                                             starts before this Jetstream host's retention",
                                            micros_to_datetime(event.timestamp),
                                            micros_to_datetime(start_cursor)
                                        );
                                    }
                                }
                                if event.timestamp >= end_cursor {
                                    info!(
                                        timestamp = %micros_to_datetime(event.timestamp),
                                        "Reached end cursor"
                                    );
                                    reached_end = true;
                                    break;
                                }
                                cursor = event.timestamp;

                                if !should_process_like_event(
                                    &event.user_did,
                                    &event.post_uri,
                                    self.config.exclusion_dids.as_ref(),
                                ) {
                                    continue;
                                }
                                batch.push(event);

                                if batch.len() >= batch_size {
                                    let full = std::mem::replace(
                                        &mut batch,
                                        Vec::with_capacity(batch_size),
                                    );
                                    match tx.try_send(full) {
                                        Ok(()) => {}
                                        Err(TrySendError::Full(full)) => {
                                            // Writers are behind. Hang up ourselves instead of
                                            // sitting on an unread socket until the server
                                            // resets it; resume from `cursor` once there is room.
                                            blocked = Some(full);
                                            break;
                                        }
                                        Err(TrySendError::Closed(_)) => {
                                            writers_gone = true;
                                            break;
                                        }
                                    }
                                }
                            }
                            Ok(Some(Ok(Message::Close(_)))) => {
                                info!("WebSocket closed by server");
                                failed = true;
                                break;
                            }
                            Ok(Some(Ok(_))) => {
                                // Ping (pong is automatic) and other frames
                            }
                            Ok(Some(Err(e))) => {
                                warn!(error = %e, "WebSocket error, will resume from cursor");
                                failed = true;
                                break;
                            }
                            Ok(None) => {
                                info!("WebSocket stream ended");
                                failed = true;
                                break;
                            }
                            Err(_) => {
                                // Read timeout - loop to re-check staleness
                                continue;
                            }
                        }
                    }
                    // `read` (and the socket) drop here, before any wait below.
                }
                Ok(Err(e)) => {
                    warn!(error = %e, "Failed to connect to Jetstream");
                    failed = true;
                }
                Err(_) => {
                    warn!("Timed out connecting to Jetstream");
                    failed = true;
                }
            }

            if let Some(full) = blocked {
                if tx.send(full).await.is_err() {
                    writers_gone = true;
                }
            }

            if reached_end || writers_gone {
                break;
            }

            reconnects += 1;
            if failed {
                consecutive_failures += 1;
                if consecutive_failures >= MAX_CONSECUTIVE_FAILURES {
                    error!(
                        cursor,
                        "Giving up after repeated Jetstream failures; rerun with --start {}",
                        cursor
                    );
                    break;
                }
                let delay = Duration::from_secs(u64::from(consecutive_failures.min(6)) * 5 - 4);
                tokio::time::sleep(delay).await;
            }
        }

        if reached_end && !batch.is_empty() && tx.send(batch).await.is_err() {
            writers_gone = true;
        }
        drop(tx);

        let mut worker_error: Option<anyhow::Error> = None;
        for worker in workers {
            match worker.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => worker_error = Some(e),
                Err(e) => worker_error = Some(anyhow::anyhow!("flush worker panicked: {e}")),
            }
        }

        let elapsed = start_time.elapsed();
        let events = total_events.load(Ordering::Relaxed);
        let batches = total_batches.load(Ordering::Relaxed);

        if let Some(e) = worker_error {
            error!(error = %e, events, batches, "Backfill FAILED: a batch could not be written");
            return Err(e);
        }
        if !reached_end || writers_gone {
            anyhow::bail!(
                "backfill stopped at {} ({}), before the end cursor; rerun with --start {}",
                micros_to_datetime(cursor),
                cursor,
                cursor
            );
        }

        info!(
            total_events = events,
            total_batches = batches,
            reconnects,
            elapsed_secs = elapsed.as_secs(),
            dry_run,
            "Backfill complete"
        );

        // NOTE: We intentionally do NOT update cursor:jetstream here
        // This allows the backfill to run alongside the live streamer

        Ok(())
    }

    /// `flush_batch` with a few retries; the batch is only given up on after three failures.
    async fn flush_with_retry(
        &self,
        events: Vec<LikeEvent>,
        ttl_refresh_times: &mut HashMap<String, Instant>,
    ) -> anyhow::Result<()> {
        let first = events.first().map(|e| e.timestamp).unwrap_or(0);
        let last = events.last().map(|e| e.timestamp).unwrap_or(0);
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            let mut batch = events.clone();
            match self.flush_batch(&mut batch, ttl_refresh_times).await {
                Ok(()) => return Ok(()),
                Err(e) if attempt < 3 => {
                    warn!(error = %e, attempt, "Flush failed, retrying");
                    tokio::time::sleep(Duration::from_secs(u64::from(attempt) * 2)).await;
                }
                Err(e) => {
                    return Err(e.context(format!(
                        "batch {}..{} ({first}..{last}) was not written",
                        micros_to_datetime(first),
                        micros_to_datetime(last)
                    )));
                }
            }
        }
    }

    /// Flush a batch of likes to Redis.
    ///
    /// OPTIMIZED VERSION: Uses pipelining to batch all Redis operations.
    /// This reduces thousands of round trips to just a handful.
    async fn flush_batch(
        &self,
        batch: &mut Vec<LikeEvent>,
        ttl_refresh_times: &mut HashMap<String, Instant>,
    ) -> anyhow::Result<()> {
        if batch.is_empty() {
            return Ok(());
        }

        let events: Vec<LikeEvent> = std::mem::take(batch);

        debug!(batch_size = events.len(), "Flushing backfill batch");

        let uri_and_dates: Vec<(String, String)> = events
            .iter()
            .map(|e| {
                let ts = e.timestamp as f64 / 1_000_000.0;
                (e.post_uri.clone(), graze_common::date_from_timestamp(ts))
            })
            .collect();
        let uri_to_id = self
            .interner
            .get_or_create_ids_by_event_date(&uri_and_dates)
            .await?;

        // Build ZADD items
        let mut user_likes_items: HashMap<String, Vec<(f64, String)>> = HashMap::new();
        let mut post_likers_items: HashMap<String, Vec<(f64, String)>> = HashMap::new();
        let mut author_likers_items: HashMap<String, Vec<(f64, String)>> = HashMap::new();
        let mut user_author_counts: HashMap<String, HashMap<String, i64>> = HashMap::new();
        let mut user_likes_keys: HashSet<String> = HashSet::new();

        for event in &events {
            let user_hash = hash_did(&event.user_did);
            let timestamp_sec = event.timestamp as f64 / 1_000_000.0;

            let post_id = match uri_to_id.get(&event.post_uri) {
                Some(id) => id.to_string(),
                None => continue,
            };

            // User likes
            let user_likes_key = Keys::user_likes(&user_hash);
            user_likes_keys.insert(user_likes_key.clone());
            user_likes_items
                .entry(user_likes_key)
                .or_default()
                .push((timestamp_sec, post_id.clone()));

            // Post likers
            let post_likers_key = Keys::post_likers(&post_id);
            post_likers_items
                .entry(post_likers_key)
                .or_default()
                .push((timestamp_sec, user_hash.clone()));

            // Author-level tracking
            if let Some(author_did) = author_did_from_at_uri(&event.post_uri) {
                let author_hash = hash_did(author_did);

                // Author likers
                let al_key = Keys::author_likers(&author_hash);
                author_likers_items
                    .entry(al_key)
                    .or_default()
                    .push((timestamp_sec, user_hash.clone()));

                // User liked authors count
                *user_author_counts
                    .entry(user_hash.clone())
                    .or_default()
                    .entry(author_hash)
                    .or_insert(0) += 1;
            }
        }

        // Timing and config
        let ttl_seconds = self.config.like_ttl_days as i64 * 24 * 60 * 60;
        let ttl_refresh_interval =
            Duration::from_secs(self.config.like_ttl_refresh_interval_seconds);
        let now = Instant::now();

        let current_time_sec = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        let prune_cutoff = current_time_sec - (self.config.like_ttl_days as f64 * 24.0 * 3600.0);

        // ═══════════════════════════════════════════════════════════════════
        // PHASE 1: Batch all ZADD operations (single pipeline)
        // ═══════════════════════════════════════════════════════════════════

        // User likes ZADDs
        let ul_zadd: Vec<(String, Vec<(f64, String)>)> = user_likes_items.into_iter().collect();
        let ul_zadd_refs: Vec<(&str, Vec<(f64, &str)>)> = ul_zadd
            .iter()
            .map(|(k, items)| {
                let items_ref: Vec<(f64, &str)> =
                    items.iter().map(|(s, m)| (*s, m.as_str())).collect();
                (k.as_str(), items_ref)
            })
            .collect();
        let ul_zadd_final: Vec<(&str, &[(f64, &str)])> = ul_zadd_refs
            .iter()
            .map(|(k, items)| (*k, items.as_slice()))
            .collect();
        self.redis.zadd_multi(&ul_zadd_final).await?;

        // Post likers ZADDs
        let pl_zadd: Vec<(String, Vec<(f64, String)>)> = post_likers_items.into_iter().collect();
        let pl_zadd_refs: Vec<(&str, Vec<(f64, &str)>)> = pl_zadd
            .iter()
            .map(|(k, items)| {
                let items_ref: Vec<(f64, &str)> =
                    items.iter().map(|(s, m)| (*s, m.as_str())).collect();
                (k.as_str(), items_ref)
            })
            .collect();
        let pl_zadd_final: Vec<(&str, &[(f64, &str)])> = pl_zadd_refs
            .iter()
            .map(|(k, items)| (*k, items.as_slice()))
            .collect();
        self.redis.zadd_multi(&pl_zadd_final).await?;

        // Author likers ZADDs
        let al_zadd: Vec<(String, Vec<(f64, String)>)> = author_likers_items.into_iter().collect();
        let al_zadd_refs: Vec<(&str, Vec<(f64, &str)>)> = al_zadd
            .iter()
            .map(|(k, items)| {
                let items_ref: Vec<(f64, &str)> =
                    items.iter().map(|(s, m)| (*s, m.as_str())).collect();
                (k.as_str(), items_ref)
            })
            .collect();
        let al_zadd_final: Vec<(&str, &[(f64, &str)])> = al_zadd_refs
            .iter()
            .map(|(k, items)| (*k, items.as_slice()))
            .collect();
        self.redis.zadd_multi(&al_zadd_final).await?;

        // ═══════════════════════════════════════════════════════════════════
        // PHASE 2: Batch TTL refresh (EXPIRE + ZREMRANGEBYSCORE)
        // ═══════════════════════════════════════════════════════════════════

        let mut keys_to_expire: Vec<String> = Vec::new();
        let mut keys_to_prune: Vec<String> = Vec::new();

        // Check which user_likes keys need TTL refresh
        for (key, _) in &ul_zadd {
            let should_refresh = ttl_refresh_times
                .get(key)
                .map(|t| now.duration_since(*t) > ttl_refresh_interval)
                .unwrap_or(true);
            if should_refresh {
                keys_to_expire.push(key.clone());
                keys_to_prune.push(key.clone());
                ttl_refresh_times.insert(key.clone(), now);
            }
        }

        // Check which post_likers keys need TTL refresh
        for (key, _) in &pl_zadd {
            let should_refresh = ttl_refresh_times
                .get(key)
                .map(|t| now.duration_since(*t) > ttl_refresh_interval)
                .unwrap_or(true);
            if should_refresh {
                keys_to_expire.push(key.clone());
                keys_to_prune.push(key.clone());
                ttl_refresh_times.insert(key.clone(), now);
            }
        }

        // Check which author_likers keys need TTL refresh
        for (key, _) in &al_zadd {
            let should_refresh = ttl_refresh_times
                .get(key)
                .map(|t| now.duration_since(*t) > ttl_refresh_interval)
                .unwrap_or(true);
            if should_refresh {
                keys_to_expire.push(key.clone());
                keys_to_prune.push(key.clone());
                ttl_refresh_times.insert(key.clone(), now);
            }
        }

        // Batch EXPIRE
        if !keys_to_expire.is_empty() {
            let expire_refs: Vec<&str> = keys_to_expire.iter().map(|s| s.as_str()).collect();
            self.redis.expire_multi(&expire_refs, ttl_seconds).await?;
        }

        // Batch ZREMRANGEBYSCORE for time-based pruning
        if !keys_to_prune.is_empty() {
            let prune_refs: Vec<&str> = keys_to_prune.iter().map(|s| s.as_str()).collect();
            self.redis
                .zremrangebyscore_multi(&prune_refs, f64::NEG_INFINITY, prune_cutoff)
                .await?;
        }

        // ═══════════════════════════════════════════════════════════════════
        // PHASE 3: Batch size capping (ZREMRANGEBYRANK)
        // ═══════════════════════════════════════════════════════════════════

        let mut rank_ops: Vec<(String, isize, isize)> = Vec::new();

        // User likes size cap
        let ul_max = self.config.max_likes_per_user as isize;
        for (key, _) in &ul_zadd {
            rank_ops.push((key.clone(), 0, -(ul_max + 1)));
        }

        // Post likers size cap
        let pl_max = self.config.max_likers_per_post as isize;
        for (key, _) in &pl_zadd {
            rank_ops.push((key.clone(), 0, -(pl_max + 1)));
        }

        // Author likers size cap
        let al_max = self.config.max_likers_per_author as isize;
        for (key, _) in &al_zadd {
            rank_ops.push((key.clone(), 0, -(al_max + 1)));
        }

        if !rank_ops.is_empty() {
            let rank_refs: Vec<(&str, isize, isize)> = rank_ops
                .iter()
                .map(|(k, s, e)| (k.as_str(), *s, *e))
                .collect();
            self.redis.zremrangebyrank_multi(&rank_refs).await?;
        }

        // ═══════════════════════════════════════════════════════════════════
        // PHASE 4: User liked authors (ZINCRBY + maintenance)
        // ═══════════════════════════════════════════════════════════════════

        if self.config.linklonk_normalization_enabled && !user_author_counts.is_empty() {
            // Increment user like counts
            let unique_user_hashes: Vec<&str> = user_likes_keys
                .iter()
                .filter_map(|k| k.strip_prefix("ul:"))
                .collect();

            if !unique_user_hashes.is_empty() {
                self.redis
                    .hincrby_multi(Keys::USER_LIKE_COUNTS, &unique_user_hashes)
                    .await?;
            }

            // Batch ZINCRBY for user_liked_authors
            let mut ula_incr_items: Vec<(String, String, i64)> = Vec::new();
            let mut ula_keys: Vec<String> = Vec::new();

            for (user_hash, author_counts) in &user_author_counts {
                let ula_key = Keys::user_liked_authors(user_hash);
                ula_keys.push(ula_key.clone());

                for (author, count) in author_counts {
                    ula_incr_items.push((ula_key.clone(), author.clone(), *count));
                }
            }

            // Batch ZINCRBY
            let ula_incr_refs: Vec<(&str, &str, i64)> = ula_incr_items
                .iter()
                .map(|(k, m, c)| (k.as_str(), m.as_str(), *c))
                .collect();
            self.redis.zincrby_multi(&ula_incr_refs).await?;

            // Batch EXPIRE for ula keys that need refresh
            let mut ula_expire: Vec<String> = Vec::new();
            for ula_key in &ula_keys {
                let should_refresh = ttl_refresh_times
                    .get(ula_key)
                    .map(|t| now.duration_since(*t) > ttl_refresh_interval)
                    .unwrap_or(true);
                if should_refresh {
                    ula_expire.push(ula_key.clone());
                    ttl_refresh_times.insert(ula_key.clone(), now);
                }
            }
            if !ula_expire.is_empty() {
                let ula_expire_refs: Vec<&str> = ula_expire.iter().map(|s| s.as_str()).collect();
                self.redis
                    .expire_multi(&ula_expire_refs, ttl_seconds)
                    .await?;
            }

            // Batch ZREMRANGEBYRANK for ula size cap
            let ula_max = self.config.max_liked_authors_per_user as isize;
            let ula_rank_ops: Vec<(&str, isize, isize)> = ula_keys
                .iter()
                .map(|k| (k.as_str(), 0isize, -(ula_max + 1)))
                .collect();
            self.redis.zremrangebyrank_multi(&ula_rank_ops).await?;
        }

        // NOTE: We intentionally do NOT update cursor:jetstream here
        // This allows the backfill to run alongside the live streamer

        Ok(())
    }
}

// ============================================================================
// Main
// ============================================================================

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::builder()
                .with_default_directive(Level::INFO.into())
                .from_env_lossy(),
        )
        .json()
        .init();

    // Parse arguments
    let backfill_config = match parse_args() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Error: {}", e);
            eprintln!();
            print_usage();
            std::process::exit(1);
        }
    };

    info!("Starting Graze Backfill");
    info!(
        start = %micros_to_datetime(backfill_config.start_cursor),
        end = %micros_to_datetime(backfill_config.end_cursor),
        dry_run = backfill_config.dry_run,
        "Backfill configuration"
    );

    // Load configuration
    let config = Config::from_env();

    // Create Redis client
    let redis = Arc::new(RedisClient::new(&config.redis_config()).await?);
    info!("Connected to Redis");

    // Create URI interner
    let interner = Arc::new(UriInterner::new(redis.clone()));

    // Run backfill
    let runner = Arc::new(BackfillRunner::new(
        redis,
        interner,
        Arc::new(config),
        backfill_config,
    ));

    runner.run().await?;

    info!("Backfill shutdown complete");
    Ok(())
}
