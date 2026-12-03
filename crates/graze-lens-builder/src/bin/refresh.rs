//! graze-lens-refresh: re-enqueue builds for every facet a viewer already has.
//!
//! Blobs are built on demand and live for the TTL (7 days). That is the right
//! lifecycle for `follows` — deltas keep it live between builds — but wrong for
//! the facets whose *content* is time-shaped: `velocity` claims "what my
//! network discovered this week" and would happily serve week-old "this week"
//! until its TTL lapsed. A nightly re-enqueue keeps every published facet as
//! fresh as the tables under it, which the projection job rebuilds nightly.
//!
//! Only facets that already exist are refreshed. Enqueuing all six for every
//! active viewer would make this job the biggest source of build load in the
//! system for blobs nobody asked for; refreshing what is published keeps the
//! cost proportional to actual use.
//!
//! # Only blobs somebody read
//!
//! "Already exists" turned out not to mean "in use". A rebuild is a `SET EX`,
//! which re-arms the 7-day TTL and resets the key's LRU clock, so a blob this
//! job refreshes every night can never lapse and never looks idle to Valkey's
//! `volatile-lru` — whether or not its reader ever came back. Measured on prod
//! 2026-11-29: 229k `community` blobs at ~207 KB each held 44 GiB of the lens
//! Valkey's 79 GiB, 84.5% of them untouched since that night's rebuild, with
//! the instance pinned at maxmemory and evicting ~30 keys/s — small quiet keys
//! (the `ar:` author index, the like graph's day buckets) long before their
//! own TTLs.
//!
//! So a blob is refreshed only if it was read since it was last built; see
//! [`read_since_build`]. One nobody read is left alone: it goes idle, and
//! either the TTL or the LRU takes it, which is the garbage collection the
//! TTL was always meant to be. If its reader returns first they get the blob
//! as it was built, that read makes it eligible again, and the next run
//! rebuilds it. `LENS_REFRESH_SKIP_UNREAD=false` restores the old behaviour.

use anyhow::Context;
use deadpool_redis::redis::AsyncCommands;
use deadpool_redis::{Config as RedisConfig, Runtime};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

const ACTIVE_KEY: &str = "lens:active";
const QUEUE: &str = "queue:lens";
/// Only the facets whose *content* is time-shaped, which is what this job was
/// written for. Measured on prod 2026-09-29: a nightly pass enqueues 195,228
/// builds against a fleet that drains ~9,240/hour, so it runs for ~10 hours and
/// holds non-graph ClickHouse p99 at ~8.2 s against a ~500 ms baseline.
///
/// `niche` and `popular` are 28% of those builds and **86% of the ClickHouse
/// query time** — they join `account_stats` and expand the full follow graph,
/// ~5.3 s each, against ~0.8 s for the rest. Neither is time-shaped: both are
/// structural properties of the follow graph. `follows` and `follows2` are not
/// time-shaped either, and the module docs above already say deltas keep
/// `follows` live between builds. All four keep their 7-day TTL and rebuild on
/// demand, which spreads that load over real requests instead of one burst.
///
/// `followers` is here for a different reason. It cannot be kept live by the
/// fold's deltas (those track the reader's OWN follows), so without a nightly
/// rebuild a reader's newest followers would wait out the 7-day TTL. It is also
/// the cheapest build there is — one primary-key prefix read of
/// `follow_edges_rev`, no graph expansion — and the reverse index it reads is
/// rebuilt at 09:17 UTC, ahead of this job.
const FACETS: &[&str] = &["velocity", "community", "followers"];

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let url = std::env::var("LENS_REDIS_URL")
        .ok()
        .filter(|v| !v.is_empty())
        .context("LENS_REDIS_URL is required")?;
    let pool = RedisConfig::from_url(url)
        .builder()?
        .max_size(4)
        .runtime(Runtime::Tokio1)
        .build()
        .context("redis pool")?;
    let mut conn = pool.get().await.context("redis conn")?;
    // How long to spread the enqueues over, and how many at most.
    //
    // 🔴 THIS USED TO ENQUEUE EVERYTHING AT ONCE. Measured 2026-09-17: 16.5k
    // active viewers × their published facets = ~45k builds dropped on the
    // queue at 12:13 UTC. The builder does about one build a second per pod,
    // so a NEW reader's first build — the one that decides whether their
    // first lensed page is lensed — queued behind hours of refresh work, and
    // ClickHouse answered the burst with 60 s query timeouts. Pacing the
    // enqueues over a window keeps the queue shallow so on-demand builds are
    // served within seconds all night. The window defaults to four hours;
    // the cronjob's deadline must exceed it (kube/lens-refresh-cronjob.yaml).
    //
    // LENS_REFRESH_LIMIT caps how many are enqueued — for a canary run of this
    // binary, where re-enqueuing the whole fleet is not the point.
    let spread = std::time::Duration::from_secs(env_u64("LENS_REFRESH_SPREAD_SECONDS", 4 * 3600));
    let limit = env_u64("LENS_REFRESH_LIMIT", 0) as usize;
    let viewers: Vec<String> = conn.smembers(ACTIVE_KEY).await.context("lens:active")?;
    let skip_unread = env_bool("LENS_REFRESH_SKIP_UNREAD", true);
    // Must be the TTL the builder writes blobs with (its LENS_SET_TTL_SECONDS):
    // a blob's age is read off how much of that TTL is left.
    let set_ttl = env_u64("LENS_SET_TTL_SECONDS", 604_800) as i64;
    // Count first, so the pace is right from the first enqueue rather than
    // discovered at the end.
    let mut work: Vec<(String, &'static str)> = Vec::new();
    let mut unread = [0usize; FACETS.len()];
    let mut state_read_failed = false;
    'count: for viewer in &viewers {
        // One round trip per viewer. Neither command counts as a read: TTL and
        // OBJECT IDLETIME leave the key's LRU clock alone, as EXISTS did.
        let mut pipe = deadpool_redis::redis::pipe();
        for facet in FACETS {
            let key = format!("lens:v2:{facet}:{viewer}");
            pipe.cmd("TTL").arg(&key);
            pipe.cmd("OBJECT").arg("IDLETIME").arg(&key);
        }
        // If the pipeline fails as a whole (OBJECT IDLETIME is an error under
        // an LFU policy, and one error reply fails the lot), fall back to what
        // this job did before: refresh whatever exists. Not knowing must cost a
        // rebuild, never a reader's freshness.
        let replies: Vec<deadpool_redis::redis::Value> = match pipe.query_async(&mut conn).await {
            Ok(replies) => replies,
            Err(e) => {
                if !state_read_failed {
                    warn!(viewer, error = %e, "blob state read failed; refreshing whatever exists");
                    state_read_failed = true;
                }
                let mut exists = Vec::with_capacity(FACETS.len() * 2);
                for facet in FACETS {
                    let found: bool = conn
                        .exists(format!("lens:v2:{facet}:{viewer}"))
                        .await
                        .unwrap_or(false);
                    exists.push(deadpool_redis::redis::Value::Int(if found {
                        -1
                    } else {
                        -2
                    }));
                    exists.push(deadpool_redis::redis::Value::Nil);
                }
                exists
            }
        };
        for (i, facet) in FACETS.iter().enumerate() {
            let ttl = replies.get(2 * i).and_then(as_int);
            let idle = replies.get(2 * i + 1).and_then(as_int);
            // -2 is "no such key": never built, expired or evicted. Not ours to
            // create; the serve path enqueues it when somebody asks.
            if ttl.is_none_or(|t| t == -2) {
                continue;
            }
            if skip_unread && !read_since_build(ttl, idle, set_ttl) {
                unread[i] += 1;
                continue;
            }
            work.push((viewer.clone(), facet));
            if limit > 0 && work.len() >= limit {
                break 'count;
            }
        }
    }
    for (facet, skipped) in FACETS.iter().zip(unread) {
        info!(
            facet,
            skipped, "blobs not read since their last build; left to lapse"
        );
    }
    let pace = if work.is_empty() {
        std::time::Duration::ZERO
    } else {
        spread / work.len() as u32
    };
    info!(
        viewers = viewers.len(),
        builds = work.len(),
        spread_seconds = spread.as_secs(),
        pace_ms = pace.as_millis(),
        limit,
        "refreshing published facets"
    );
    let mut enqueued = 0usize;
    for (i, (viewer, facet)) in work.iter().enumerate() {
        let payload = serde_json::json!({ "viewer_did": viewer, "facet": facet }).to_string();
        let result: Result<(), _> = deadpool_redis::redis::cmd("XADD")
            .arg(QUEUE)
            .arg("MAXLEN")
            .arg("~")
            .arg(100_000)
            .arg("*")
            .arg("data")
            .arg(&payload)
            .query_async(&mut conn)
            .await;
        match result {
            Ok(()) => enqueued += 1,
            Err(e) => warn!(viewer, facet, error = %e, "enqueue failed"),
        }
        if (i + 1) % 1000 == 0 {
            info!(enqueued, remaining = work.len() - i - 1, "refresh progress");
        }
        if !pace.is_zero() {
            tokio::time::sleep(pace).await;
        }
    }

    // Feed-scoped domain blobs, keyed by algorithm id rather than viewer.
    // SCAN is fine at this scale: one key per lens-enabled feed.
    let mut domains = 0usize;
    let mut cursor: u64 = 0;
    loop {
        let (next, keys): (u64, Vec<String>) = deadpool_redis::redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg("lens:v2:domain:*")
            .arg("COUNT")
            .arg(500)
            .query_async(&mut conn)
            .await
            .context("scan domain blobs")?;
        for key in keys {
            let Some(algo_id) = key.rsplit(':').next().and_then(|v| v.parse::<u32>().ok()) else {
                continue;
            };
            let payload =
                serde_json::json!({ "facet": "domain", "feed_algo_id": algo_id }).to_string();
            let result: Result<(), _> = deadpool_redis::redis::cmd("XADD")
                .arg(QUEUE)
                .arg("MAXLEN")
                .arg("~")
                .arg(100_000)
                .arg("*")
                .arg("data")
                .arg(&payload)
                .query_async(&mut conn)
                .await;
            match result {
                Ok(()) => domains += 1,
                Err(e) => warn!(algo_id, error = %e, "domain enqueue failed"),
            }
        }
        cursor = next;
        if cursor == 0 {
            break;
        }
    }

    info!(enqueued, domains, "refresh complete");
    Ok(())
}

/// Slack on the read test, in seconds. TTL and idle time are whole seconds
/// taken from two clocks, so an unread blob can appear to have been idle a
/// second or two less than it has existed. The price is that a read in the
/// first half minute after a build does not count.
const READ_SLACK_SECONDS: i64 = 30;

/// Whether a blob has been read since the builder last wrote it.
///
/// The builder writes with `SET EX set_ttl`, so `set_ttl - ttl` is how long ago
/// that was, and nothing else re-arms a v2 blob's TTL. The same write resets
/// the key's idle clock, after which only a real read (`GET`, from the serve
/// path) resets it again. So a blob nobody read has been idle exactly as long
/// as it has existed, and one that was read has been idle for less.
///
/// A blob with more TTL left than `set_ttl` was written under a longer TTL —
/// the state every blob is in right after `LENS_SET_TTL_SECONDS` is lowered —
/// and its age cannot be read off the TTL. It is refreshed unless it has been
/// idle for longer than a whole `set_ttl`: under the current TTL a blob left
/// alone that long would already be gone, so it is not one to keep alive.
///
/// Every other doubtful case answers `true`: no TTL at all, or no idle time to
/// go on. Being wrong that way costs one rebuild; being wrong the other way
/// leaves an active reader's lens to go stale.
fn read_since_build(ttl: Option<i64>, idle: Option<i64>, set_ttl: i64) -> bool {
    let (Some(ttl), Some(idle)) = (ttl, idle) else {
        return true;
    };
    if ttl < 0 || idle < 0 {
        return true;
    }
    if ttl > set_ttl {
        return idle <= set_ttl;
    }
    let age = set_ttl - ttl;
    idle + READ_SLACK_SECONDS < age
}

fn as_int(value: &deadpool_redis::redis::Value) -> Option<i64> {
    match value {
        deadpool_redis::redis::Value::Int(n) => Some(*n),
        _ => None,
    }
}

/// A boolean env var: `false`, `0`, `no` and `off` are false, anything else
/// set is true, and unset or empty is the default.
fn env_bool(name: &str, default: bool) -> bool {
    match std::env::var(name).ok().filter(|v| !v.is_empty()) {
        Some(v) => !matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "false" | "0" | "no" | "off"
        ),
        None => default,
    }
}

/// A numeric env var, or its default when unset, empty or unparseable.
fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .filter(|v| !v.is_empty())
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    const WEEK: i64 = 604_800;

    #[test]
    fn a_blob_written_under_a_longer_ttl_is_judged_by_idle_time_alone() {
        const TWO_DAYS: i64 = 172_800;
        // Written with a 7-day TTL a day ago, TTL since lowered to 2 days.
        // Its age is unknowable, so it is refreshed...
        assert!(read_since_build(
            Some(WEEK - 86_400),
            Some(86_400),
            TWO_DAYS
        ));
        assert!(read_since_build(Some(WEEK - 86_400), Some(600), TWO_DAYS));
        // ...unless nobody has touched it for longer than the new TTL.
        assert!(!read_since_build(
            Some(WEEK - 259_200),
            Some(259_200),
            TWO_DAYS
        ));
    }

    #[test]
    fn an_unread_blob_has_been_idle_as_long_as_it_has_existed() {
        // Built 20h ago, idle 20h: nobody has read it.
        assert!(!read_since_build(Some(WEEK - 72_000), Some(72_000), WEEK));
        // The two clocks disagreeing by a second either way changes nothing.
        assert!(!read_since_build(Some(WEEK - 72_000), Some(71_999), WEEK));
        assert!(!read_since_build(Some(WEEK - 72_000), Some(72_001), WEEK));
        // Skipped last night too: two days old, two days idle.
        assert!(!read_since_build(Some(WEEK - 172_800), Some(172_800), WEEK));
    }

    #[test]
    fn a_read_at_any_point_after_the_build_counts() {
        // Built 20h ago, read an hour ago.
        assert!(read_since_build(Some(WEEK - 72_000), Some(3_600), WEEK));
        // Built 20h ago, read once, a minute after the build.
        assert!(read_since_build(Some(WEEK - 72_000), Some(71_940), WEEK));
        // Skipped for two nights, then its reader came back.
        assert!(read_since_build(Some(WEEK - 172_800), Some(600), WEEK));
    }

    #[test]
    fn anything_doubtful_is_refreshed() {
        // No reply, or not a number.
        assert!(read_since_build(None, Some(10), WEEK));
        assert!(read_since_build(Some(WEEK - 72_000), None, WEEK));
        // A key with no TTL (-1): not written by the builder as we know it.
        assert!(read_since_build(Some(-1), Some(72_000), WEEK));
        // More TTL left than we think the builder sets: our set_ttl is wrong.
        assert!(read_since_build(Some(WEEK + 1), Some(72_000), WEEK));
    }

    #[test]
    fn replies_that_are_not_integers_are_unknown() {
        use deadpool_redis::redis::Value;
        assert_eq!(as_int(&Value::Int(42)), Some(42));
        assert_eq!(as_int(&Value::Nil), None);
        assert_eq!(as_int(&Value::BulkString(b"42".to_vec())), None);
    }
}
