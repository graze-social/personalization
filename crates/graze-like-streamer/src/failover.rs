//! Jetstream host failover.
//!
//! The like streamer resumes from a cursor, so a host that accepts the connection and then
//! delivers nothing new is easy to miss: the streamer connects, goes quiet, hits the stale
//! timeout, and reconnects to the same host with the same cursor, for as long as the host stays
//! that way. On 2026-12-07 `jetstream2.us-east` did exactly that for six hours.
//!
//! This module decides when to give up on a host and which one to try next, and works out the
//! cursor to resume from. It does no I/O, so the decisions can be unit tested.
//!
//! The rules:
//! - A connection is *unproductive* when it ends (stale timeout, connect error, reset) without
//!   the cursor moving past where it resumed.
//! - After `threshold` unproductive connections in a row, move to the next host in the list,
//!   wrapping around at the end.
//! - A connection that does move the cursor resets the count. There is no preference for the
//!   primary once it has been left: the streamer stays on a fallback until that host is
//!   unproductive in turn.
//! - With a single host nothing ever rotates.

use std::time::Duration;

/// The host part of a WebSocket URL, for logging (`wss://host:port/path` -> `host:port`).
///
/// Drops the scheme, any userinfo, the path and the query. Returns an empty string when the URL
/// has no host.
pub fn host_of(url: &str) -> &str {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or(rest);
    authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host)
}

/// Split `JETSTREAM_FALLBACK_URLS` into the fallbacks worth keeping, in order.
///
/// Entries are separated by commas or whitespace. An entry is kept when it is a `ws://` or
/// `wss://` URL with a host, and is neither the primary nor a repeat of an earlier entry. A host
/// still holding an unexpanded `$(VAR)` (Kubernetes leaves those in place when the variable is
/// not defined) is rejected too. Returns `(kept, rejected)` so the caller can say what it
/// ignored.
pub fn parse_fallback_urls(raw: &str, primary: &str) -> (Vec<String>, Vec<String>) {
    let mut kept: Vec<String> = Vec::new();
    let mut rejected: Vec<String> = Vec::new();

    for entry in raw.split(|c: char| c == ',' || c.is_whitespace()) {
        if entry.is_empty() {
            continue;
        }
        let is_websocket = entry.starts_with("ws://") || entry.starts_with("wss://");
        let host = host_of(entry);
        if !is_websocket || host.is_empty() || host.contains('$') {
            rejected.push(entry.to_string());
            continue;
        }
        if entry == primary || kept.iter().any(|k| k == entry) {
            continue;
        }
        kept.push(entry.to_string());
    }

    (kept, rejected)
}

/// What one connection amounted to, as far as the host's usefulness goes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionOutcome {
    /// The cursor moved past where the connection resumed.
    Progressed,
    /// The connection failed or ended, and the cursor did not move.
    Unproductive,
}

/// A move from one host to the next.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rotation {
    /// URL of the host being left.
    pub from_url: String,
    /// URL of the host to connect to next.
    pub to_url: String,
    /// How many unproductive connections in a row caused it.
    pub unproductive_connections: u32,
}

/// Which Jetstream host to connect to, and when to move on.
#[derive(Debug, Clone)]
pub struct HostFailover {
    /// Primary first, then fallbacks in order. Never empty.
    urls: Vec<String>,
    /// Index of the host in use.
    current: usize,
    /// Unproductive connections in a row before rotating.
    threshold: u32,
    /// Unproductive connections in a row on the current host.
    unproductive: u32,
    /// The host whose clock the stored cursor is known to come from.
    ///
    /// Jetstream stamps `time_us` when an instance receives an event, so two instances give the
    /// same event slightly different cursors. `None` means the cursor was written before this
    /// process started and several hosts are configured, so it may belong to any of them.
    cursor_host: Option<usize>,
}

impl HostFailover {
    /// `threshold` is the number of unproductive connections in a row before rotating; values
    /// below 1 are treated as 1.
    pub fn new(primary: String, fallbacks: Vec<String>, threshold: u32) -> Self {
        let mut urls = vec![primary];
        urls.extend(fallbacks);
        // With one host the cursor can only be that host's, which keeps a single `JETSTREAM_URL`
        // behaving as it always has: no rotation and no rewind.
        let cursor_host = if urls.len() == 1 { Some(0) } else { None };
        Self {
            urls,
            current: 0,
            threshold: threshold.max(1),
            unproductive: 0,
            cursor_host,
        }
    }

    /// URL of the host to connect to.
    pub fn current_url(&self) -> &str {
        &self.urls[self.current]
    }

    /// Every configured URL, primary first.
    pub fn urls(&self) -> &[String] {
        &self.urls
    }

    /// Unproductive connections in a row on the current host.
    pub fn unproductive_connections(&self) -> u32 {
        self.unproductive
    }

    /// Whether the next connection should resume a little before the stored cursor.
    ///
    /// True when the cursor is not known to come from the current host: after a rotation, until
    /// the new host has moved the cursor, and at startup when several hosts are configured.
    pub fn cursor_needs_rewind(&self) -> bool {
        self.cursor_host != Some(self.current)
    }

    /// Record how a connection to the current host ended. Returns the rotation, if this outcome
    /// caused one.
    ///
    /// Failures that say nothing about the host (Redis being down, for one) should not be
    /// recorded at all.
    pub fn record(&mut self, outcome: ConnectionOutcome) -> Option<Rotation> {
        match outcome {
            ConnectionOutcome::Progressed => {
                self.unproductive = 0;
                self.cursor_host = Some(self.current);
                None
            }
            ConnectionOutcome::Unproductive => {
                self.unproductive = self.unproductive.saturating_add(1);
                if self.urls.len() < 2 || self.unproductive < self.threshold {
                    return None;
                }
                let from = self.current;
                self.current = (self.current + 1) % self.urls.len();
                let rotation = Rotation {
                    from_url: self.urls[from].clone(),
                    to_url: self.urls[self.current].clone(),
                    unproductive_connections: self.unproductive,
                };
                self.unproductive = 0;
                Some(rotation)
            }
        }
    }
}

/// Where a connection picks the stream up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumePlan {
    /// Cursor to send to Jetstream. `None` connects at the live tail.
    pub cursor: Option<String>,
    /// The stored cursor in microseconds, when it is numeric.
    pub stored_us: Option<i64>,
    /// Microseconds the cursor was moved back to cover a host switch. 0 when it was not.
    pub rewound_us: i64,
}

impl ResumePlan {
    /// Plan a resume from the cursor stored in Redis.
    ///
    /// `rewind` is how far to move the cursor back when it may come from another host's clock;
    /// `None` resumes exactly where the cursor says. A cursor that is not a number is passed
    /// through untouched.
    pub fn new(stored: Option<&str>, rewind: Option<Duration>) -> Self {
        let Some(stored) = stored else {
            return Self {
                cursor: None,
                stored_us: None,
                rewound_us: 0,
            };
        };
        let Ok(stored_us) = stored.parse::<i64>() else {
            return Self {
                cursor: Some(stored.to_string()),
                stored_us: None,
                rewound_us: 0,
            };
        };

        let rewind_us = rewind.map_or(0, |d| i64::try_from(d.as_micros()).unwrap_or(i64::MAX));
        let resume_us = stored_us.saturating_sub(rewind_us).max(0);
        if resume_us == stored_us {
            return Self {
                cursor: Some(stored.to_string()),
                stored_us: Some(stored_us),
                rewound_us: 0,
            };
        }
        Self {
            cursor: Some(resume_us.to_string()),
            stored_us: Some(stored_us),
            rewound_us: stored_us - resume_us,
        }
    }

    /// The cursor sent to Jetstream, in microseconds, when it is numeric.
    pub fn cursor_us(&self) -> Option<i64> {
        self.stored_us.map(|stored| stored - self.rewound_us)
    }

    /// How far behind `now_us` this resume starts, in whole seconds.
    pub fn cursor_age_secs(&self, now_us: i64) -> Option<i64> {
        self.cursor_us()
            .map(|cursor| now_us.saturating_sub(cursor) / 1_000_000)
    }
}

/// How far the cursor moved over one connection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CursorProgress {
    /// The stored cursor the connection started from. `None` at the live tail.
    resumed_from: Option<i64>,
    /// The lowest cursor this connection may commit.
    ///
    /// Set only when the resume was rewound. Events replayed from inside the rewind window are
    /// stamped earlier than the stored cursor; committing their timestamps would move the cursor
    /// backwards, and a connection that died there would leave it behind where it began.
    commit_floor: Option<i64>,
    /// The highest cursor committed during the connection.
    committed: Option<i64>,
}

impl CursorProgress {
    /// Start tracking a connection that resumes as `plan` describes.
    pub fn resuming(plan: &ResumePlan) -> Self {
        Self {
            resumed_from: plan.stored_us,
            commit_floor: if plan.rewound_us > 0 {
                plan.stored_us
            } else {
                None
            },
            committed: None,
        }
    }

    /// The cursor to store for an event stamped `timestamp_us`: never below the floor.
    pub fn clamp(&self, timestamp_us: i64) -> i64 {
        self.commit_floor
            .map_or(timestamp_us, |floor| timestamp_us.max(floor))
    }

    /// Note that `cursor_us` was committed to Redis.
    pub fn record_commit(&mut self, cursor_us: i64) {
        self.committed = Some(self.committed.map_or(cursor_us, |c| c.max(cursor_us)));
    }

    /// Whether the cursor moved past where the connection resumed.
    ///
    /// Jetstream replays from the cursor inclusive, so a connection that only received the
    /// event at the cursor again has not advanced.
    pub fn advanced(&self) -> bool {
        match (self.committed, self.resumed_from) {
            (Some(committed), Some(resumed_from)) => committed > resumed_from,
            (Some(_), None) => true,
            (None, _) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EAST2: &str = "wss://jetstream2.us-east.bsky.network/subscribe";
    const EAST1: &str = "wss://jetstream1.us-east.bsky.network/subscribe";
    const WEST1: &str = "wss://jetstream1.us-west.bsky.network/subscribe";

    fn failover(fallbacks: &[&str], threshold: u32) -> HostFailover {
        HostFailover::new(
            EAST2.to_string(),
            fallbacks.iter().map(|s| s.to_string()).collect(),
            threshold,
        )
    }

    /// Record `n` unproductive connections and return the rotations they caused.
    fn unproductive(hosts: &mut HostFailover, n: u32) -> Vec<Rotation> {
        (0..n)
            .filter_map(|_| hosts.record(ConnectionOutcome::Unproductive))
            .collect()
    }

    // ── Rotation ────────────────────────────────────────────────────────────────

    #[test]
    fn rotates_after_threshold_unproductive_connections() {
        let mut hosts = failover(&[EAST1], 3);

        assert_eq!(hosts.record(ConnectionOutcome::Unproductive), None);
        assert_eq!(hosts.record(ConnectionOutcome::Unproductive), None);
        assert_eq!(hosts.current_url(), EAST2);
        assert_eq!(hosts.unproductive_connections(), 2);

        let rotation = hosts.record(ConnectionOutcome::Unproductive);
        assert_eq!(
            rotation,
            Some(Rotation {
                from_url: EAST2.to_string(),
                to_url: EAST1.to_string(),
                unproductive_connections: 3,
            })
        );
        assert_eq!(hosts.current_url(), EAST1);
        // The new host starts with a clean count.
        assert_eq!(hosts.unproductive_connections(), 0);
    }

    #[test]
    fn progress_resets_the_count() {
        let mut hosts = failover(&[EAST1], 3);

        assert!(unproductive(&mut hosts, 2).is_empty());
        assert_eq!(hosts.record(ConnectionOutcome::Progressed), None);
        assert_eq!(hosts.unproductive_connections(), 0);

        // Two more are not enough: the count started over.
        assert!(unproductive(&mut hosts, 2).is_empty());
        assert_eq!(hosts.current_url(), EAST2);

        assert_eq!(unproductive(&mut hosts, 1).len(), 1);
        assert_eq!(hosts.current_url(), EAST1);
    }

    #[test]
    fn single_host_never_rotates() {
        let mut hosts = failover(&[], 3);

        assert!(unproductive(&mut hosts, 500).is_empty());
        assert_eq!(hosts.current_url(), EAST2);
        // The count keeps climbing so the log shows how long the host has been dead.
        assert_eq!(hosts.unproductive_connections(), 500);
        assert!(!hosts.cursor_needs_rewind());
    }

    #[test]
    fn wraps_around_the_list() {
        let mut hosts = failover(&[EAST1, WEST1], 2);

        let rotations = unproductive(&mut hosts, 6);
        let path: Vec<(&str, &str)> = rotations
            .iter()
            .map(|r| (r.from_url.as_str(), r.to_url.as_str()))
            .collect();
        assert_eq!(path, vec![(EAST2, EAST1), (EAST1, WEST1), (WEST1, EAST2)]);
        assert_eq!(hosts.current_url(), EAST2);
    }

    #[test]
    fn stays_on_a_working_fallback() {
        let mut hosts = failover(&[EAST1], 3);
        assert_eq!(unproductive(&mut hosts, 3).len(), 1);
        assert_eq!(hosts.current_url(), EAST1);

        // Any amount of progress, with the odd bad connection in between, never goes back.
        for _ in 0..50 {
            assert_eq!(hosts.record(ConnectionOutcome::Progressed), None);
            assert!(unproductive(&mut hosts, 2).is_empty());
        }
        assert_eq!(hosts.current_url(), EAST1);

        // Only the fallback going unproductive itself moves on.
        assert_eq!(hosts.record(ConnectionOutcome::Progressed), None);
        let rotations = unproductive(&mut hosts, 3);
        assert_eq!(rotations.len(), 1);
        assert_eq!(rotations[0].to_url, EAST2);
    }

    #[test]
    fn threshold_below_one_is_treated_as_one() {
        let mut hosts = failover(&[EAST1], 0);
        assert_eq!(unproductive(&mut hosts, 1).len(), 1);
        assert_eq!(hosts.current_url(), EAST1);
    }

    // ── Cursor rewind ───────────────────────────────────────────────────────────

    #[test]
    fn rewinds_after_a_rotation_until_the_new_host_moves_the_cursor() {
        let mut hosts = failover(&[EAST1], 1);
        hosts.record(ConnectionOutcome::Progressed);
        assert!(!hosts.cursor_needs_rewind());

        // Rotated: the cursor is still east2's.
        assert_eq!(unproductive(&mut hosts, 1).len(), 1);
        assert!(hosts.cursor_needs_rewind());

        // east1 moves it: the cursor is east1's now.
        hosts.record(ConnectionOutcome::Progressed);
        assert!(!hosts.cursor_needs_rewind());
    }

    #[test]
    fn no_rewind_when_rotation_returns_to_the_host_that_wrote_the_cursor() {
        let mut hosts = failover(&[EAST1], 1);
        hosts.record(ConnectionOutcome::Progressed);

        // east2 -> east1 (nothing delivered) -> back to east2, whose cursor it still is.
        assert_eq!(unproductive(&mut hosts, 2).len(), 2);
        assert_eq!(hosts.current_url(), EAST2);
        assert!(!hosts.cursor_needs_rewind());
    }

    #[test]
    fn several_hosts_rewind_at_startup() {
        // The cursor in Redis may have been written while on a fallback.
        assert!(failover(&[EAST1], 3).cursor_needs_rewind());
        assert!(!failover(&[], 3).cursor_needs_rewind());
    }

    // ── Resume plan ─────────────────────────────────────────────────────────────

    #[test]
    fn resume_without_rewind_sends_the_stored_cursor() {
        let plan = ResumePlan::new(Some("1765123200000000"), None);
        assert_eq!(plan.cursor.as_deref(), Some("1765123200000000"));
        assert_eq!(plan.stored_us, Some(1_765_123_200_000_000));
        assert_eq!(plan.rewound_us, 0);
    }

    #[test]
    fn resume_with_rewind_moves_the_cursor_back() {
        let plan = ResumePlan::new(Some("1765123200000000"), Some(Duration::from_secs(5)));
        assert_eq!(plan.cursor.as_deref(), Some("1765123195000000"));
        assert_eq!(plan.stored_us, Some(1_765_123_200_000_000));
        assert_eq!(plan.rewound_us, 5_000_000);
        assert_eq!(plan.cursor_us(), Some(1_765_123_195_000_000));
    }

    #[test]
    fn resume_with_no_stored_cursor_is_the_live_tail() {
        let plan = ResumePlan::new(None, Some(Duration::from_secs(5)));
        assert_eq!(plan.cursor, None);
        assert_eq!(plan.cursor_age_secs(1_765_123_200_000_000), None);
    }

    #[test]
    fn resume_passes_a_non_numeric_cursor_through() {
        let plan = ResumePlan::new(Some("not-a-number"), Some(Duration::from_secs(5)));
        assert_eq!(plan.cursor.as_deref(), Some("not-a-number"));
        assert_eq!(plan.stored_us, None);
        assert_eq!(plan.rewound_us, 0);
    }

    #[test]
    fn resume_rewind_stops_at_zero() {
        let plan = ResumePlan::new(Some("2000000"), Some(Duration::from_secs(5)));
        assert_eq!(plan.cursor.as_deref(), Some("0"));
        assert_eq!(plan.rewound_us, 2_000_000);

        let zero = ResumePlan::new(Some("1000"), Some(Duration::ZERO));
        assert_eq!(zero.cursor.as_deref(), Some("1000"));
        assert_eq!(zero.rewound_us, 0);
    }

    #[test]
    fn cursor_age_is_measured_from_the_cursor_actually_sent() {
        let now = 1_765_123_200_000_000;
        let six_hours_ago = now - 6 * 3600 * 1_000_000;

        let plain = ResumePlan::new(Some(&six_hours_ago.to_string()), None);
        assert_eq!(plain.cursor_age_secs(now), Some(21_600));

        let rewound = ResumePlan::new(
            Some(&six_hours_ago.to_string()),
            Some(Duration::from_secs(5)),
        );
        assert_eq!(rewound.cursor_age_secs(now), Some(21_605));
    }

    // ── Cursor progress ─────────────────────────────────────────────────────────

    #[test]
    fn replaying_only_the_event_at_the_cursor_is_not_progress() {
        // The 2026-12-07 stall: each connection got the event at the cursor and nothing else.
        let plan = ResumePlan::new(Some("1000"), None);
        let mut progress = CursorProgress::resuming(&plan);
        assert!(!progress.advanced());

        progress.record_commit(progress.clamp(1000));
        assert!(!progress.advanced());

        progress.record_commit(progress.clamp(1001));
        assert!(progress.advanced());
    }

    #[test]
    fn any_commit_at_the_live_tail_is_progress() {
        let mut progress = CursorProgress::resuming(&ResumePlan::new(None, None));
        assert!(!progress.advanced());
        progress.record_commit(42);
        assert!(progress.advanced());
    }

    #[test]
    fn a_rewound_resume_never_commits_below_the_stored_cursor() {
        let plan = ResumePlan::new(Some("10000000"), Some(Duration::from_secs(5)));
        let mut progress = CursorProgress::resuming(&plan);

        // Events from inside the rewind window keep the stored cursor, and are not progress.
        assert_eq!(progress.clamp(6_000_000), 10_000_000);
        progress.record_commit(progress.clamp(6_000_000));
        assert!(!progress.advanced());

        // Past the stored cursor the timestamp is used as it is.
        assert_eq!(progress.clamp(10_000_001), 10_000_001);
        progress.record_commit(progress.clamp(10_000_001));
        assert!(progress.advanced());
    }

    #[test]
    fn a_plain_resume_commits_timestamps_untouched() {
        let progress = CursorProgress::resuming(&ResumePlan::new(Some("10000000"), None));
        assert_eq!(progress.clamp(1), 1);
    }

    // ── URL handling ────────────────────────────────────────────────────────────

    #[test]
    fn host_of_strips_everything_but_the_host() {
        assert_eq!(host_of(EAST2), "jetstream2.us-east.bsky.network");
        assert_eq!(
            host_of("ws://localhost:6008/subscribe?x=1"),
            "localhost:6008"
        );
        assert_eq!(
            host_of("wss://user:secret@example.com/subscribe"),
            "example.com"
        );
        assert_eq!(host_of("example.com"), "example.com");
        assert_eq!(host_of("wss:///subscribe"), "");
    }

    #[test]
    fn fallback_urls_are_split_filtered_and_deduplicated() {
        let raw = format!(" {EAST1}, {WEST1}\n{EAST1},{EAST2},, ");
        let (kept, rejected) = parse_fallback_urls(&raw, EAST2);
        assert_eq!(kept, vec![EAST1.to_string(), WEST1.to_string()]);
        assert!(rejected.is_empty());
    }

    #[test]
    fn fallback_urls_without_a_host_or_scheme_are_rejected() {
        // `wss://$(JETSTREAM_HOST_FALLBACK)/subscribe` with the ConfigMap key empty or unset.
        let raw = format!(
            "wss:///subscribe,jetstream1.us-east.bsky.network,wss://$(JETSTREAM_HOST_FALLBACK)/subscribe,{EAST1}"
        );
        let (kept, rejected) = parse_fallback_urls(&raw, EAST2);
        assert_eq!(kept, vec![EAST1.to_string()]);
        assert_eq!(
            rejected,
            vec![
                "wss:///subscribe".to_string(),
                "jetstream1.us-east.bsky.network".to_string(),
                "wss://$(JETSTREAM_HOST_FALLBACK)/subscribe".to_string(),
            ]
        );
    }

    #[test]
    fn empty_fallback_setting_means_no_fallbacks() {
        assert_eq!(parse_fallback_urls("", EAST2), (vec![], vec![]));
        assert_eq!(parse_fallback_urls(" , ", EAST2), (vec![], vec![]));
    }
}
