//! Opt-in, bounded measurements of the existing process scans.

use std::{
    cell::Cell,
    sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    time::Instant,
};

static ENABLED: AtomicBool = AtomicBool::new(false);
static SCANS: [ScanCounters; 4] = [const { ScanCounters::new() }; 4];
static BARRIER_TIMEOUTS: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static TALLY: Cell<Option<Tally>> = const { Cell::new(None) };
}

/// Turn on process scan measurement for this daemon.
pub fn enable() {
    ENABLED.store(true, Relaxed);
}

/// Measurements for one process scan path.
#[derive(Clone, Copy)]
pub struct ScanSnapshot {
    /// Stable label for the scan path.
    pub kind: &'static str,
    /// Number of completed scan attempts, including failures.
    pub count: u64,
    /// Number of failed attempts.
    pub errors: u64,
    /// Number of attempts that exceeded the process inspection bound.
    pub limit_hits: u64,
    /// Sum of measured scan wall times in microseconds.
    pub total_us: u64,
    /// Wall time of the slowest scan since enablement, in microseconds.
    pub max_us: u64,
    /// Entries in the most recent successful result, or absent before a success.
    pub entries: Option<u64>,
    /// Parsed zombie stat records in the most recent successful result.
    pub zombie_reads: Option<u64>,
    /// Parsed zombie stat records whose parent PID was the daemon.
    pub daemon_child_zombie_reads: Option<u64>,
    /// Direct-child zombie stat reads split into git, bwrap and other.
    pub daemon_child_zombie_commands: Option<[u64; 3]>,
}

#[derive(Default, Clone, Copy)]
struct Tally {
    zombies: u64,
    child_commands: [u64; 3],
}

struct ScanCounters {
    count: AtomicU64,
    errors: AtomicU64,
    limit_hits: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    entries: AtomicU64,
    zombies: AtomicU64,
    child_commands: [AtomicU64; 3],
    succeeded: AtomicBool,
}

impl ScanCounters {
    const fn new() -> Self {
        Self {
            count: AtomicU64::new(0),
            errors: AtomicU64::new(0),
            limit_hits: AtomicU64::new(0),
            total_us: AtomicU64::new(0),
            max_us: AtomicU64::new(0),
            entries: AtomicU64::new(0),
            zombies: AtomicU64::new(0),
            child_commands: [const { AtomicU64::new(0) }; 3],
            succeeded: AtomicBool::new(false),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum ScanKind {
    #[cfg(target_os = "linux")]
    OwnershipScoped = 0,
    #[cfg(target_os = "linux")]
    OwnershipFallback = 1,
    LifecycleFull = 2,
    #[cfg(target_os = "linux")]
    DiscoveryScoped = 3,
}

/// Return current scan totals without locking or triggering a scan.
pub fn scans() -> [ScanSnapshot; 4] {
    let labels = [
        "ownership_scoped",
        "ownership_fallback",
        "lifecycle_full",
        "discovery_scoped",
    ];
    std::array::from_fn(|i| {
        let c = &SCANS[i];
        let available = c.succeeded.load(std::sync::atomic::Ordering::Acquire);
        let linux = available && cfg!(target_os = "linux");
        let commands = linux.then(|| c.child_commands.each_ref().map(|n| n.load(Relaxed)));
        ScanSnapshot {
            kind: labels[i],
            count: c.count.load(Relaxed),
            errors: c.errors.load(Relaxed),
            limit_hits: c.limit_hits.load(Relaxed),
            total_us: c.total_us.load(Relaxed),
            max_us: c.max_us.load(Relaxed),
            entries: available.then(|| c.entries.load(Relaxed)),
            zombie_reads: linux.then(|| c.zombies.load(Relaxed)),
            daemon_child_zombie_reads: commands.map(|counts| counts.iter().sum()),
            daemon_child_zombie_commands: commands,
        }
    })
}

/// Number of lifecycle wait requests that failed to complete their barrier.
pub fn barrier_timeouts() -> u64 {
    BARRIER_TIMEOUTS.load(Relaxed)
}

pub(crate) fn barrier_timeout() {
    if ENABLED.load(Relaxed) {
        BARRIER_TIMEOUTS.fetch_add(1, Relaxed);
    }
}

pub(crate) fn scan<K, V>(
    kind: ScanKind,
    operation: impl FnOnce() -> anyhow::Result<std::collections::HashMap<K, V>>,
) -> anyhow::Result<std::collections::HashMap<K, V>> {
    if !ENABLED.load(Relaxed) {
        return operation();
    }
    let started = Instant::now();
    TALLY.set(Some(Tally::default()));
    let result = operation();
    let tally = TALLY.take().unwrap_or_default();
    let elapsed = started.elapsed().as_micros().try_into().unwrap_or(u64::MAX);
    let counters = &SCANS[kind as usize];
    counters.total_us.fetch_add(elapsed, Relaxed);
    counters.max_us.fetch_max(elapsed, Relaxed);
    match &result {
        Ok(table) => {
            counters.entries.store(table.len() as u64, Relaxed);
            counters.zombies.store(tally.zombies, Relaxed);
            for (counter, count) in counters.child_commands.iter().zip(tally.child_commands) {
                counter.store(count, Relaxed);
            }
            counters
                .succeeded
                .store(true, std::sync::atomic::Ordering::Release);
        }
        Err(error) => {
            counters.errors.fetch_add(1, Relaxed);
            if error.chain().any(|cause| {
                matches!(
                    cause.to_string().as_str(),
                    "process inspection bound exceeded" | "pane process inspection bound exceeded"
                )
            }) {
                counters.limit_hits.fetch_add(1, Relaxed);
            }
        }
    }
    counters.count.fetch_add(1, Relaxed);
    result
}

#[cfg(target_os = "linux")]
pub(crate) fn zombie_stat(parent: i32, prefix: &str) {
    if let Some(mut tally) = TALLY.get() {
        tally.zombies += 1;
        if parent == std::process::id() as i32 {
            let command = prefix.split_once('(').map(|(_, name)| name);
            let bucket = match command {
                Some("git") => 0,
                Some("bwrap") => 1,
                _ => 2,
            };
            tally.child_commands[bucket] += 1;
        }
        TALLY.set(Some(tally));
    }
}
