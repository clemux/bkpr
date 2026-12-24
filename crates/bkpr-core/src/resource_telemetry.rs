//! Opt-in, bounded measurements of the existing process scans.

use std::{
    cell::RefCell,
    sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    time::Instant,
};

static ENABLED: AtomicBool = AtomicBool::new(false);
static SCANS: [ScanCounters; 4] = [const { ScanCounters::new() }; 4];
const SCAN_LABELS: [&str; 4] = [
    "ownership_scoped",
    "ownership_fallback",
    "lifecycle_full",
    "discovery_scoped",
];
static BARRIER_TIMEOUTS: AtomicU64 = AtomicU64::new(0);
#[cfg(target_os = "linux")]
static ADOPTEE_REAPS: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static TALLY: RefCell<Option<Tally>> = const { RefCell::new(None) };
}

/// Turn on process scan measurement for this daemon.
pub fn enable() {
    ENABLED.store(true, Relaxed);
}

pub(crate) fn enabled() -> bool {
    ENABLED.load(Relaxed)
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
    /// Sum of measured scanning-thread CPU times in microseconds.
    pub cpu_total_us: u64,
    /// Attempts with a successful CPU-time measurement.
    pub cpu_samples: u64,
    /// Entries in the most recent successful result, or absent before a success.
    pub entries: Option<u64>,
    /// Parsed zombie stat records in the most recent successful result.
    pub zombie_reads: Option<u64>,
    /// Parsed zombie stat records whose parent PID was the daemon.
    pub daemon_child_zombie_reads: Option<u64>,
    /// Direct-child zombie stat reads split into git, bwrap and other.
    pub daemon_child_zombie_commands: Option<[u64; 3]>,
    /// Unique zombie children in the latest scoped result, split into children
    /// with an exact retained pane identity and children without one.
    pub daemon_child_zombies_by_ownership: Option<[u32; 2]>,
}

#[derive(Default)]
struct Tally {
    zombies: u64,
    child_commands: [u64; 3],
    #[cfg(target_os = "linux")]
    scoped: Option<OwnedZombieTally>,
    #[cfg(target_os = "linux")]
    daemon_pid: i32,
}

#[cfg(target_os = "linux")]
#[derive(Default)]
struct OwnedZombieTally {
    identities: std::collections::HashSet<(i32, u64)>,
    counts: Option<[u32; 2]>,
}

#[cfg(target_os = "linux")]
impl OwnedZombieTally {
    fn classify(
        &mut self,
        daemon: i32,
        retained: &std::collections::BTreeMap<i32, u64>,
        table: &std::collections::HashMap<i32, crate::harness_process::Process>,
    ) {
        let mut counts = [0; 2];
        for &(pid, birth) in &self.identities {
            if table
                .get(&pid)
                .is_some_and(|p| p.parent == daemon && p.birth_ticks == birth)
            {
                counts[usize::from(retained.get(&pid) != Some(&birth))] += 1;
            }
        }
        self.counts = Some(counts);
    }
}

struct ScanCounters {
    count: AtomicU64,
    errors: AtomicU64,
    limit_hits: AtomicU64,
    total_us: AtomicU64,
    max_us: AtomicU64,
    window_max_plus_one: AtomicU64,
    cpu_total_us: AtomicU64,
    cpu_samples: AtomicU64,
    entries: AtomicU64,
    zombies: AtomicU64,
    child_commands: [AtomicU64; 3],
    ownership_zombies: AtomicU64,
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
            window_max_plus_one: AtomicU64::new(0),
            cpu_total_us: AtomicU64::new(0),
            cpu_samples: AtomicU64::new(0),
            entries: AtomicU64::new(0),
            zombies: AtomicU64::new(0),
            child_commands: [const { AtomicU64::new(0) }; 3],
            ownership_zombies: AtomicU64::new(u64::MAX),
            succeeded: AtomicBool::new(false),
        }
    }

    fn record_timing(&self, wall_us: u64, cpu_us: Option<u64>) {
        self.total_us.fetch_add(wall_us, Relaxed);
        self.max_us.fetch_max(wall_us, Relaxed);
        self.window_max_plus_one
            .fetch_max(wall_us.saturating_add(1), Relaxed);
        if let Some(cpu_us) = cpu_us {
            self.cpu_total_us.fetch_add(cpu_us, Relaxed);
            self.cpu_samples.fetch_add(1, Relaxed);
        }
    }

    fn take_window_max_us(&self) -> Option<u64> {
        self.window_max_plus_one.swap(0, Relaxed).checked_sub(1)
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
    std::array::from_fn(|i| {
        let c = &SCANS[i];
        let available = c.succeeded.load(std::sync::atomic::Ordering::Acquire);
        let linux = available && cfg!(target_os = "linux");
        let commands = linux.then(|| c.child_commands.each_ref().map(|n| n.load(Relaxed)));
        let ownership_zombies = c.ownership_zombies.load(Relaxed);
        ScanSnapshot {
            kind: SCAN_LABELS[i],
            count: c.count.load(Relaxed),
            errors: c.errors.load(Relaxed),
            limit_hits: c.limit_hits.load(Relaxed),
            total_us: c.total_us.load(Relaxed),
            max_us: c.max_us.load(Relaxed),
            cpu_total_us: c.cpu_total_us.load(Relaxed),
            cpu_samples: c.cpu_samples.load(Relaxed),
            entries: available.then(|| c.entries.load(Relaxed)),
            zombie_reads: linux.then(|| c.zombies.load(Relaxed)),
            daemon_child_zombie_reads: commands.map(|counts| counts.iter().sum()),
            daemon_child_zombie_commands: commands,
            daemon_child_zombies_by_ownership: (ownership_zombies != u64::MAX)
                .then_some([(ownership_zombies >> 32) as u32, ownership_zombies as u32]),
        }
    })
}

/// Drain the maximum elapsed scan time since the previous call, in scan order.
///
/// The single exporter calls this once per collection interval. An empty
/// interval has no value, while cumulative totals remain available in [`scans`].
pub fn take_scan_window_maxima_us() -> [(&'static str, Option<u64>); 4] {
    std::array::from_fn(|i| (SCAN_LABELS[i], SCANS[i].take_window_max_us()))
}

/// Number of lifecycle wait requests that failed to complete their barrier.
pub fn barrier_timeouts() -> u64 {
    BARRIER_TIMEOUTS.load(Relaxed)
}

pub(crate) fn barrier_timeout() {
    if enabled() {
        BARRIER_TIMEOUTS.fetch_add(1, Relaxed);
    }
}

/// Successful exact-PID waits by the Linux adopted pane child reaper.
#[cfg(target_os = "linux")]
pub fn successful_adoptee_reaps() -> u64 {
    ADOPTEE_REAPS.load(Relaxed)
}

#[cfg(target_os = "linux")]
pub(crate) fn adoptee_reaped() {
    if enabled() {
        ADOPTEE_REAPS.fetch_add(1, Relaxed);
    }
}

pub(crate) fn scan<K, V>(
    kind: ScanKind,
    operation: impl FnOnce() -> anyhow::Result<std::collections::HashMap<K, V>>,
) -> anyhow::Result<std::collections::HashMap<K, V>> {
    if !enabled() {
        return operation();
    }
    let started = Instant::now();
    let cpu_started = thread_cpu_us();
    #[cfg(target_os = "linux")]
    let tally = Tally {
        scoped: matches!(kind, ScanKind::OwnershipScoped).then(OwnedZombieTally::default),
        daemon_pid: std::process::id() as i32,
        ..Tally::default()
    };
    #[cfg(not(target_os = "linux"))]
    let tally = Tally::default();
    TALLY.set(Some(tally));
    let result = operation();
    let cpu_elapsed = cpu_started.and_then(|before| thread_cpu_us()?.checked_sub(before));
    let tally = TALLY.take().unwrap_or_default();
    let elapsed = started.elapsed().as_micros().try_into().unwrap_or(u64::MAX);
    let counters = &SCANS[kind as usize];
    counters.record_timing(elapsed, cpu_elapsed);
    match &result {
        Ok(table) => {
            counters.entries.store(table.len() as u64, Relaxed);
            counters.zombies.store(tally.zombies, Relaxed);
            for (counter, count) in counters.child_commands.iter().zip(tally.child_commands) {
                counter.store(count, Relaxed);
            }
            #[cfg(target_os = "linux")]
            if matches!(kind, ScanKind::OwnershipScoped) {
                let counts = tally.scoped.and_then(|scope| scope.counts);
                counters.ownership_zombies.store(
                    counts.map_or(u64::MAX, |[known, unknown]| {
                        (u64::from(known) << 32) | u64::from(unknown)
                    }),
                    Relaxed,
                );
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

fn thread_cpu_us() -> Option<u64> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // The syscall initializes this local timespec on success.
    if unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) } != 0 {
        return None;
    }
    let seconds = u64::try_from(time.tv_sec).ok()?;
    let nanos = u64::try_from(time.tv_nsec).ok()?;
    Some(
        seconds
            .saturating_mul(1_000_000)
            .saturating_add(nanos / 1_000),
    )
}

#[cfg(target_os = "linux")]
pub(crate) fn zombie_stat(pid: i32, birth: u64, parent: i32, prefix: &str) {
    TALLY.with_borrow_mut(|current| {
        if let Some(tally) = current {
            tally.zombies += 1;
            if parent == tally.daemon_pid {
                let command = prefix.split_once('(').map(|(_, name)| name);
                let bucket = match command {
                    Some("git") => 0,
                    Some("bwrap") => 1,
                    _ => 2,
                };
                tally.child_commands[bucket] += 1;
                if let Some(scoped) = &mut tally.scoped {
                    scoped.identities.insert((pid, birth));
                }
            }
        }
    });
}

#[cfg(target_os = "linux")]
pub(crate) fn classify_owned_zombies(
    retained: &std::collections::BTreeMap<i32, u64>,
    table: &std::collections::HashMap<i32, crate::harness_process::Process>,
) {
    TALLY.with_borrow_mut(|current| {
        if let Some(tally) = current
            && let Some(scoped) = &mut tally.scoped
        {
            scoped.classify(tally.daemon_pid, retained, table);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_intervals_drain_separately_from_cumulative_timing() {
        let scans = ScanCounters::new();
        assert_eq!(scans.take_window_max_us(), None);
        scans.record_timing(42, Some(12));
        scans.record_timing(17, None);
        assert_eq!(scans.take_window_max_us(), Some(42));
        assert_eq!(scans.take_window_max_us(), None);
        scans.record_timing(0, Some(0));
        assert_eq!(scans.take_window_max_us(), Some(0));
        assert_eq!(scans.total_us.load(Relaxed), 59);
        assert_eq!(scans.max_us.load(Relaxed), 42);
        assert_eq!(scans.cpu_total_us.load(Relaxed), 12);
        assert_eq!(scans.cpu_samples.load(Relaxed), 2);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn scoped_zombies_count_only_current_direct_children_with_exact_identity() {
        use crate::harness_process::Process;
        let process = |pid, parent, birth_ticks| Process {
            pid,
            parent,
            birth_ticks,
            group: 0,
            foreground: 0,
            tty: 0,
            stopped: true,
            identity: String::new(),
            session: 0,
        };
        let mut tally = OwnedZombieTally {
            identities: [(2, 20), (2, 20), (3, 30), (4, 40), (5, 50), (6, 60)].into(),
            counts: None,
        };
        let retained = [(2, 20), (3, 31)].into();
        let table = [
            (2, process(2, 1, 20)),
            (3, process(3, 1, 30)),
            (4, process(4, 1, 41)),
            (6, process(6, 7, 60)),
        ]
        .into();
        tally.classify(1, &retained, &table);
        assert_eq!(tally.counts, Some([1, 1]));
    }
}
