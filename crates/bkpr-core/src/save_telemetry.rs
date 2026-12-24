//! Opt-in metrics for attempts to durably save the session registry.

use crate::registry::SaveCause;
use crate::resource_telemetry::{self, Measurements};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};

const CAUSES: [&str; 6] = [
    "startup",
    "migration",
    "registry_mutation",
    "directory",
    "recovery_title",
    "directory_and_recovery_title",
];
pub(crate) struct Saves([SaveCounters; CAUSES.len()]);

impl Default for Saves {
    fn default() -> Self {
        Self([const { SaveCounters::new() }; CAUSES.len()])
    }
}

struct SaveCounters {
    attempts: AtomicU64,
    failures: AtomicU64,
    bytes: AtomicU64,
    elapsed_us: AtomicU64,
}

impl SaveCounters {
    const fn new() -> Self {
        Self {
            attempts: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
            elapsed_us: AtomicU64::new(0),
        }
    }

    fn record(&self, elapsed_us: u64, saved_bytes: Option<u64>) {
        self.elapsed_us.fetch_add(elapsed_us, Relaxed);
        match saved_bytes {
            Some(bytes) => {
                self.bytes.fetch_add(bytes, Relaxed);
            }
            None => {
                self.failures.fetch_add(1, Relaxed);
            }
        }
        self.attempts.fetch_add(1, Relaxed);
    }
}

/// Completed save attempts grouped by a bounded cause.
#[derive(Clone, Copy)]
pub struct SaveSnapshot {
    /// A fixed label for the origin of the save.
    pub cause: &'static str,
    /// Number of completed attempts, including failed saves.
    pub attempts: u64,
    /// Attempts that did not confirm durability.
    pub failures: u64,
    /// Total written registry size for confirmed durable saves, in bytes.
    pub bytes: u64,
    /// Wall time of all attempts, in microseconds.
    pub elapsed_us: u64,
}

impl Saves {
    pub(crate) fn snapshots(&self) -> impl Iterator<Item = SaveSnapshot> + '_ {
        CAUSES
            .iter()
            .zip(&self.0)
            .map(|(cause, counters)| SaveSnapshot {
                cause,
                attempts: counters.attempts.load(Relaxed),
                failures: counters.failures.load(Relaxed),
                bytes: counters.bytes.load(Relaxed),
                elapsed_us: counters.elapsed_us.load(Relaxed),
            })
    }
}

pub(crate) struct Save {
    started: Instant,
    measurements: Arc<Measurements>,
}

pub(crate) fn start() -> Option<Save> {
    Some(Save {
        measurements: resource_telemetry::active()?,
        started: Instant::now(),
    })
}

pub(crate) fn finish(save: Save, cause: SaveCause, saved_bytes: Option<u64>) {
    let elapsed = save
        .started
        .elapsed()
        .as_micros()
        .try_into()
        .unwrap_or(u64::MAX);
    save.measurements.saves.0[cause as usize].record(elapsed, saved_bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failed_commits_add_latency_and_attempts_but_no_durable_bytes() {
        let saves = SaveCounters::new();
        saves.record(13, Some(230));
        saves.record(23, None);
        saves.record(29, Some(340));
        assert_eq!(saves.attempts.load(Relaxed), 3);
        assert_eq!(saves.failures.load(Relaxed), 1);
        assert_eq!(saves.bytes.load(Relaxed), 570);
        assert_eq!(saves.elapsed_us.load(Relaxed), 65);
    }
}
