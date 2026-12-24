//! Observations of CI discovery passes and the metadata epochs they consume.

/// The owner-side event that advanced a CI metadata epoch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Cause {
    #[default]
    Unattributed,
    WatchedMetadata,
    RepositoryRebind,
    WatcherResync,
    ForegroundCwd,
}

#[cfg(feature = "resource-telemetry")]
mod counters {
    use super::Cause;
    use crate::resource_telemetry::{self, Measurements};
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    };

    const CAUSES: [&str; 5] = [
        "unattributed",
        "watched_metadata",
        "repository_rebind",
        "watcher_resync",
        "foreground_cwd",
    ];

    #[derive(Default)]
    pub(crate) struct DiscoveryCounters {
        passes: [AtomicU64; CAUSES.len()],
        equivalent: [AtomicU64; CAUSES.len()],
    }

    pub(crate) struct Discovery {
        measurements: Arc<Measurements>,
        cause: Cause,
        equivalent: bool,
    }

    impl Discovery {
        pub(crate) fn equivalent(&mut self) {
            self.equivalent = true;
        }
    }

    impl Drop for Discovery {
        fn drop(&mut self) {
            let category = self.cause as usize;
            if self.equivalent {
                self.measurements.ci.equivalent[category].fetch_add(1, Relaxed);
            }
            self.measurements.ci.passes[category].fetch_add(1, Relaxed);
        }
    }

    pub(crate) fn observe(cause: Cause) -> Option<Discovery> {
        Some(Discovery {
            measurements: resource_telemetry::active()?,
            cause,
            equivalent: false,
        })
    }

    /// CI discovery pass totals and the subset that returned the exact previous source.
    pub struct DiscoverySnapshot {
        /// Cause of the observed metadata epoch change, if any.
        pub cause: &'static str,
        /// Completed attempts to discover a CI source.
        pub passes: u64,
        /// Attempts whose discovered source matched the previous source.
        pub equivalent: u64,
    }

    impl DiscoveryCounters {
        pub(crate) fn snapshots(&self) -> impl Iterator<Item = DiscoverySnapshot> + '_ {
            CAUSES
                .into_iter()
                .enumerate()
                .map(move |(i, cause)| {
                    let passes = self.passes[i].load(Relaxed);
                    DiscoverySnapshot {
                        cause,
                        passes,
                        equivalent: self.equivalent[i].load(Relaxed).min(passes),
                    }
                })
                .filter(|sample| sample.passes > 0)
        }
    }
}

#[cfg(feature = "resource-telemetry")]
pub use counters::DiscoverySnapshot;
#[cfg(feature = "resource-telemetry")]
pub(crate) use counters::{DiscoveryCounters, observe};
