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
    use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

    const CAUSES: [&str; 5] = [
        "unattributed",
        "watched_metadata",
        "repository_rebind",
        "watcher_resync",
        "foreground_cwd",
    ];

    static PASSES: [AtomicU64; CAUSES.len()] = [const { AtomicU64::new(0) }; CAUSES.len()];
    static EQUIVALENT: [AtomicU64; CAUSES.len()] = [const { AtomicU64::new(0) }; CAUSES.len()];

    pub(crate) struct Discovery {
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
                EQUIVALENT[category].fetch_add(1, Relaxed);
            }
            PASSES[category].fetch_add(1, Relaxed);
        }
    }

    pub(crate) fn observe(cause: Cause) -> Option<Discovery> {
        crate::resource_telemetry::enabled().then_some(Discovery {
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

    /// Current observations grouped by the last metadata epoch change.
    pub fn snapshots() -> impl Iterator<Item = DiscoverySnapshot> {
        CAUSES
            .into_iter()
            .enumerate()
            .map(|(i, cause)| {
                let passes = PASSES[i].load(Relaxed);
                DiscoverySnapshot {
                    cause,
                    passes,
                    equivalent: EQUIVALENT[i].load(Relaxed).min(passes),
                }
            })
            .filter(|sample| sample.passes > 0)
    }
}

#[cfg(feature = "resource-telemetry")]
pub(crate) use counters::observe;
#[cfg(feature = "resource-telemetry")]
pub use counters::{DiscoverySnapshot, snapshots};
