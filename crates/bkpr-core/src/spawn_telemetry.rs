//! Spawn timing at the project, CI and terminal process owners.

/// The daemon subsystem and workload that start a program.
#[derive(Clone, Copy)]
pub(crate) enum Source {
    ProjectGit,
    ProjectGitInput,
    CiRevParse,
    CiConfig,
    CiRemote,
    CiOtherGit,
    CiGraphql,
    PaneProgram,
}

impl Source {
    pub(crate) fn ci_git(subcommand: &str) -> Self {
        match subcommand {
            "rev-parse" => Self::CiRevParse,
            "config" => Self::CiConfig,
            "remote" => Self::CiRemote,
            _ => Self::CiOtherGit,
        }
    }
}

pub(crate) fn measure<T, E>(source: Source, spawn: impl FnOnce() -> Result<T, E>) -> Result<T, E> {
    #[cfg(feature = "resource-telemetry")]
    if let Some(measurements) = crate::resource_telemetry::active() {
        return measurements.spawns.measure(source, spawn);
    }
    let _ = source;
    spawn()
}

#[cfg(feature = "resource-telemetry")]
mod counters {
    use super::Source;
    use std::{
        sync::atomic::{AtomicU64, Ordering::Relaxed},
        time::Instant,
    };

    const SOURCES: [(&str, &str, &str); 8] = [
        ("project", "git", "metadata"),
        ("project", "git.check-attr", "metadata_with_stdin"),
        ("ci", "git.rev-parse", "source_discovery"),
        ("ci", "git.config", "source_discovery"),
        ("ci", "git.remote", "source_discovery"),
        ("ci", "git.other", "source_discovery"),
        ("ci", "gh.graphql", "provider_batch"),
        ("pane", "pty_program", "pane_launch"),
    ];
    pub(crate) struct Spawns([Counters; SOURCES.len()]);

    impl Default for Spawns {
        fn default() -> Self {
            Self([const { Counters::new() }; SOURCES.len()])
        }
    }

    struct Counters {
        attempts: AtomicU64,
        failures: AtomicU64,
        elapsed_us: AtomicU64,
    }

    impl Counters {
        const fn new() -> Self {
            Self {
                attempts: AtomicU64::new(0),
                failures: AtomicU64::new(0),
                elapsed_us: AtomicU64::new(0),
            }
        }
    }

    impl Spawns {
        pub(crate) fn measure<T, E>(
            &self,
            source: Source,
            spawn: impl FnOnce() -> Result<T, E>,
        ) -> Result<T, E> {
            let start = Instant::now();
            let result = spawn();
            let elapsed_us = start.elapsed().as_micros().try_into().unwrap_or(u64::MAX);
            let counters = &self.0[source as usize];
            counters.elapsed_us.fetch_add(elapsed_us, Relaxed);
            if result.is_err() {
                counters.failures.fetch_add(1, Relaxed);
            }
            counters.attempts.fetch_add(1, Relaxed);
            result
        }
    }

    /// Completed program spawn attempts grouped by a fixed source.
    pub struct SpawnSnapshot {
        /// Backend subsystem that made the start call.
        pub owner: &'static str,
        /// Allowlisted program or subcommand class.
        pub command: &'static str,
        /// Backend work that needed this program.
        pub trigger: &'static str,
        /// Number of completed start calls, including errors.
        pub attempts: u64,
        /// Calls that returned an error.
        pub failures: u64,
        /// Wall time of all start calls, in microseconds.
        pub elapsed_us: u64,
    }

    impl Spawns {
        pub(crate) fn snapshots(&self) -> impl Iterator<Item = SpawnSnapshot> + '_ {
            SOURCES
                .into_iter()
                .zip(&self.0)
                .map(|((owner, command, trigger), counters)| SpawnSnapshot {
                    owner,
                    command,
                    trigger,
                    attempts: counters.attempts.load(Relaxed),
                    failures: counters.failures.load(Relaxed),
                    elapsed_us: counters.elapsed_us.load(Relaxed),
                })
                .filter(|sample| sample.attempts > 0)
        }
    }
}

#[cfg(feature = "resource-telemetry")]
pub use counters::SpawnSnapshot;
#[cfg(feature = "resource-telemetry")]
pub(crate) use counters::Spawns;
