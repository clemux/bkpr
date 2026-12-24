//! Opt-in measurements of terminal output and pane thread ownership.

use std::sync::atomic::Ordering::Relaxed;

pub(crate) fn record_output_bytes(bytes: usize) {
    crate::resource_telemetry::record(|measurements| {
        measurements.output_bytes.fetch_add(bytes as u64, Relaxed);
    });
}

#[cfg(target_os = "linux")]
mod linux {
    use crate::diagnostics::OpaqueId;
    use std::{
        collections::HashMap,
        sync::{Arc, LazyLock, Mutex, PoisonError},
    };

    static THREADS: LazyLock<Mutex<HashMap<u32, Arc<PaneThread>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));

    /// One registration of a live thread to a pane. Arc identity distinguishes
    /// registrations even if the kernel reuses a thread ID for the same pane.
    pub struct PaneThread {
        pane_id: OpaqueId,
    }

    impl PaneThread {
        /// The opaque identifier of the pane owning this thread.
        pub fn pane_id(&self) -> &str {
            self.pane_id.as_str()
        }
    }

    /// Snapshot of currently registered threads keyed by Linux thread ID.
    pub fn threads() -> HashMap<u32, Arc<PaneThread>> {
        THREADS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Removes the registration when its worker returns.
    pub(crate) struct Registration(u32);

    impl Drop for Registration {
        fn drop(&mut self) {
            THREADS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&self.0);
        }
    }

    pub(crate) fn register_thread(pane_id: &str) -> Option<Registration> {
        let pane_id = OpaqueId::new(pane_id)?;
        // Linux gettid returns the caller's thread ID and cannot fail.
        let tid = unsafe { libc::gettid() } as u32;
        THREADS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(tid, Arc::new(PaneThread { pane_id }));
        Some(Registration(tid))
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn registration_publishes_only_valid_ids_for_the_workers_lifetime() {
            let tid = unsafe { libc::gettid() } as u32;
            assert!(register_thread("test-pane").is_none());
            assert!(!threads().contains_key(&tid));
            let pane_id = "00000000-0000-0000-0000-000000000001";
            let registration = register_thread(pane_id).unwrap();
            assert_eq!(threads()[&tid].pane_id(), pane_id);
            drop(registration);
            assert!(!threads().contains_key(&tid));
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) use linux::register_thread;
#[cfg(target_os = "linux")]
pub use linux::{PaneThread, threads};
