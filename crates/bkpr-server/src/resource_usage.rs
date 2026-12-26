//! Linux observations of this daemon and its threads.

use bkpr_core::pane_telemetry::{self, PaneThread};
use std::{cmp::Reverse, collections::HashMap, fs, sync::Arc, time::Instant};

const REPORTED_PANE_THREADS: usize = 16;

#[derive(Clone, Copy)]
struct Stat {
    user: u64,
    system: u64,
    birth: u64,
    threads: u64,
    resident_pages: u64,
}

fn stat(contents: &[u8]) -> Option<(&[u8], Stat)> {
    let open = contents.iter().position(|&byte| byte == b'(')?;
    let close = contents.iter().rposition(|&byte| byte == b')')?;
    let name = contents.get(open + 1..close)?;
    let tail = std::str::from_utf8(contents.get(close + 2..)?).ok()?;
    let mut fields = tail.split_ascii_whitespace();
    // Field 3 (state) starts the tail.
    let user = fields.nth(11)?.parse().ok()?;
    let system = fields.next()?.parse().ok()?;
    let threads = fields.nth(4)?.parse().ok()?;
    let birth = fields.nth(1)?.parse().ok()?;
    let resident_pages = fields.nth(1)?.parse().ok()?;
    Some((
        name,
        Stat {
            user,
            system,
            birth,
            threads,
            resident_pages,
        },
    ))
}

#[derive(Default)]
pub(super) struct ThreadCpu {
    pub(super) user_seconds: f64,
    pub(super) system_seconds: f64,
    pub(super) threads_observed: u64,
}

pub(super) struct PaneThreadCpu {
    pub(super) owner: Arc<PaneThread>,
    pub(super) role: &'static str,
    pub(super) seconds: f64,
}

pub(super) struct Usage {
    pub(super) user_seconds: f64,
    pub(super) system_seconds: f64,
    pub(super) resident_bytes: u64,
    pub(super) swap_bytes: Option<u64>,
    pub(super) thread_count: u64,
    pub(super) sample_interval_seconds: Option<f64>,
    pub(super) thread_cpu: HashMap<&'static str, ThreadCpu>,
    pub(super) thread_cpu_complete: bool,
    pub(super) busiest_pane_threads: Vec<PaneThreadCpu>,
    pub(super) omitted_pane_threads: usize,
}

pub(super) struct Sampler {
    ticks_per_second: f64,
    page_size: u64,
    previous: HashMap<u32, Stat>,
    previous_panes: HashMap<u32, Arc<PaneThread>>,
    previous_at: Option<Instant>,
}

impl Sampler {
    pub(super) fn new() -> Option<Self> {
        // Both constants are kernel-provided and stable for this daemon.
        let ticks = unsafe { libc::sysconf(libc::_SC_CLK_TCK) };
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        (ticks > 0 && page_size > 0).then(|| Self {
            ticks_per_second: ticks as f64,
            page_size: page_size as u64,
            previous: HashMap::new(),
            previous_panes: HashMap::new(),
            previous_at: None,
        })
    }

    pub(super) fn sample(&mut self) -> Option<Usage> {
        let now = Instant::now();
        let process_stat = fs::read("/proc/self/stat").ok()?;
        let (_, process) = stat(&process_stat)?;
        let swap_bytes = fs::read_to_string("/proc/self/status")
            .ok()
            .and_then(|status| {
                status.lines().find_map(|line| {
                    let mut value = line.strip_prefix("VmSwap:")?.split_ascii_whitespace();
                    let kib = value.next()?.parse::<u64>().ok()?;
                    (value.next()? == "kB").then(|| kib.saturating_mul(1024))
                })
            });
        let mut current = HashMap::new();
        let mut thread_cpu = HashMap::<_, ThreadCpu>::new();
        let mut thread_cpu_complete = false;
        let mut panes = pane_telemetry::threads();
        let mut active_panes = Vec::new();
        if let Ok(entries) = fs::read_dir("/proc/self/task") {
            thread_cpu_complete = true;
            for entry in entries.take(4097) {
                if current.len() == 4096 {
                    thread_cpu_complete = false;
                    break;
                }
                let Some((tid, name, observed)) = entry.ok().and_then(|entry| {
                    let tid = entry.file_name().to_str()?.parse::<u32>().ok()?;
                    let bytes = fs::read(entry.path().join("stat")).ok()?;
                    let (name, observed) = stat(&bytes)?;
                    Some((tid, thread_role(name), observed))
                }) else {
                    thread_cpu_complete = false;
                    continue;
                };
                current.insert(tid, observed);
                if let Some(previous) = self
                    .previous
                    .get(&tid)
                    .filter(|p| p.birth == observed.birth)
                {
                    let user = observed.user.saturating_sub(previous.user);
                    let system = observed.system.saturating_sub(previous.system);
                    let cpu = thread_cpu.entry(name).or_default();
                    cpu.user_seconds += user as f64 / self.ticks_per_second;
                    cpu.system_seconds += system as f64 / self.ticks_per_second;
                    cpu.threads_observed += 1;
                    let total = user.saturating_add(system);
                    if total > 0 && panes.contains_key(&tid) {
                        active_panes.push((tid, name, total));
                    }
                }
            }
        }
        let live_panes = pane_telemetry::threads();
        panes.retain(|tid, pane| {
            current.contains_key(tid)
                && live_panes
                    .get(tid)
                    .is_some_and(|live| Arc::ptr_eq(pane, live))
        });
        active_panes.retain(|(tid, _, _)| {
            panes.get(tid).is_some_and(|pane| {
                self.previous_panes
                    .get(tid)
                    .is_some_and(|previous| Arc::ptr_eq(pane, previous))
            })
        });
        active_panes.sort_unstable_by_key(|&(tid, _, ticks)| (Reverse(ticks), tid));
        let omitted_pane_threads = active_panes.len().saturating_sub(REPORTED_PANE_THREADS);
        let busiest_pane_threads = active_panes
            .into_iter()
            .take(REPORTED_PANE_THREADS)
            .map(|(tid, role, ticks)| PaneThreadCpu {
                owner: panes[&tid].clone(),
                role,
                seconds: ticks as f64 / self.ticks_per_second,
            })
            .collect();
        self.previous = current;
        self.previous_panes = panes;
        let interval = self
            .previous_at
            .replace(now)
            .map(|p| (now - p).as_secs_f64());
        Some(Usage {
            user_seconds: process.user as f64 / self.ticks_per_second,
            system_seconds: process.system as f64 / self.ticks_per_second,
            resident_bytes: process.resident_pages.saturating_mul(self.page_size),
            swap_bytes,
            thread_count: process.threads,
            sample_interval_seconds: interval,
            thread_cpu,
            thread_cpu_complete,
            busiest_pane_threads,
            omitted_pane_threads,
        })
    }
}

fn thread_role(name: &[u8]) -> &'static str {
    // Linux comm is limited to 15 bytes. Do not export arbitrary comm values.
    match name {
        b"bkprd" | b".bkprd-wrapped" => "main",
        b"bkpr-process-ta" => "ownership_sampler",
        b"bkpr-processes" => "harness_discovery",
        b"bkpr-pane" => "pane",
        b"bkpr-pty-reader" => "pty_reader",
        b"bkpr-pty-writer" => "pty_writer",
        b"bkpr-projects" => "project",
        b"bkpr-ci" => "ci",
        b"bkpr-control" => "control",
        b"bkpr-session" => "session",
        b"bkpr-diagnostic" => "diagnostics",
        b"bkpr-notificati" => "notifications",
        b"bkpr-telemetry" | b"OpenTelemetry.M" | b"OpenTelemetry.T" | b"reqwest-interna" => {
            "telemetry"
        }
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stat_accepts_parentheses_and_non_utf8_in_command() {
        let (name, stat) =
            stat(b"3 (a) b\xff) S 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24")
                .unwrap();
        assert_eq!(name, b"a) b\xff");
        assert_eq!(
            (
                stat.user,
                stat.system,
                stat.threads,
                stat.birth,
                stat.resident_pages
            ),
            (14, 15, 20, 22, 24)
        );
    }
}
