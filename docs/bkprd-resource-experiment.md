# Bkpr daemon resource experiment

The local experiment branch packages matching `bkpr` and `bkprd`. The branch's
Nix flake enables `bkpr-server/resource-telemetry` and stamps the Git revision.
Ordinary Cargo builds and standalone Nix packaging omit the exporter unless it
is selected explicitly.

Telemetry is off unless a regular file named `resource-telemetry-endpoint`
exists under the host daemon's state root. Write one HTTP base URL for a trusted
local collector, such as `http://127.0.0.1:14318`. The worker sends OTLP
protobuf to `/v1/metrics` and `/v1/traces`. Use a collector for authentication
and onward delivery. The host checks the file at startup. Removing it and
restarting disables export. Use a private sandbox for on/off comparisons.

The exporter uses the maintained OpenTelemetry Rust SDK with OTLP/HTTP. A
blocking HTTP client on exporter threads reuses one connection pool, has a
two-second request deadline, and ignores proxy settings and redirects. A
periodic metric reader aggregates data in memory and the trace batch queue
holds at most 32 spans. The branch does not add a retry queue or send data
through the local diagnostic log. The dependency ships only with the feature.

The resource identifies `bkprd` by `daemon_id`, `service.instance.id` and
`bkpr.build.revision`. Every five seconds the worker samples:

- `bkpr.daemon.cpu.time` and `bkpr.daemon.thread.cpu.time`, cumulative CPU
  seconds by user and system mode. The thread series accumulates intervals
  observed for the same thread birth. Short-lived threads and time between
  a thread's last observation and exit are captured by the process total only.
  `bkpr.daemon.thread.cpu.observed` counts the threads contributing to each role.
- `bkpr.daemon.memory.rss`, `bkpr.daemon.memory.swap` and `bkpr.daemon.threads`
  from Linux procfs. `bkpr.daemon.thread.stat_reads_complete` marks a successful
  thread enumeration and read pass. `bkpr.daemon.sample.interval` records the
  elapsed interval in seconds.
- `bkpr.process.scan.*` for ownership-scoped, ownership-fallback, lifecycle-full
  and discovery-scoped scans. Sum of scan wall time and attempts give mean scan
  cost over any chosen interval. The longest scan since start is exported as
  `wall_max`. The longest since the previous metric collection is
  `wall_interval_max`. `cpu` sums scanning-thread CPU seconds, and
  `cpu_samples` counts scans with a CPU measurement. The latest successful
  scan's result has its entry count and
  zombie stat reads. A repeated kernel stat read can count the same PID twice.
  Daemon-child zombie reads are grouped into git, bwrap and other.
- `bkpr.process.scan.daemon_child_zombies` counts unique direct zombie children
  in the latest successful ownership scan. `linked` means the PID and birth
  time were retained by a pane when the scan began. `unproven` means that
  retained identity was absent at scan start. A skipped or fallback scan has
  no new classified observation. `bkpr.process.adopted_reaps` counts successful
  waits by the pane child reaper.
- `bkpr.process.barrier.timeouts`, `bkpr.telemetry.collect.duration` and a
  `bkprd.resource.collect` span for the collection itself. Pair the telemetry
  thread role and collection wall time with whole-daemon CPU and memory in
  equivalent opt-in and opt-out runs.

Thread roles, scan paths and command classes are bounded labels. The feature
exports no raw command names, PIDs, pane identifiers, message or terminal data.
It measures the existing process scans and uses their existing scheduling and
reaping behavior. A scan that never runs leaves its result gauges absent.
