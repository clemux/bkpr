# Bkpr daemon resource experiment

The local experiment branch packages matching `bkpr` and `bkprd`. The branch's
Nix flake enables `bkpr-server/resource-telemetry` and stamps the Git revision.
Ordinary Cargo builds and standalone Nix packaging omit the exporter unless it
is selected explicitly.

Telemetry is off unless a regular file named `resource-telemetry-endpoint`
exists under the host daemon's state root. Write one HTTP base URL for a trusted
local collector, such as `http://127.0.0.1:14318`. The worker sends OTLP
protobuf to `/v1/metrics` and `/v1/traces`. Use a collector for authentication
and onward delivery. The worker watches the state directory and rereads the
file when it changes. Replace it atomically to change destinations. A missing
or invalid file switches off metrics and traces. Use a private sandbox for
on/off comparisons.

The exporter uses the maintained OpenTelemetry Rust SDK with OTLP/HTTP. A
blocking HTTP client on exporter threads reuses one connection pool, has a
two-second request deadline, and ignores proxy settings and redirects. A
periodic metric reader aggregates data in memory and the trace batch queue
holds at most 32 spans. The branch does not add a retry queue or send data
through the local diagnostic log. Each destination has its own counters,
providers and queues. Retiring a destination closes its export gate before
provider shutdown. An admitted HTTP export can finish within its request
deadline. New destinations start with fresh counters.

The feature adds `arc-swap` 1.9.3 (Apache-2.0 or MIT) to publish each active
counter set atomically. Its lock-free readers keep the timed request and PTY
paths independent of endpoint changes. Existing `notify` 8.2 watches the
directory and coalesces changes before the worker rereads the file.

The resource identifies `bkprd` by `daemon_id`, `service.instance.id` and
`bkpr.build.revision`. Daemons started by `just sandbox` or with an explicit
daemon `--home` report service name `bkprd-fixture` and environment `fixture`.
The usual service reports environment `host`. Local diagnostics record endpoint
state changes without the URL. Every five seconds the worker samples:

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
- `bkpr.pane.pty.output` counts bytes read from PTYs before forwarding. The
  collection span also includes the byte count since the previous sample and
  up to 16 of the busiest pane, PTY reader and PTY writer threads on Linux.
  Attributions require a matching thread birth and a continuous registration
  across both samples. Each event includes a pane UUID, thread role and CPU
  seconds. The span includes the count of eligible threads over the cap.
- `bkpr.request.attempts` and `bkpr.request.wall` measure decoded native
  requests through handler return, including errors and deliberate waits.
  The operation label comes from the decoded type. Frame reads, decoding
  and response delivery have separate boundaries.
- `bkpr.wait.attempts` and `bkpr.wait.wall` measure decode and response
  permits, channel admission and store checkout. The two mutex labels measure
  time up through lock acquisition. The permit and checkout labels include
  their own condition waits and may overlap with the mutex timings.
- `bkpr.registry.save.attempts`, `failures`, `bytes` and `wall` count completed
  registry save attempts, unsuccessful attempts, bytes in confirmed durable
  saves and elapsed seconds through directory sync. The cause label
  distinguishes startup, migration, other registry mutations, directory
  observation, recovery title observation, and a batch that changed both.
  `bkpr.registry.save.cpu` measures thread CPU during the durable write
  and `bkpr.registry.save.cpu_samples` counts valid clock readings.
  The `thread.role` label separates the `bkpr-processes` observer
  (`harness_discovery`) from other callers. Compare its save CPU with
  the CPU for that thread role over the same measurement window.
- `bkpr.program.spawn.attempts`, `failures` and `wall` measure the call to
  start a project, CI or pane process. The owner, command and trigger labels
  distinguish Git metadata work, CI source discovery (`git rev-parse`,
  `git config`, `git remote` or another Git operation), CI provider batches
  (`gh graphql`) and PTY launches. The metric contains no arguments or user
  command names. Successful starts equal attempts minus failures. Wall time
  ends when the start call returns. On Linux the no-input Git count follows
  the launch of the helper process that execs Git. A helper launch failure and
  its direct Git fallback are separate attempts. The `metadata_with_stdin`
  trigger isolates project Git calls that read request data.
- `bkpr.ci.discovery.attempts` counts actual CI source discovery calls, and
  `equivalent` counts those returning the same source as before. Each group
  records the last known cause of the metadata generation change, when there
  was one: watched metadata, repository rebinding, watcher resynchronization
  or foreground CWD change. Failures and sources that disappear remain part
  of the attempted count.

Thread roles, scan paths and command classes are bounded metric labels. Pane
UUIDs appear only on the capped collection span events. Exports contain byte
counts and CPU times. Raw command names, PIDs, message payloads and terminal
contents stay local. A scan that never runs leaves its result gauges absent.
