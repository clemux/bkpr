# Bkpr daemon resource experiment

The local experiment branch packages matching `bkpr` and `bkprd`. The branch's
Nix flake enables `bkpr-server/resource-telemetry` and stamps the Git revision.
Ordinary Cargo builds and standalone Nix packaging omit the exporter unless it
is selected explicitly.

Telemetry is off unless a regular file named `resource-telemetry-endpoint`
exists under the host daemon's state root. Write one HTTP base URL with a numeric
loopback address, such as `http://127.0.0.1:14318` or `http://[::1]:14318`. The
worker sends OTLP protobuf to `/v1/metrics` and `/v1/traces`. Use a collector for
authentication and onward delivery. The worker checks the file at startup and
every five seconds. Replace it atomically to change destinations. A missing or
invalid endpoint switches off metrics and traces. A valid endpoint enables
resource metrics and the existing `bkprd.resource.collect` spans. Channel
spans require a [separate opt-in](#daemon-only-channel-traces).
Use a private sandbox for on/off comparisons.
When exporter setup returns an error, the worker keeps retrying
and submits one notice to local diagnostics. Changing the endpoint or starting
the exporter resets that limit. Endpoint notices use the bounded diagnostics
queue so a blocked stderr pipe cannot hold up a switch. Nonempty ambient OTLP
headers or any OTLP compression setting prevent exporter startup. Diagnostics identify these
cases as `ambient_headers` and `unsupported_compression` without their values.

The exporter uses the maintained OpenTelemetry Rust SDK with OTLP/HTTP. A
blocking HTTP client on exporter threads reuses one connection pool, has a
two-second request deadline, rejects replies larger than 64 KiB, and ignores
proxy settings and redirects. A periodic metric reader aggregates data in
memory. Each active trace batch queue holds at most 64 spans. The daemon sets
cumulative temporality, batch size, sampling and span limits explicitly so
ambient SDK settings cannot discard events or links. The branch does not
add a retry queue or send data through the local diagnostic log.
Each destination has its own counters, providers and queues. Retiring a
destination closes its export gate before
provider shutdown. An admitted HTTP export can finish within its request
deadline. New destinations start with fresh counters. Failed batches are lost.
Shutdown signals the worker without waiting for a final export. Both shutdown
and destination changes can discard queued telemetry.

The feature adds `arc-swap` 1.9.3 (Apache-2.0 or MIT) to publish each active
counter set atomically. Its lock-free readers keep the timed request and PTY
paths independent of endpoint changes.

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
  `wall_interval_max`. A failed export can lose that interval's maximum.
  `cpu` sums scanning-thread CPU seconds, and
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

## Daemon-only channel traces

Channel tracing defaults to off, even with a working metrics endpoint. To
enable it for all sessions, atomically place a regular file named
`channel-tracing` containing `on` beside `resource-telemetry-endpoint`
under the daemon state root. Remove it or replace its contents with `off`
to disable it. The same worker reads both files at startup and every five
seconds. Neither switch needs a rebuild or restart.

The switch accepts lowercase `on` and `off` with surrounding whitespace.
Unreadable files, symlinks, non-regular files, files over 1024 bytes and
other values disable channel tracing. A continuous rejection produces one
`telemetry.channel_tracing` diagnostic with outcome `rejected` and no file
contents. A missing switch is normal. Resource sampling, counter totals and
the resource span queue continue across switch changes.

The `bkprd.channels` scope follows sampled authenticated posts from native
admission through dispatch, durable commit or receipt replay, and the reply
write. `native_authenticated` follows registered user or managed launch
admission, before channel validation and routing. Channel authorization and
commit keep their own checks. System events do not produce post spans.
A sampled wake claim is a child of the sampled commit of the post addressed to
the recipient, or else of the newest, and links to the other sampled commits that
supplied its exact messages and binding. The native wake notification carries the
claim's `traceparent`; the pointer given to the harness does not. Claim and outcome spans mark committed transitions.
An exact native settlement can produce a child of its sampled claim. Expiry
during reclamation, binding retirement, replacement and recovery count each
batch settled as unknown, without inferring a native reply or emitting a child.
Only claims with retained producer links and exact settlements with retained
claims become span candidates. Unlinked wake observations therefore do not
count as rate-limited spans.
The session store retains those relationships in memory for up to five minutes
and reclaims them on demand, with caps of 256 producer entries and 128 claims.
Enabling tracing or changing endpoints starts a new tracing generation.
Existing diagnostics can carry the trace ID of a sampled operation they describe.

The daemon selects up to 16 channel spans per five-second sampling interval.
Posts, claims and outcomes share this budget. Sampling a post does not
reserve capacity for any later wake.
Channel tracing uses a separate bounded SDK queue while enabled and shares
the HTTP connection pool with resource collection. Disabling closes the
channel export gate and discards queued spans. A request that passed the
last gate just before HTTP submission can still reach the collector within
its two-second deadline. Resource sampling continues without waiting for
that request. Re-enabling tracing starts with fresh post and wake links.
Use these counters to estimate volume and compare with the receiver.

- `bkpr.channel.trace.observations` counts natively authenticated post attempts and
  durable wake claims and settlements before sampling, including when
  channel tracing is off and metrics are on.
- `bkpr.channel.trace.spans` counts selected spans and candidates omitted
  by the interval budget.
- `bkpr.channel.trace.exports` counts channel spans in successful and
  failed SDK export calls. A successful call can include partial rejection
  by the collector. Check the receiver for acceptance. In-flight spans and
  SDK queue drops can both leave a gap between selected and exported counts.
