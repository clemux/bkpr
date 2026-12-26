//! Optional OTLP export for the local daemon resource experiment.

mod config;
mod exporter;

use anyhow::Result;
use bkpr_core::{
    ci_telemetry::DiscoverySnapshot,
    diagnostics,
    request_telemetry::TimingSnapshot,
    resource_telemetry::{self, Measurements, ScanSnapshot},
    save_telemetry::{SaveCpuSnapshot, SaveSnapshot},
    spawn_telemetry::SpawnSnapshot,
};
use opentelemetry::{
    KeyValue,
    global::BoxedTracer,
    metrics::{Counter, Gauge, Meter, MeterProvider, ObservableCounter, ObservableGauge},
    trace::{Span, Tracer, TracerProvider},
};
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::{
    Resource,
    metrics::{PeriodicReader, SdkMeterProvider, Temporality},
    trace::{BatchConfigBuilder, BatchSpanProcessor, Sampler, SdkTracerProvider, SpanLimits},
};
use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, RecvTimeoutError, SyncSender},
    },
    thread,
    time::{Duration, Instant},
};
use url::Url;

const INTERVAL: Duration = Duration::from_secs(5);
const TIMEOUT: Duration = Duration::from_secs(2);
const CHANNEL_TRACE_SCOPE: &str = "bkprd.channels";
const SPAN_QUEUE_SIZE: usize = 64;

/// Stops the endpoint poller and exporter independently of host shutdown.
pub(super) struct Worker {
    signals: Arc<Signals>,
    wake: SyncSender<()>,
}

#[derive(Default)]
struct Signals {
    stopping: AtomicBool,
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.signals.stopping.store(true, Ordering::Release);
        let _ = self.wake.try_send(());
    }
}

pub(super) fn start(root: &Path, instance: &str, fixture: bool) -> Option<Worker> {
    let (wake, events) = mpsc::sync_channel(1);
    let worker = Worker {
        signals: Arc::new(Signals::default()),
        wake: wake.clone(),
    };
    let root = root.to_path_buf();
    let instance = instance.to_owned();
    let signals = worker.signals.clone();
    if thread::Builder::new()
        .name("bkpr-telemetry".into())
        .spawn(move || supervise(&root, &instance, fixture, signals, events))
        .is_err()
    {
        diagnostics::record("telemetry.endpoint", None, "worker_unavailable");
        return None;
    }
    Some(worker)
}

fn supervise(
    root: &Path,
    instance: &str,
    fixture: bool,
    signals: Arc<Signals>,
    events: Receiver<()>,
) {
    let fixture = fixture || config::is_sandbox(root);
    let mut next_config_poll = Instant::now();
    let mut next_sample = Instant::now();
    let mut active: Option<(Url, Telemetry)> = None;
    let mut reported_config_error = false;
    let mut reported_export_error = None;
    let mut channel_state = "disabled";
    while !signals.stopping.load(Ordering::Acquire) {
        if Instant::now() >= next_config_poll {
            next_config_poll = Instant::now() + INTERVAL;
            let endpoint = match config::read_endpoint(root) {
                Ok(endpoint) => {
                    reported_config_error = false;
                    endpoint
                }
                Err(_) => {
                    if !reported_config_error {
                        diagnostics::record("telemetry.endpoint", None, "rejected");
                        reported_config_error = true;
                    }
                    None
                }
            };
            if reported_export_error.as_ref() != endpoint.as_ref() {
                reported_export_error = None;
            }
            if endpoint.as_ref() != active.as_ref().map(|(endpoint, _)| endpoint) {
                active = None;
                if let Some(endpoint) = endpoint {
                    match Telemetry::new(&endpoint, instance, fixture) {
                        Ok(mut telemetry) => {
                            telemetry.sample();
                            resource_telemetry::set_active(Some(telemetry.measurements.clone()));
                            active = Some((endpoint, telemetry));
                            next_sample = Instant::now() + INTERVAL;
                            reported_export_error = None;
                            diagnostics::record("telemetry.endpoint", None, "enabled");
                        }
                        Err(reason) if reported_export_error.is_none() => {
                            reported_export_error = Some(endpoint);
                            diagnostics::record("telemetry.endpoint", None, reason);
                        }
                        Err(_) => {}
                    }
                }
            }
            let switch = config::read_channel_tracing(root);
            let state = match active.as_mut() {
                Some((_, telemetry)) => telemetry.configure_channels(switch),
                None if switch.is_err() => "rejected",
                None => "disabled",
            };
            if state != channel_state {
                diagnostics::record("telemetry.channel_tracing", None, state);
                channel_state = state;
            }
        }
        if let Some((_, telemetry)) = &mut active
            && Instant::now() >= next_sample
        {
            telemetry.sample();
            next_sample = Instant::now() + INTERVAL;
        }
        let deadline = if active.is_some() {
            Some(next_sample.min(next_config_poll))
        } else {
            Some(next_config_poll)
        };
        let wake_result = if let Some(deadline) = deadline {
            events.recv_timeout(deadline.saturating_duration_since(Instant::now()))
        } else {
            events.recv().map_err(|_| RecvTimeoutError::Disconnected)
        };
        match wake_result {
            Ok(()) => {}
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
}

struct Telemetry {
    // Keep the providers alive with the worker. Their bounded shutdown stays
    // off the host shutdown path.
    metrics: SdkMeterProvider,
    traces: SdkTracerProvider,
    trace_sink: TraceSink,
    channels: Option<(Arc<AtomicBool>, SdkTracerProvider)>,
    exporting: Arc<AtomicBool>,
    measurements: Arc<Measurements>,
    scans: ScanMetrics,
    _save_metrics: SaveMetrics,
    _request_metrics: TimingMetrics,
    _wait_metrics: TimingMetrics,
    _spawn_metrics: SpawnMetrics,
    _ci_passes: ObservableCounter<u64>,
    _ci_equivalent: ObservableCounter<u64>,
    _channel_span_budget: ObservableCounter<u64>,
    _channel_observations: ObservableCounter<u64>,
    _channel_exports: ObservableCounter<u64>,
    collection_wall: Gauge<f64>,
    output_bytes: Counter<u64>,
    previous_output_bytes: u64,
    previous_scans: [Option<ScanSnapshot>; 4],
    previous_timeouts: u64,
    #[cfg(target_os = "linux")]
    previous_adopted_reaps: u64,
    #[cfg(target_os = "linux")]
    usage: Option<UsageMetrics>,
}

impl Telemetry {
    fn new(base: &Url, instance: &str, fixture: bool) -> Result<Self, &'static str> {
        // The SDK merges ambient headers even with an explicit destination.
        // Refuse to forward headers that may be intended for another service.
        if [
            "OTEL_EXPORTER_OTLP_HEADERS",
            "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some_and(|value| !value.is_empty()))
        {
            return Err("ambient_headers");
        }
        if [
            "OTEL_EXPORTER_OTLP_COMPRESSION",
            "OTEL_EXPORTER_OTLP_METRICS_COMPRESSION",
            "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION",
        ]
        .iter()
        .any(|name| std::env::var_os(name).is_some())
        {
            return Err("unsupported_compression");
        }
        Self::build(base, instance, fixture).map_err(|_| "export_unavailable")
    }

    fn build(base: &Url, instance: &str, fixture: bool) -> Result<Self> {
        let endpoint = |signal| format!("{}/v1/{signal}", base.as_str().trim_end_matches('/'));
        let exporting = Arc::new(AtomicBool::new(true));
        let client = exporter::Http::new(TIMEOUT, exporting.clone())?;
        let metric_exporter = opentelemetry_otlp::MetricExporter::builder()
            .with_http()
            .with_temporality(Temporality::Cumulative)
            .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
            .with_endpoint(endpoint("metrics"))
            .with_http_client(client.clone())
            .with_timeout(TIMEOUT)
            .build()?;
        let revision = option_env!("BKPR_RESOURCE_BUILD_REVISION").unwrap_or("local");
        let instance = instance.to_owned();
        let resource = Resource::builder_empty()
            .with_service_name(if fixture { "bkprd-fixture" } else { "bkprd" })
            .with_attributes([
                KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
                KeyValue::new("service.instance.id", instance.clone()),
                KeyValue::new("daemon_id", instance),
                KeyValue::new("bkpr.build.revision", revision),
                KeyValue::new("bkpr.resource.telemetry.enabled", true),
                KeyValue::new(
                    "deployment.environment.name",
                    if fixture { "fixture" } else { "host" },
                ),
            ])
            .build();
        let metrics = SdkMeterProvider::builder()
            .with_resource(resource.clone())
            .with_reader(
                PeriodicReader::builder(exporter::Exporter::new(
                    metric_exporter,
                    exporting.clone(),
                ))
                .with_interval(INTERVAL)
                .build(),
            )
            .build();
        let channel_exports = Arc::new(exporter::ChannelExports::default());
        let trace_sink = TraceSink {
            endpoint: endpoint("traces"),
            resource,
            client,
            channel_exports: channel_exports.clone(),
        };
        let traces = trace_sink.provider(exporting.clone(), false)?;
        let measurements = Arc::new(Measurements::default());
        let meter = metrics.meter("bkprd.resource");
        let channel_span_budget = meter
            .u64_observable_counter("bkpr.channel.trace.spans")
            .with_callback({
                let measurements = measurements.clone();
                move |observer| {
                    for (result, count) in measurements.channel_span_counts() {
                        observer.observe(count, &[KeyValue::new("trace.selection", result)]);
                    }
                }
            })
            .build();
        Ok(Self {
            metrics,
            traces,
            trace_sink,
            channels: None,
            exporting,
            measurements: measurements.clone(),
            scans: ScanMetrics::new(&meter, measurements.clone()),
            _save_metrics: SaveMetrics::new(&meter, measurements.clone()),
            _request_metrics: TimingMetrics::new(
                &meter,
                "bkpr.request.attempts",
                "bkpr.request.wall",
                "request.operation",
                measurements.clone(),
                TimingSource::Request,
            ),
            _wait_metrics: TimingMetrics::new(
                &meter,
                "bkpr.wait.attempts",
                "bkpr.wait.wall",
                "wait.site",
                measurements.clone(),
                TimingSource::Wait,
            ),
            _spawn_metrics: SpawnMetrics::new(&meter, measurements.clone()),
            _ci_passes: ci_counter(
                &meter,
                "bkpr.ci.discovery.attempts",
                measurements.clone(),
                |sample| sample.passes,
            ),
            _ci_equivalent: ci_counter(
                &meter,
                "bkpr.ci.discovery.equivalent",
                measurements.clone(),
                |sample| sample.equivalent,
            ),
            _channel_span_budget: channel_span_budget,
            _channel_observations: meter
                .u64_observable_counter("bkpr.channel.trace.observations")
                .with_callback(move |observer| {
                    for (event, count) in measurements.channel_trace_observations() {
                        observer.observe(count, &[KeyValue::new("channel.observation", event)]);
                    }
                })
                .build(),
            _channel_exports: meter
                .u64_observable_counter("bkpr.channel.trace.exports")
                .with_callback(move |observer| {
                    for (result, count) in channel_exports.counts() {
                        observer.observe(count, &[KeyValue::new("trace.export", result)]);
                    }
                })
                .build(),
            collection_wall: meter
                .f64_gauge("bkpr.telemetry.collect.duration")
                .with_unit("s")
                .build(),
            output_bytes: meter
                .u64_counter("bkpr.pane.pty.output")
                .with_unit("By")
                .build(),
            previous_output_bytes: 0,
            previous_scans: [None; 4],
            previous_timeouts: 0,
            #[cfg(target_os = "linux")]
            previous_adopted_reaps: 0,
            #[cfg(target_os = "linux")]
            usage: UsageMetrics::new(&meter),
        })
    }

    fn configure_channels(&mut self, switch: Result<bool>) -> &'static str {
        if !matches!(switch, Ok(true)) {
            self.stop_channels();
            return if switch.is_err() {
                "rejected"
            } else {
                "disabled"
            };
        }
        if self.channels.is_some() {
            self.measurements.renew_channel_span_budget();
        } else {
            let gate = Arc::new(AtomicBool::new(true));
            let Ok(provider) = self.trace_sink.provider(gate.clone(), true) else {
                return "export_unavailable";
            };
            let tracer = BoxedTracer::new(Box::new(provider.tracer(CHANNEL_TRACE_SCOPE)));
            self.measurements.set_channel_tracer(Some(tracer));
            self.channels = Some((gate, provider));
        }
        "enabled"
    }

    fn stop_channels(&mut self) {
        if let Some((gate, provider)) = self.channels.take() {
            gate.store(false, Ordering::Release);
            self.measurements.set_channel_tracer(None);
            // The batch worker can finish an admitted HTTP request without delaying resource sampling.
            let _ = provider.shutdown_with_timeout(Duration::ZERO);
        }
    }

    fn sample(&mut self) {
        let start = Instant::now();
        let mut span = self
            .traces
            .tracer("bkprd.resource")
            .start("bkprd.resource.collect");
        let mut attempts = 0;
        let mut failures = 0;
        for (now, before) in self
            .measurements
            .scans()
            .into_iter()
            .zip(&mut self.previous_scans)
        {
            let count = self.scans.observe(now, *before);
            attempts += count;
            failures += now.errors.saturating_sub(before.map_or(0, |v| v.errors));
            *before = Some(now);
        }
        let timeouts = self.measurements.barrier_timeouts();
        self.scans
            .barrier_timeouts
            .add(timeouts.saturating_sub(self.previous_timeouts), &[]);
        self.previous_timeouts = timeouts;
        let output = self.measurements.output_bytes();
        let bytes = output.saturating_sub(self.previous_output_bytes);
        self.output_bytes.add(bytes, &[]);
        self.previous_output_bytes = output;
        span.set_attribute(KeyValue::new("bkpr.pane.pty.output_bytes", bytes as i64));
        #[cfg(target_os = "linux")]
        {
            let reaped = self.measurements.successful_adoptee_reaps();
            self.scans
                .adopted_reaps
                .add(reaped.saturating_sub(self.previous_adopted_reaps), &[]);
            self.previous_adopted_reaps = reaped;
        }
        span.set_attribute(KeyValue::new("bkpr.scans.attempts", attempts as i64));
        span.set_attribute(KeyValue::new("bkpr.scans.failures", failures as i64));
        #[cfg(target_os = "linux")]
        if let Some(usage) = &mut self.usage {
            usage.sample(&mut span);
        }
        self.collection_wall
            .record(start.elapsed().as_secs_f64(), &[]);
        span.end();
    }
}

fn ci_counter(
    meter: &Meter,
    name: &'static str,
    measurements: Arc<Measurements>,
    value: fn(&DiscoverySnapshot) -> u64,
) -> ObservableCounter<u64> {
    meter
        .u64_observable_counter(name)
        .with_callback(move |observer| {
            for sample in measurements.ci_discoveries() {
                observer.observe(
                    value(&sample),
                    &[KeyValue::new("ci.metadata.cause", sample.cause)],
                );
            }
        })
        .build()
}

struct SaveMetrics {
    _attempts: ObservableCounter<u64>,
    _failures: ObservableCounter<u64>,
    _bytes: ObservableCounter<u64>,
    _wall: ObservableCounter<f64>,
    _cpu: ObservableCounter<f64>,
    _cpu_samples: ObservableCounter<u64>,
}

impl SaveMetrics {
    fn new(meter: &Meter, measurements: Arc<Measurements>) -> Self {
        Self {
            _attempts: Self::counter(
                meter,
                "bkpr.registry.save.attempts",
                "{save}",
                measurements.clone(),
                |s| s.attempts,
            ),
            _failures: Self::counter(
                meter,
                "bkpr.registry.save.failures",
                "{save}",
                measurements.clone(),
                |s| s.failures,
            ),
            _bytes: Self::counter(
                meter,
                "bkpr.registry.save.bytes",
                "By",
                measurements.clone(),
                |s| s.bytes,
            ),
            _wall: meter
                .f64_observable_counter("bkpr.registry.save.wall")
                .with_unit("s")
                .with_callback({
                    let measurements = measurements.clone();
                    move |observer| {
                        for save in measurements
                            .registry_saves()
                            .filter(|save| save.attempts > 0)
                        {
                            observer.observe(
                                save.elapsed_us as f64 / 1e6,
                                &[KeyValue::new("registry.save.cause", save.cause)],
                            );
                        }
                    }
                })
                .build(),
            _cpu: meter
                .f64_observable_counter("bkpr.registry.save.cpu")
                .with_unit("s")
                .with_callback({
                    let measurements = measurements.clone();
                    move |observer| {
                        for (cpu, attributes) in Self::cpu_saves(&measurements) {
                            observer.observe(cpu.elapsed_us as f64 / 1e6, &attributes);
                        }
                    }
                })
                .build(),
            _cpu_samples: meter
                .u64_observable_counter("bkpr.registry.save.cpu_samples")
                .with_unit("{save}")
                .with_callback(move |observer| {
                    for (cpu, attributes) in Self::cpu_saves(&measurements) {
                        observer.observe(cpu.samples, &attributes);
                    }
                })
                .build(),
        }
    }

    fn cpu_saves(
        measurements: &Measurements,
    ) -> impl Iterator<Item = (SaveCpuSnapshot, [KeyValue; 2])> + '_ {
        measurements.registry_saves().flat_map(|save| {
            save.cpu
                .into_iter()
                .filter(|cpu| cpu.samples > 0)
                .map(move |cpu| {
                    (
                        cpu,
                        [
                            KeyValue::new("registry.save.cause", save.cause),
                            KeyValue::new("thread.role", cpu.thread_role),
                        ],
                    )
                })
        })
    }

    fn counter(
        meter: &Meter,
        name: &'static str,
        unit: &'static str,
        measurements: Arc<Measurements>,
        value: fn(SaveSnapshot) -> u64,
    ) -> ObservableCounter<u64> {
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_callback(move |observer| {
                for save in measurements
                    .registry_saves()
                    .filter(|save| save.attempts > 0)
                {
                    observer.observe(
                        value(save),
                        &[KeyValue::new("registry.save.cause", save.cause)],
                    );
                }
            })
            .build()
    }
}

struct SpawnMetrics {
    _attempts: ObservableCounter<u64>,
    _failures: ObservableCounter<u64>,
    _wall: ObservableCounter<f64>,
}

impl SpawnMetrics {
    fn new(meter: &Meter, measurements: Arc<Measurements>) -> Self {
        Self {
            _attempts: Self::counter(
                meter,
                "bkpr.program.spawn.attempts",
                measurements.clone(),
                |s| s.attempts,
            ),
            _failures: Self::counter(
                meter,
                "bkpr.program.spawn.failures",
                measurements.clone(),
                |s| s.failures,
            ),
            _wall: meter
                .f64_observable_counter("bkpr.program.spawn.wall")
                .with_unit("s")
                .with_callback(move |observer| {
                    for sample in measurements.program_spawns() {
                        observer.observe(sample.elapsed_us as f64 / 1e6, &Self::labels(&sample));
                    }
                })
                .build(),
        }
    }

    fn labels(sample: &SpawnSnapshot) -> [KeyValue; 3] {
        [
            KeyValue::new("program.owner", sample.owner),
            KeyValue::new("program.command", sample.command),
            KeyValue::new("program.trigger", sample.trigger),
        ]
    }

    fn counter(
        meter: &Meter,
        name: &'static str,
        measurements: Arc<Measurements>,
        value: fn(&SpawnSnapshot) -> u64,
    ) -> ObservableCounter<u64> {
        meter
            .u64_observable_counter(name)
            .with_callback(move |observer| {
                for sample in measurements.program_spawns() {
                    observer.observe(value(&sample), &Self::labels(&sample));
                }
            })
            .build()
    }
}

struct TraceSink {
    endpoint: String,
    resource: Resource,
    client: exporter::Http,
    channel_exports: Arc<exporter::ChannelExports>,
}

impl TraceSink {
    fn provider(&self, gate: Arc<AtomicBool>, channels: bool) -> Result<SdkTracerProvider> {
        let span_exporter = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_protocol(opentelemetry_otlp::Protocol::HttpBinary)
            .with_endpoint(self.endpoint.clone())
            .with_http_client(self.client.with_gate(gate.clone()))
            .with_timeout(TIMEOUT)
            .build()?;
        let mut exporter = exporter::Exporter::new(span_exporter, gate);
        if channels {
            exporter = exporter.with_channel_counts(self.channel_exports.clone());
        }
        let processor = BatchSpanProcessor::builder(exporter)
            .with_batch_config(
                BatchConfigBuilder::default()
                    .with_max_queue_size(SPAN_QUEUE_SIZE)
                    .with_max_export_batch_size(SPAN_QUEUE_SIZE)
                    .with_scheduled_delay(Duration::from_secs(1))
                    .build(),
            )
            .build();
        Ok(SdkTracerProvider::builder()
            .with_resource(self.resource.clone())
            .with_sampler(Sampler::AlwaysOn)
            .with_span_limits(SpanLimits::default())
            .with_span_processor(processor)
            .build())
    }
}

impl Drop for Telemetry {
    fn drop(&mut self) {
        self.exporting.store(false, Ordering::Release);
        resource_telemetry::set_active(None);
        self.stop_channels();
        let _ = self.metrics.shutdown_with_timeout(TIMEOUT);
        let _ = self.traces.shutdown_with_timeout(TIMEOUT);
        diagnostics::record("telemetry.endpoint", None, "disabled");
    }
}

#[derive(Clone, Copy)]
enum TimingSource {
    Request,
    Wait,
}

impl TimingSource {
    fn observe(self, measurements: &Measurements, observe: impl FnMut(TimingSnapshot)) {
        match self {
            Self::Request => measurements
                .operation_timings()
                .filter(|t| t.count > 0)
                .for_each(observe),
            Self::Wait => measurements
                .wait_timings()
                .filter(|t| t.count > 0)
                .for_each(observe),
        }
    }
}

struct TimingMetrics {
    _attempts: ObservableCounter<u64>,
    _wall: ObservableCounter<f64>,
}

impl TimingMetrics {
    fn new(
        meter: &Meter,
        attempts: &'static str,
        wall: &'static str,
        label: &'static str,
        measurements: Arc<Measurements>,
        source: TimingSource,
    ) -> Self {
        let elapsed = measurements.clone();
        Self {
            _attempts: meter
                .u64_observable_counter(attempts)
                .with_callback(move |observer| {
                    source.observe(&measurements, |t| {
                        observer.observe(t.count, &[KeyValue::new(label, t.name)]);
                    });
                })
                .build(),
            _wall: meter
                .f64_observable_counter(wall)
                .with_unit("s")
                .with_callback(move |observer| {
                    source.observe(&elapsed, |t| {
                        observer
                            .observe(t.elapsed_us as f64 / 1e6, &[KeyValue::new(label, t.name)]);
                    });
                })
                .build(),
        }
    }
}

struct ScanMetrics {
    attempts: Counter<u64>,
    errors: Counter<u64>,
    limit_hits: Counter<u64>,
    wall: Counter<f64>,
    max: Gauge<f64>,
    _window_max: ObservableGauge<f64>,
    cpu: Counter<f64>,
    cpu_samples: Counter<u64>,
    entries: Gauge<u64>,
    zombie_reads: Gauge<u64>,
    daemon_child_zombie_reads: Gauge<u64>,
    daemon_child_zombie_commands: Gauge<u64>,
    daemon_child_zombies: Gauge<u64>,
    #[cfg(target_os = "linux")]
    adopted_reaps: Counter<u64>,
    barrier_timeouts: Counter<u64>,
}

impl ScanMetrics {
    fn new(meter: &Meter, measurements: Arc<Measurements>) -> Self {
        Self {
            attempts: meter.u64_counter("bkpr.process.scan.attempts").build(),
            errors: meter.u64_counter("bkpr.process.scan.errors").build(),
            limit_hits: meter.u64_counter("bkpr.process.scan.limit_hits").build(),
            wall: meter
                .f64_counter("bkpr.process.scan.wall")
                .with_unit("s")
                .build(),
            max: meter
                .f64_gauge("bkpr.process.scan.wall_max")
                .with_unit("s")
                .build(),
            _window_max: meter
                .f64_observable_gauge("bkpr.process.scan.wall_interval_max")
                .with_unit("s")
                .with_callback(move |observer| {
                    for (kind, max) in measurements.take_scan_window_maxima_us() {
                        if let Some(max) = max {
                            observer.observe(max as f64 / 1e6, &[KeyValue::new("scan.kind", kind)]);
                        }
                    }
                })
                .build(),
            cpu: meter
                .f64_counter("bkpr.process.scan.cpu")
                .with_unit("s")
                .build(),
            cpu_samples: meter.u64_counter("bkpr.process.scan.cpu_samples").build(),
            entries: meter.u64_gauge("bkpr.process.scan.entries").build(),
            zombie_reads: meter
                .u64_gauge("bkpr.process.scan.zombie_stat_reads")
                .build(),
            daemon_child_zombie_reads: meter
                .u64_gauge("bkpr.process.scan.daemon_child_zombie_stat_reads")
                .build(),
            daemon_child_zombie_commands: meter
                .u64_gauge("bkpr.process.scan.daemon_child_zombie_command_reads")
                .build(),
            daemon_child_zombies: meter
                .u64_gauge("bkpr.process.scan.daemon_child_zombies")
                .build(),
            #[cfg(target_os = "linux")]
            adopted_reaps: meter.u64_counter("bkpr.process.adopted_reaps").build(),
            barrier_timeouts: meter.u64_counter("bkpr.process.barrier.timeouts").build(),
        }
    }

    fn observe(&self, now: ScanSnapshot, before: Option<ScanSnapshot>) -> u64 {
        let kind = [KeyValue::new("scan.kind", now.kind)];
        let attempts = now.count.saturating_sub(before.map_or(0, |v| v.count));
        self.attempts.add(attempts, &kind);
        self.errors.add(
            now.errors.saturating_sub(before.map_or(0, |v| v.errors)),
            &kind,
        );
        self.limit_hits.add(
            now.limit_hits
                .saturating_sub(before.map_or(0, |v| v.limit_hits)),
            &kind,
        );
        let wall_us = now
            .total_us
            .saturating_sub(before.map_or(0, |v| v.total_us));
        self.wall.add(wall_us as f64 / 1e6, &kind);
        let cpu_samples = now
            .cpu_samples
            .saturating_sub(before.map_or(0, |v| v.cpu_samples));
        let cpu_us = now
            .cpu_total_us
            .saturating_sub(before.map_or(0, |v| v.cpu_total_us));
        if cpu_samples > 0 || cpu_us > 0 {
            self.cpu.add(cpu_us as f64 / 1e6, &kind);
            self.cpu_samples.add(cpu_samples, &kind);
        }
        if attempts > 0 {
            self.max.record(now.max_us as f64 / 1e6, &kind);
        }
        if let Some(entries) = now.entries {
            self.entries.record(entries, &kind);
        }
        if let Some(reads) = now.zombie_reads {
            self.zombie_reads.record(reads, &kind);
        }
        if let Some(reads) = now.daemon_child_zombie_reads {
            self.daemon_child_zombie_reads.record(reads, &kind);
        }
        if let Some(commands) = now.daemon_child_zombie_commands {
            for (command, reads) in ["git", "bwrap", "other"].into_iter().zip(commands) {
                self.daemon_child_zombie_commands.record(
                    reads,
                    &[
                        kind[0].clone(),
                        KeyValue::new("process.command_class", command),
                    ],
                );
            }
        }
        if let Some(counts) = now.daemon_child_zombies_by_ownership {
            for (ownership, count) in ["linked", "unproven"].into_iter().zip(counts) {
                self.daemon_child_zombies.record(
                    u64::from(count),
                    &[kind[0].clone(), KeyValue::new("pane.ownership", ownership)],
                );
            }
        }
        attempts
    }
}

#[cfg(target_os = "linux")]
struct UsageMetrics {
    sampler: super::resource_usage::Sampler,
    process_cpu: Counter<f64>,
    previous_cpu: Option<[f64; 2]>,
    resident: Gauge<u64>,
    swap: Gauge<u64>,
    threads: Gauge<u64>,
    thread_cpu: Counter<f64>,
    thread_cpu_observed: Gauge<u64>,
    previous_thread_roles: std::collections::HashSet<&'static str>,
    thread_read_pass: Gauge<u64>,
    interval: Gauge<f64>,
}

#[cfg(target_os = "linux")]
impl UsageMetrics {
    fn new(meter: &Meter) -> Option<Self> {
        Some(Self {
            sampler: super::resource_usage::Sampler::new()?,
            process_cpu: meter
                .f64_counter("bkpr.daemon.cpu.time")
                .with_unit("s")
                .build(),
            previous_cpu: None,
            resident: meter
                .u64_gauge("bkpr.daemon.memory.rss")
                .with_unit("By")
                .build(),
            swap: meter
                .u64_gauge("bkpr.daemon.memory.swap")
                .with_unit("By")
                .build(),
            threads: meter.u64_gauge("bkpr.daemon.threads").build(),
            thread_cpu: meter
                .f64_counter("bkpr.daemon.thread.cpu.time")
                .with_unit("s")
                .build(),
            thread_cpu_observed: meter.u64_gauge("bkpr.daemon.thread.cpu.observed").build(),
            previous_thread_roles: std::collections::HashSet::new(),
            thread_read_pass: meter
                .u64_gauge("bkpr.daemon.thread.stat_reads_complete")
                .build(),
            interval: meter
                .f64_gauge("bkpr.daemon.sample.interval")
                .with_unit("s")
                .build(),
        })
    }

    fn sample(&mut self, span: &mut impl Span) {
        let Some(usage) = self.sampler.sample() else {
            span.set_attribute(KeyValue::new("bkpr.procfs.sample.ok", false));
            return;
        };
        let current = [usage.user_seconds, usage.system_seconds];
        if let Some(previous) = self.previous_cpu.replace(current) {
            for ((now, before), mode) in current.into_iter().zip(previous).zip(["user", "system"]) {
                self.process_cpu
                    .add((now - before).max(0.0), &[KeyValue::new("cpu.mode", mode)]);
            }
        }
        self.resident.record(usage.resident_bytes, &[]);
        if let Some(swap) = usage.swap_bytes {
            self.swap.record(swap, &[]);
        }
        self.threads.record(usage.thread_count, &[]);
        self.thread_read_pass
            .record(u64::from(usage.thread_cpu_complete), &[]);
        span.set_attribute(KeyValue::new(
            "bkpr.daemon.threads",
            usage.thread_count as i64,
        ));
        span.set_attribute(KeyValue::new(
            "bkpr.daemon.rss_bytes",
            usage.resident_bytes as i64,
        ));
        if let Some(interval) = usage.sample_interval_seconds {
            self.interval.record(interval, &[]);
        }
        for role in self.previous_thread_roles.drain() {
            if !usage.thread_cpu.contains_key(role) {
                self.thread_cpu_observed
                    .record(0, &[KeyValue::new("thread.role", role)]);
            }
        }
        self.previous_thread_roles
            .extend(usage.thread_cpu.keys().copied());
        for (role, cpu) in usage.thread_cpu {
            let role = KeyValue::new("thread.role", role);
            self.thread_cpu_observed
                .record(cpu.threads_observed, std::slice::from_ref(&role));
            for (seconds, mode) in [(cpu.user_seconds, "user"), (cpu.system_seconds, "system")] {
                self.thread_cpu
                    .add(seconds, &[role.clone(), KeyValue::new("cpu.mode", mode)]);
            }
        }
        span.set_attribute(KeyValue::new(
            "bkpr.pane.thread_cpu.omitted",
            usage.omitted_pane_threads as i64,
        ));
        for thread in usage.busiest_pane_threads {
            span.add_event(
                "bkpr.pane.thread_cpu",
                vec![
                    KeyValue::new("bkpr.pane.id", thread.owner.pane_id().to_owned()),
                    KeyValue::new("thread.role", thread.role),
                    KeyValue::new("cpu.seconds", thread.seconds),
                ],
            );
        }
    }
}
