//! Sampled native post and wake observations for the local daemon experiment.

use crate::resource_telemetry::{self, Measurements};
use arc_swap::ArcSwapOption;
use opentelemetry::{
    Context,
    global::{BoxedSpan, BoxedTracer},
    trace::{Span, SpanContext, SpanKind, Tracer},
};
use std::{
    cell::{Cell, RefCell},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::SystemTime,
};

const INTERVAL_BUDGET: u64 = 16;
static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);

struct ChannelTracer {
    generation: u64,
    tracer: BoxedTracer,
    remaining: AtomicU64,
}

#[derive(Default)]
pub(crate) struct Tracing {
    current: ArcSwapOption<ChannelTracer>,
    sampled: AtomicU64,
    limited: AtomicU64,
    observed: [AtomicU64; 3],
}

#[derive(Clone, Copy)]
pub(crate) enum Observation {
    Post,
    WakeClaim,
    WakeOutcome,
}

impl Tracing {
    pub(crate) fn set_tracer(&self, tracer: Option<BoxedTracer>) {
        self.current.store(tracer.map(|tracer| {
            Arc::new(ChannelTracer {
                generation: NEXT_GENERATION.fetch_add(1, Relaxed),
                tracer,
                remaining: AtomicU64::new(INTERVAL_BUDGET),
            })
        }));
    }

    pub(crate) fn generation(&self) -> Option<u64> {
        self.current.load().as_ref().map(|t| t.generation)
    }

    pub(crate) fn reset_budget(&self) {
        if let Some(current) = self.current.load().as_ref() {
            current.remaining.store(INTERVAL_BUDGET, Relaxed);
        }
    }

    pub(crate) fn counters(&self) -> [u64; 2] {
        [self.sampled.load(Relaxed), self.limited.load(Relaxed)]
    }

    pub(crate) fn observe(&self, event: Observation, count: usize) {
        if count != 0 {
            self.observed[event as usize].fetch_add(count as u64, Relaxed);
        }
    }

    pub(crate) fn observations(&self) -> [(&'static str, u64); 3] {
        [
            ("native_authenticated_post", Observation::Post),
            ("durable_wake_claim", Observation::WakeClaim),
            ("durable_wake_outcome", Observation::WakeOutcome),
        ]
        .map(|(event, ordinal)| (event, self.observed[ordinal as usize].load(Relaxed)))
    }

    pub(crate) fn start(
        &self,
        generation: u64,
        name: &'static str,
        started_at: SystemTime,
        kind: SpanKind,
        parent: &Context,
    ) -> Option<BoxedSpan> {
        let current = self.current.load();
        let current = current.as_ref().filter(|t| t.generation == generation)?;
        if current
            .remaining
            .fetch_update(Relaxed, Relaxed, |left| left.checked_sub(1))
            .is_err()
        {
            self.limited.fetch_add(1, Relaxed);
            return None;
        }
        let tracer = &current.tracer;
        let span = tracer
            .span_builder(name)
            .with_kind(kind)
            .with_start_time(started_at)
            .start_with_context(tracer, parent);
        if span.is_recording() && span.span_context().is_sampled() {
            self.sampled.fetch_add(1, Relaxed);
            Some(span)
        } else {
            None
        }
    }
}

thread_local! {
    static REQUEST: RefCell<Option<Post>> = const { RefCell::new(None) };
    static WAKE_TRACE_ID: Cell<Option<(u64, [u8; 16])>> = const { Cell::new(None) };
}

struct Post {
    measurements: Arc<Measurements>,
    generation: Option<u64>,
    operation: &'static str,
    admitted_at: SystemTime,
    dispatched_at: Option<SystemTime>,
    authenticated: bool,
    span: Option<BoxedSpan>,
}

impl Post {
    fn is_current(&self) -> bool {
        self.generation.is_some()
            && self.generation == self.measurements.channel_tracing.generation()
            && resource_telemetry::is_active(&self.measurements)
    }
}

#[must_use]
pub(crate) struct PostScope;

impl PostScope {
    pub(crate) fn admit(measurements: Arc<Measurements>, operation: &'static str) -> Self {
        REQUEST.with_borrow_mut(|current| {
            debug_assert!(current.is_none(), "one native request per trace scope");
            *current = Some(Post {
                generation: measurements.channel_tracing.generation(),
                measurements,
                operation,
                admitted_at: SystemTime::now(),
                dispatched_at: None,
                authenticated: false,
                span: None,
            });
        });
        Self
    }

    pub(crate) fn dispatch(&self) {
        REQUEST.with_borrow_mut(|current| {
            if let Some(post) = current {
                post.dispatched_at = Some(SystemTime::now());
            }
        });
    }

    pub(crate) fn finish(self, outcome: &'static str) -> Option<(&'static str, [u8; 16])> {
        Self::end(outcome)
    }

    fn end(outcome: &'static str) -> Option<(&'static str, [u8; 16])> {
        let mut post = REQUEST.with_borrow_mut(Option::take)?;
        let mut span = post.span.take()?;
        let trace_id = span.span_context().trace_id().to_bytes();
        span.add_event(outcome, Vec::new());
        span.end();
        post.is_current().then_some((post.operation, trace_id))
    }
}

impl Drop for PostScope {
    fn drop(&mut self) {
        Self::end("reply_cancelled");
    }
}

pub(crate) fn native_authenticated_post() {
    if !resource_telemetry::enabled() {
        return;
    }
    REQUEST.with_borrow_mut(|current| {
        let Some(post) = current.as_mut() else { return };
        let Some(dispatched_at) = post.dispatched_at else {
            return;
        };
        if post.authenticated {
            return;
        }
        post.authenticated = true;
        post.measurements
            .channel_tracing
            .observe(Observation::Post, 1);
        let Some(generation) = post.generation else {
            return;
        };
        let Some(mut span) = post.measurements.channel_tracing.start(
            generation,
            post.operation,
            post.admitted_at,
            SpanKind::Server,
            &Context::new(),
        ) else {
            return;
        };
        span.add_event_with_timestamp("dispatch", dispatched_at, Vec::new());
        span.add_event("native_authenticated", Vec::new());
        post.span = Some(span);
    });
}

pub(crate) fn replayed_post() {
    if !resource_telemetry::enabled() {
        return;
    }
    REQUEST.with_borrow_mut(|current| {
        if let Some(span) = current.as_mut().and_then(|post| post.span.as_mut()) {
            span.add_event("replayed", Vec::new());
        }
    });
}

pub(crate) fn committed_post() -> Option<(u64, SpanContext)> {
    if !resource_telemetry::enabled() {
        return None;
    }
    REQUEST.with_borrow_mut(|current| {
        let post = current.as_mut()?;
        if !post.is_current() {
            return None;
        }
        let span = post.span.as_mut()?;
        span.add_event("committed", Vec::new());
        Some((post.generation?, span.span_context().clone()))
    })
}

pub(crate) fn retired_wake_outcomes(count: usize) {
    if count != 0 {
        resource_telemetry::record(|m| m.channel_tracing.observe(Observation::WakeOutcome, count));
    }
}

pub(crate) fn wake_diagnostic(generation: u64, trace_id: [u8; 16]) {
    WAKE_TRACE_ID.set(Some((generation, trace_id)));
}

pub(crate) fn take_wake_diagnostic() -> Option<[u8; 16]> {
    let (generation, trace_id) = WAKE_TRACE_ID.take()?;
    let measurements = resource_telemetry::active()?;
    (measurements.channel_tracing.generation() == Some(generation)).then_some(trace_id)
}
