//! Sampled native post and wake observations for the local daemon experiment.

use crate::resource_telemetry::{self, Measurements};
use arc_swap::ArcSwapOption;
use bkpr_protocol::wire::Traceparent;
use opentelemetry::{
    Context,
    global::{BoxedSpan, BoxedTracer},
    trace::{
        Span, SpanContext, SpanId, SpanKind, TraceContextExt, TraceFlags, TraceId, TraceState,
        Tracer,
    },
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
        parent: Option<SpanContext>,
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
        let parent = match parent {
            Some(span) => Context::new().with_remote_span_context(span),
            None => Context::new(),
        };
        let span = tracer
            .span_builder(name)
            .with_kind(kind)
            .with_start_time(started_at)
            .start_with_context(tracer, &parent);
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
    authenticated_at: Option<SystemTime>,
    traceparent: Option<Traceparent>,
    span: Option<BoxedSpan>,
}

impl Post {
    fn is_current(&self) -> bool {
        self.generation.is_some()
            && self.generation == self.measurements.channel_tracing.generation()
            && resource_telemetry::is_active(&self.measurements)
    }

    fn start(&self, parent: Option<SpanContext>) -> Option<BoxedSpan> {
        let dispatched_at = self.dispatched_at?;
        let authenticated_at = self.authenticated_at?;
        let mut span = self.measurements.channel_tracing.start(
            self.generation?,
            self.operation,
            self.admitted_at,
            SpanKind::Server,
            parent,
        )?;
        span.add_event_with_timestamp("dispatch", dispatched_at, Vec::new());
        span.add_event_with_timestamp("native_authenticated", authenticated_at, Vec::new());
        Some(span)
    }

    // Caller authentication precedes channel and workspace checks. Only a
    // commit or an authorized receipt lookup can join a caller's trace.
    fn accepted_span(&mut self) -> Option<&mut BoxedSpan> {
        if let Some(parent) = self.traceparent.take() {
            if !parent.sampled() || !self.is_current() {
                return None;
            }
            self.span = self.start(Some(SpanContext::new(
                TraceId::from_bytes(parent.trace_id()),
                SpanId::from_bytes(parent.parent_id()),
                TraceFlags::SAMPLED,
                true,
                TraceState::default(),
            )));
        }
        self.span.as_mut()
    }
}

#[must_use]
pub(crate) struct PostScope;

impl PostScope {
    pub(crate) fn admit(
        measurements: Arc<Measurements>,
        operation: &'static str,
        traceparent: Option<Traceparent>,
    ) -> Self {
        REQUEST.with_borrow_mut(|current| {
            debug_assert!(current.is_none(), "one native request per trace scope");
            let generation = measurements.channel_tracing.generation();
            *current = Some(Post {
                generation,
                measurements,
                operation,
                admitted_at: SystemTime::now(),
                dispatched_at: None,
                authenticated_at: None,
                traceparent: generation.and(traceparent),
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
        if post.dispatched_at.is_none() || post.authenticated_at.is_some() {
            return;
        }
        post.authenticated_at = Some(SystemTime::now());
        post.measurements
            .channel_tracing
            .observe(Observation::Post, 1);
        if post.generation.is_some() && post.traceparent.is_none() {
            post.span = post.start(None);
        }
    });
}

pub(crate) fn replayed_post() {
    if !resource_telemetry::enabled() {
        return;
    }
    REQUEST.with_borrow_mut(|current| {
        if let Some(span) = current.as_mut().and_then(Post::accepted_span) {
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
        let generation = post.generation?;
        let span = post.accepted_span()?;
        span.add_event("committed", Vec::new());
        Some((generation, span.span_context().clone()))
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
