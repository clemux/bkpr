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

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::{
        KeyValue,
        trace::{SpanBuilder, Status},
    };
    use std::{
        borrow::Cow,
        sync::{Mutex, MutexGuard},
    };

    const OPERATION: &str = "test.post";
    const LOCAL_TRACE: [u8; 16] = [1; 16];
    const CALLER_TRACE: [u8; 16] = [0xab; 16];
    const CALLER_SPAN: [u8; 8] = [0xcd; 8];

    struct Recorded {
        parent: SpanContext,
        context: SpanContext,
        events: Vec<String>,
        ended: Arc<Mutex<Vec<Recorded>>>,
    }

    impl Span for Recorded {
        fn add_event_with_timestamp<T: Into<Cow<'static, str>>>(
            &mut self,
            name: T,
            _: SystemTime,
            _: Vec<KeyValue>,
        ) {
            self.events.push(name.into().into_owned());
        }
        fn span_context(&self) -> &SpanContext {
            &self.context
        }
        fn is_recording(&self) -> bool {
            true
        }
        fn set_attribute(&mut self, _: KeyValue) {}
        fn set_status(&mut self, _: Status) {}
        fn update_name<T: Into<Cow<'static, str>>>(&mut self, _: T) {}
        fn add_link(&mut self, _: SpanContext, _: Vec<KeyValue>) {}
        fn end_with_timestamp(&mut self, _: SystemTime) {
            self.ended.lock().unwrap().push(Recorded {
                parent: self.parent.clone(),
                context: self.context.clone(),
                events: std::mem::take(&mut self.events),
                ended: Arc::default(),
            });
        }
    }

    struct Recorder(Arc<Mutex<Vec<Recorded>>>);

    impl Tracer for Recorder {
        type Span = Recorded;
        fn build_with_context(&self, _: SpanBuilder, parent: &Context) -> Recorded {
            let parent = parent.span().span_context().clone();
            let trace = if parent.is_valid() {
                parent.trace_id()
            } else {
                TraceId::from_bytes(LOCAL_TRACE)
            };
            Recorded {
                context: SpanContext::new(
                    trace,
                    SpanId::from_bytes([2; 8]),
                    TraceFlags::SAMPLED,
                    false,
                    TraceState::default(),
                ),
                parent,
                events: Vec::new(),
                ended: self.0.clone(),
            }
        }
    }

    // Only one set of measurements is active per process.
    struct Fixture {
        measurements: Arc<Measurements>,
        ended: Arc<Mutex<Vec<Recorded>>>,
        _exclusive: MutexGuard<'static, ()>,
    }

    impl Fixture {
        fn new() -> Self {
            static EXCLUSIVE: Mutex<()> = Mutex::new(());
            let exclusive = EXCLUSIVE.lock().unwrap_or_else(|e| e.into_inner());
            let fixture = Self {
                measurements: Arc::default(),
                ended: Arc::default(),
                _exclusive: exclusive,
            };
            fixture.renew_tracer();
            resource_telemetry::set_active(Some(fixture.measurements.clone()));
            fixture
        }
        fn renew_tracer(&self) {
            let tracer = BoxedTracer::new(Box::new(Recorder(self.ended.clone())));
            self.measurements.channel_tracing.set_tracer(Some(tracer));
        }
        fn authenticated(&self, parent: Option<Traceparent>) -> PostScope {
            let scope = PostScope::admit(self.measurements.clone(), OPERATION, parent);
            scope.dispatch();
            native_authenticated_post();
            scope
        }
        fn ended(&self) -> Vec<Recorded> {
            std::mem::take(&mut self.ended.lock().unwrap())
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            resource_telemetry::set_active(None);
        }
    }

    fn caller(flags: &str) -> Option<Traceparent> {
        let value = format!("00-{}-{}-{flags}", "ab".repeat(16), "cd".repeat(8));
        Some(Traceparent::parse(value.as_bytes()).unwrap())
    }

    fn assert_joined(span: &Recorded, events: &[&str]) {
        assert_eq!(span.parent.trace_id().to_bytes(), CALLER_TRACE);
        assert_eq!(span.parent.span_id().to_bytes(), CALLER_SPAN);
        assert!(span.parent.is_remote());
        assert_eq!(span.events, events);
    }

    #[test]
    fn a_refused_post_never_joins_the_callers_trace() {
        let fixture = Fixture::new();
        let unauthenticated =
            PostScope::admit(fixture.measurements.clone(), OPERATION, caller("01"));
        unauthenticated.dispatch();
        assert_eq!(unauthenticated.finish("refused"), None);
        assert_eq!(fixture.authenticated(caller("01")).finish("refused"), None);
        assert!(fixture.ended().is_empty());
    }

    #[test]
    fn a_commit_and_an_authorized_replay_join_the_exact_caller_span() {
        let fixture = Fixture::new();
        let scope = fixture.authenticated(caller("01"));
        let (_, producer) = committed_post().unwrap();
        assert_eq!(producer.trace_id().to_bytes(), CALLER_TRACE);
        assert_eq!(scope.finish("replied"), Some((OPERATION, CALLER_TRACE)));
        let scope = fixture.authenticated(caller("01"));
        replayed_post();
        assert_eq!(scope.finish("replied"), Some((OPERATION, CALLER_TRACE)));

        let ended = fixture.ended();
        assert_eq!(ended.len(), 2);
        let events = |accepted| ["dispatch", "native_authenticated", accepted, "replied"];
        assert_joined(&ended[0], &events("committed"));
        assert_joined(&ended[1], &events("replayed"));
    }

    #[test]
    fn an_unsampled_first_commit_records_no_span_and_no_producer() {
        let fixture = Fixture::new();
        let scope = fixture.authenticated(caller("00"));
        assert!(committed_post().is_none());
        assert_eq!(scope.finish("replied"), None);
        assert!(fixture.ended().is_empty());
    }

    #[test]
    fn a_post_without_a_parent_records_a_local_root() {
        let fixture = Fixture::new();
        let scope = fixture.authenticated(None);
        let (_, producer) = committed_post().unwrap();
        assert_eq!(producer.trace_id().to_bytes(), LOCAL_TRACE);
        assert_eq!(scope.finish("replied"), Some((OPERATION, LOCAL_TRACE)));
        let ended = fixture.ended();
        assert_eq!(ended.len(), 1);
        assert!(!ended[0].parent.is_valid());
    }

    #[test]
    fn a_dropped_or_retired_request_leaves_nothing_for_the_next_one() {
        let fixture = Fixture::new();
        drop(fixture.authenticated(caller("01")));
        assert!(committed_post().is_none());

        let retired = fixture.authenticated(caller("01"));
        fixture.renew_tracer();
        assert!(committed_post().is_none());
        assert_eq!(retired.finish("replied"), None);
        assert!(fixture.ended().is_empty());

        let scope = fixture.authenticated(None);
        assert!(committed_post().is_some());
        assert_eq!(scope.finish("replied"), Some((OPERATION, LOCAL_TRACE)));
        assert_eq!(fixture.ended().len(), 1);
    }
}
