//! Bounded wake relationships retained by one session's channel store.

use super::{ChannelClaim, ChannelRecipient, WakeTarget};
use crate::channel_tracing::Tracing;
use bkpr_protocol::channels::MessageId;
use opentelemetry::{
    KeyValue,
    trace::{Span, SpanContext, SpanKind},
};
use std::{
    collections::VecDeque,
    time::{Duration, Instant, SystemTime},
};

const RETENTION: Duration = Duration::from_secs(300);
const MAX_PRODUCERS: usize = 256;
const MAX_CLAIMS: usize = 128;

struct Link<K> {
    key: K,
    span: SpanContext,
    deadline: Instant,
}

fn prune<K>(links: &mut VecDeque<Link<K>>) {
    let now = Instant::now();
    while links.front().is_some_and(|link| link.deadline <= now) {
        links.pop_front();
    }
}

fn retain<K>(links: &mut VecDeque<Link<K>>, capacity: usize, key: K, span: SpanContext) {
    if links.len() == capacity {
        links.pop_front();
    }
    links.push_back(Link {
        key,
        span,
        deadline: Instant::now() + RETENTION,
    });
}

struct Producer {
    message: MessageId,
    launch: String,
    binding: u64,
}

struct Batch {
    launch: String,
    receiver: String,
    id: String,
    generation: u64,
}

#[derive(Default)]
pub(super) struct WakeLinks {
    export_generation: u64,
    producers: VecDeque<Link<Producer>>,
    claims: VecDeque<Link<Batch>>,
}

impl WakeLinks {
    fn admit(&mut self, export_generation: u64) -> bool {
        if export_generation < self.export_generation {
            return false;
        }
        if export_generation > self.export_generation {
            self.producers.clear();
            self.claims.clear();
            self.export_generation = export_generation;
        }
        true
    }

    pub(super) fn post(
        &mut self,
        export_generation: u64,
        span: SpanContext,
        message: &MessageId,
        targets: &[WakeTarget<'_>],
    ) {
        if !self.admit(export_generation) {
            return;
        }
        prune(&mut self.producers);
        for target in targets.iter().take(MAX_PRODUCERS) {
            retain(
                &mut self.producers,
                MAX_PRODUCERS,
                Producer {
                    message: message.clone(),
                    launch: target.launch.to_owned(),
                    binding: target.binding,
                },
                span.clone(),
            );
        }
    }

    pub(super) fn claimed<'a>(
        &mut self,
        tracing: &Tracing,
        claim: &ChannelClaim<'_>,
        messages: impl Iterator<Item = &'a MessageId>,
        addressed: Option<&str>,
        pending_count: u32,
    ) {
        let Some(generation) = tracing.generation() else {
            return;
        };
        if !self.admit(generation) || self.producers.is_empty() {
            return;
        }
        prune(&mut self.claims);
        let producers = self.take_producers(claim.recipient, messages);
        let Some(cause) = cause(&producers, addressed).cloned() else {
            return;
        };
        let Some(mut span) = tracing.start(
            generation,
            "channel.wake.claim",
            SystemTime::now(),
            SpanKind::Internal,
            Some(cause.clone()),
        ) else {
            return;
        };
        span.set_attribute(KeyValue::new("bkpr.wake.pending", i64::from(pending_count)));
        let others = others(&cause, producers);
        span.set_attribute(KeyValue::new(
            "bkpr.wake.producer_links",
            others.len() as i64,
        ));
        for producer in others {
            span.add_link(producer, Vec::new());
        }
        retain(
            &mut self.claims,
            MAX_CLAIMS,
            Batch {
                launch: claim.recipient.launch.to_owned(),
                receiver: claim.receiver_id.to_owned(),
                id: claim.batch_id.to_owned(),
                generation: claim.generation,
            },
            span.span_context().clone(),
        );
        span.end();
    }

    fn take_producers<'a>(
        &mut self,
        recipient: ChannelRecipient<'_>,
        messages: impl Iterator<Item = &'a MessageId>,
    ) -> Vec<(MessageId, SpanContext)> {
        prune(&mut self.producers);
        let mut producers = Vec::new();
        for message in messages {
            if let Some(index) = self.producers.iter().position(|link| {
                link.key.message == *message
                    && link.key.launch == recipient.launch
                    && link.key.binding == recipient.binding
            }) && let Some(link) = self.producers.remove(index)
            {
                producers.push((link.key.message, link.span));
            }
        }
        producers
    }

    /// The claim's span as a W3C `traceparent`, for the turn this batch starts.
    pub(super) fn claim_traceparent(&self, batch: &str) -> Option<String> {
        let link = self.claims.iter().rev().find(|link| link.key.id == batch)?;
        let span = &link.span;
        Some(format!("00-{}-{}-01", span.trace_id(), span.span_id()))
    }

    pub(super) fn settled(
        &mut self,
        tracing: &Tracing,
        (launch, receiver, batch, generation): (&str, &str, &str, u64),
        outcome: &str,
    ) {
        let Some(export_generation) = tracing.generation() else {
            return;
        };
        if !self.admit(export_generation) || self.claims.is_empty() {
            return;
        }
        let Some(claim) = self.take_claim((launch, receiver, batch, generation)) else {
            return;
        };
        let Some(mut span) = tracing.start(
            export_generation,
            "channel.wake.outcome",
            SystemTime::now(),
            SpanKind::Internal,
            Some(claim),
        ) else {
            return;
        };
        let outcome = match outcome {
            "accepted" => "accepted",
            "failed" => "failed",
            "unknown" => "unknown",
            "expired" => "expired",
            _ => "other",
        };
        span.set_attribute(KeyValue::new("bkpr.wake.outcome", outcome));
        if outcome != "expired" {
            crate::channel_tracing::wake_diagnostic(
                export_generation,
                span.span_context().trace_id().to_bytes(),
            );
        }
        span.end();
    }

    fn take_claim(
        &mut self,
        (launch, receiver, batch, generation): (&str, &str, &str, u64),
    ) -> Option<SpanContext> {
        prune(&mut self.claims);
        let index = self.claims.iter().position(|link| {
            link.key.launch == launch
                && link.key.receiver == receiver
                && link.key.id == batch
                && link.key.generation == generation
        })?;
        self.claims.remove(index).map(|link| link.span)
    }
}

/// The post a wake belongs to: the one addressed to the recipient, or else the newest.
fn cause<'a>(
    producers: &'a [(MessageId, SpanContext)],
    addressed: Option<&str>,
) -> Option<&'a SpanContext> {
    producers
        .iter()
        .find(|(message, _)| addressed == Some(message.as_ref()))
        .or(producers.last())
        .map(|(_, span)| span)
}

/// The wake's other posts, which its span links to: each once, without the one it belongs to.
fn others(cause: &SpanContext, producers: Vec<(MessageId, SpanContext)>) -> Vec<SpanContext> {
    let mut others = Vec::new();
    for (_, producer) in producers {
        if producer != *cause && !others.contains(&producer) {
            others.push(producer);
        }
    }
    others
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanId, TraceFlags, TraceId, TraceState};

    fn context(tag: u8) -> SpanContext {
        SpanContext::new(
            TraceId::from_bytes([tag; 16]),
            SpanId::from_bytes([tag; 8]),
            TraceFlags::SAMPLED,
            false,
            TraceState::default(),
        )
    }

    #[test]
    fn a_claim_consumes_only_producers_from_its_exact_binding() {
        let mut links = WakeLinks::default();
        let first = MessageId("first".into());
        let second = MessageId("second".into());
        let recipient = ChannelRecipient {
            launch: "launch",
            binding: 7,
            participant: "agent",
        };
        let target = WakeTarget {
            launch: recipient.launch,
            binding: recipient.binding,
            participant: recipient.participant,
            addressed: true,
        };
        links.post(1, context(1), &first, &[target]);
        let target = WakeTarget {
            launch: recipient.launch,
            binding: 8,
            participant: recipient.participant,
            addressed: true,
        };
        links.post(1, context(2), &second, &[target]);
        let messages = [&first, &second];
        assert_eq!(
            links.take_producers(recipient, messages.into_iter()),
            vec![(first.clone(), context(1))]
        );
        assert!(
            links
                .take_producers(recipient, messages.into_iter())
                .is_empty()
        );
        assert_eq!(
            links.take_producers(
                ChannelRecipient {
                    binding: 8,
                    ..recipient
                },
                messages.into_iter()
            ),
            vec![(second.clone(), context(2))],
        );
    }

    #[test]
    fn a_wake_belongs_to_the_addressed_post_or_else_the_newest() {
        let posts = ["first", "second", "third"]
            .into_iter()
            .zip(1..)
            .map(|(id, tag)| (MessageId(id.into()), context(tag)))
            .collect::<Vec<_>>();
        assert_eq!(cause(&posts, Some("second")), Some(&context(2)));
        assert_eq!(cause(&posts, Some("untraced")), Some(&context(3)));
        assert_eq!(cause(&posts, None), Some(&context(3)));
        assert_eq!(cause(&[], None), None);
        assert_eq!(others(&context(2), posts), [context(1), context(3)]);
        assert!(others(&context(1), vec![(MessageId("first".into()), context(1))]).is_empty());
    }

    #[test]
    fn an_outcome_consumes_only_its_exact_claim_and_older_epochs_cannot_relink() {
        let mut links = WakeLinks::default();
        assert!(links.admit(1));
        let retain_claim = |links: &mut WakeLinks, receiver: &str, tag: u8| {
            retain(
                &mut links.claims,
                MAX_CLAIMS,
                Batch {
                    launch: "launch".into(),
                    receiver: receiver.into(),
                    id: "batch".into(),
                    generation: 3,
                },
                context(tag),
            );
        };
        retain_claim(&mut links, "old", 1);
        assert!(links.admit(2));
        retain_claim(&mut links, "new", 2);
        assert!(!links.admit(1));
        assert!(links.take_claim(("launch", "old", "batch", 3)).is_none());
        assert!(links.take_claim(("launch", "new", "batch", 4)).is_none());
        assert_eq!(
            links.take_claim(("launch", "new", "batch", 3)),
            Some(context(2))
        );
        assert!(links.take_claim(("launch", "new", "batch", 3)).is_none());
    }
}
