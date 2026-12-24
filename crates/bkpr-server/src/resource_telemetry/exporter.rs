use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    metrics::{Temporality, data::ResourceMetrics, exporter::PushMetricExporter},
    trace::{SpanData, SpanExporter},
};
use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// Gate the SDK's queue drain when an endpoint has been retired.
pub(super) struct Exporter<E> {
    inner: E,
    active: Arc<AtomicBool>,
}

impl<E> Exporter<E> {
    pub(super) fn new(inner: E, active: Arc<AtomicBool>) -> Self {
        Self { inner, active }
    }
}

impl<E> fmt::Debug for Exporter<E> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The wrapped exporter may include the endpoint in its Debug output.
        formatter.write_str("Bkpr telemetry exporter")
    }
}

impl<E: SpanExporter> SpanExporter for Exporter<E> {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        if self.active.load(Ordering::Acquire) {
            self.inner.export(batch).await
        } else {
            Ok(())
        }
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        if self.active.load(Ordering::Acquire) {
            self.inner.force_flush()
        } else {
            Ok(())
        }
    }
}

impl<E: PushMetricExporter> PushMetricExporter for Exporter<E> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        if self.active.load(Ordering::Acquire) {
            self.inner.export(metrics).await
        } else {
            Ok(())
        }
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        if self.active.load(Ordering::Acquire) {
            self.inner.force_flush()
        } else {
            Ok(())
        }
    }

    fn temporality(&self) -> Temporality {
        self.inner.temporality()
    }
}
