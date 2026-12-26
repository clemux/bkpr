use opentelemetry_http::{Bytes, HttpClient, HttpError, Request, Response};
use opentelemetry_sdk::{
    Resource,
    error::OTelSdkResult,
    metrics::{Temporality, data::ResourceMetrics, exporter::PushMetricExporter},
    trace::{SpanData, SpanExporter},
};
use std::{
    fmt,
    io::{self, Read},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

const MAX_REPLY_BYTES: usize = 64 * 1024;

/// Keep collector replies within the experiment's time and memory limits.
#[derive(Clone, Debug)]
pub(super) struct Http {
    client: reqwest::blocking::Client,
    timeout: Duration,
    active: Arc<AtomicBool>,
}

impl Http {
    pub(super) fn with_gate(&self, active: Arc<AtomicBool>) -> Self {
        Self {
            active,
            ..self.clone()
        }
    }

    pub(super) fn new(timeout: Duration, active: Arc<AtomicBool>) -> Result<Self, reqwest::Error> {
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()?;
        Ok(Self {
            client,
            timeout,
            active,
        })
    }
}

#[async_trait::async_trait]
impl HttpClient for Http {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        let mut request: reqwest::blocking::Request = request.try_into()?;
        // The per-request timeout also reaches the asynchronous response body.
        *request.timeout_mut() = Some(self.timeout);
        // The destination may have retired while the SDK encoded the batch.
        if !self.active.load(Ordering::Acquire) {
            return Err(io::Error::other("retired OTLP destination").into());
        }
        let mut reply = self.client.execute(request)?.error_for_status()?;
        let status = reply.status();
        let headers = std::mem::take(reply.headers_mut());
        let mut body = Vec::new();
        reply
            .take((MAX_REPLY_BYTES + 1) as u64)
            .read_to_end(&mut body)?;
        if body.len() > MAX_REPLY_BYTES {
            return Err(
                io::Error::new(io::ErrorKind::InvalidData, "OTLP reply exceeds 64 KiB").into(),
            );
        }
        let mut response = Response::new(body.into());
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        Ok(response)
    }
}

/// Gate the SDK's queue drain when an endpoint has been retired.
pub(super) struct Exporter<E> {
    inner: E,
    active: Arc<AtomicBool>,
    channel_counts: Option<Arc<ChannelExports>>,
}

#[derive(Default)]
pub(super) struct ChannelExports {
    sent: AtomicU64,
    failed: AtomicU64,
}

impl ChannelExports {
    pub(super) fn counts(&self) -> [(&'static str, u64); 2] {
        [
            ("sent", self.sent.load(Ordering::Relaxed)),
            ("failed", self.failed.load(Ordering::Relaxed)),
        ]
    }
}

impl<E> Exporter<E> {
    pub(super) fn new(inner: E, active: Arc<AtomicBool>) -> Self {
        Self {
            inner,
            active,
            channel_counts: None,
        }
    }

    pub(super) fn with_channel_counts(mut self, counts: Arc<ChannelExports>) -> Self {
        self.channel_counts = Some(counts);
        self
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
            let count = batch.len() as u64;
            let result = self.inner.export(batch).await;
            if let Some(counts) = &self.channel_counts {
                let counter = if result.is_ok() {
                    &counts.sent
                } else {
                    &counts.failed
                };
                counter.fetch_add(count, Ordering::Relaxed);
            }
            result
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
