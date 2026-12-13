use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use opentelemetry::metrics::Counter;
use opentelemetry::metrics::Histogram;
use opentelemetry::metrics::UpDownCounter;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::Aggregation;
use opentelemetry_sdk::metrics::InstrumentKind;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::Resource;
use tokio::spawn;
use tonic_middleware::Middleware;
use tracing::info_span;
use tracing::Instrument as _;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

pub(crate) fn init_telemetry(resource: Resource) -> anyhow::Result<()> {
    let meter_exporter = opentelemetry_otlp::MetricExporter::builder()
        .with_tonic()
        .build()?;

    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(meter_exporter)
        .with_resource(resource.clone())
        // The incantation to make histograms use dynamically-chosen exponential buckets.
        .with_view(|inst| {
            if let InstrumentKind::Histogram = inst.kind() {
                opentelemetry_sdk::metrics::Stream::builder()
                    .with_aggregation(Aggregation::Base2ExponentialHistogram {
                        max_size: 160,
                        max_scale: 20,
                        record_min_max: true,
                    })
                    .build()
                    .ok()
            } else {
                None
            }
        })
        .build();

    opentelemetry::global::set_meter_provider(meter_provider);

    let meter = opentelemetry::global::meter("obsidian");
    let gauge = meter.u64_gauge("obsidian_hello_world").build();
    gauge.record(1, &[]);
    spawn(async {
        loop {
            let meter = opentelemetry::global::meter("obsidian");
            let counter = meter.u64_counter("obsidian_hello_world_ctr").build();
            counter.add(1, &[]);

            tokio::time::sleep(Duration::from_millis(500))
                .instrument(info_span!("test_span"))
                .await;
        }
    });

    let otlp_exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .build()?;

    let tracer_provider = opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(otlp_exporter)
        .with_resource(resource)
        .build();

    let tracer = tracer_provider.tracer("obsidian");

    opentelemetry::global::set_tracer_provider(tracer_provider);

    let telemetry_layer = tracing_opentelemetry::layer().with_tracer(tracer);

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::from_default_env()
                .add_directive(tracing::Level::INFO.into())
                // The spans created by OtelGrpcLayer are TRACE.
                .add_directive("otel::tracing=trace".parse()?),
        )
        .with(telemetry_layer) // Export to OTel gRPC
        .init();

    Ok(())
}

#[derive(Clone)]
pub(crate) struct MetricsMiddleware {
    responses: Counter<u64>,
    in_flight: UpDownCounter<i64>,
    duration_ms: Histogram<f64>,
}

impl MetricsMiddleware {
    pub fn new() -> Self {
        let meter = opentelemetry::global::meter("tonic");

        Self {
            responses: meter.u64_counter("grpc.server.responses").build(),
            in_flight: meter.i64_up_down_counter("grpc.server.in_flight").build(),
            duration_ms: meter.f64_histogram("grpc.server.duration").build(),
        }
    }
}

#[async_trait]
impl<S> Middleware<S> for MetricsMiddleware
where
    S: tonic_middleware::ServiceBound,
    S::Future: Send,
{
    async fn call(
        &self,
        req: tonic::codegen::http::Request<tonic::body::Body>,
        mut service: S,
    ) -> Result<tonic::codegen::http::Response<tonic::body::Body>, S::Error> {
        let (service_name, method_name) = req
            .uri()
            .path()
            .strip_prefix("/")
            .unwrap_or("")
            .split_once("/")
            .unwrap_or(("Unknown", "Unknown"));

        let mut labels = vec![
            KeyValue::new("service", service_name.to_string()),
            KeyValue::new("method", method_name.to_string()),
        ];

        self.in_flight.add(1, &labels);
        let start = Instant::now();

        let result = service.call(req).await;

        let elapsed = start.elapsed();
        self.in_flight.add(-1, &labels);

        let code = result.as_ref().map_or(tonic::Code::Unknown, |resp| {
            resp.headers()
                .get("grpc-status")
                .map(|s| tonic::Code::from_bytes(s.as_bytes()))
                .unwrap_or(tonic::Code::Ok)
        });

        self.duration_ms.record(elapsed.as_millis_f64(), &labels);
        labels.push(KeyValue::new("code", code_to_attribute(code)));
        self.responses.add(1, &labels);

        result
    }
}

fn code_to_attribute(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "ok",
        tonic::Code::Cancelled => "cancelled",
        tonic::Code::Unknown => "unknown",
        tonic::Code::InvalidArgument => "invalid_argument",
        tonic::Code::DeadlineExceeded => "deadline_exceeded",
        tonic::Code::NotFound => "not_found",
        tonic::Code::AlreadyExists => "already_exists",
        tonic::Code::PermissionDenied => "permission_denied",
        tonic::Code::ResourceExhausted => "resource_exhausted",
        tonic::Code::FailedPrecondition => "failed_precondition",
        tonic::Code::Aborted => "aborted",
        tonic::Code::OutOfRange => "out_of_range",
        tonic::Code::Unimplemented => "unimplemented",
        tonic::Code::Internal => "internal",
        tonic::Code::Unavailable => "unavailable",
        tonic::Code::DataLoss => "data_loss",
        tonic::Code::Unauthenticated => "unauthenticated",
    }
}
