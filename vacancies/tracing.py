import atexit
import os

from opentelemetry import propagate, trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

#Имя сервиса
SERVICE_NAME = os.getenv("OTEL_SERVICE_NAME", "unknown-service")

#Адрес jaeger
OTLP_BASE_ENDPOINT = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://jaeger:4318").rstrip("/")
OTLP_TRACES_ENDPOINT = os.getenv(
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    f"{OTLP_BASE_ENDPOINT}/v1/traces",
)

#Описание сервиса
resource = Resource.create(
    {
        "service.name": SERVICE_NAME,
        "service.namespace": "lab2",
        "service.version": os.getenv("SERVICE_VERSION", "1.0.0"),
        "deployment.environment": os.getenv("DEPLOYMENT_ENVIRONMENT", "development"),
    }
)

#Настройка отправки spans в jaeger
tracer_provider = TracerProvider(resource=resource)
tracer_provider.add_span_processor(
    BatchSpanProcessor(
        OTLPSpanExporter(endpoint=OTLP_TRACES_ENDPOINT),
        max_export_batch_size=512,
        schedule_delay_millis=1000,
    )
)
trace.set_tracer_provider(tracer_provider)
tracer = trace.get_tracer("lab2.microservices")

#Завершение работы
def shutdown_tracing() -> None:
    tracer_provider.force_flush(timeout_millis=5000)
    tracer_provider.shutdown()

atexit.register(shutdown_tracing)