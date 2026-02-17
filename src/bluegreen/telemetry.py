"""
Pluggable OpenTelemetry tracing for the bluegreen framework.

Activation
----------
Set **one** of these to a truthy value to enable OTel:

  * Spark conf: ``bluegreen.telemetry.enabled = true``
  * Environment variable: ``BLUEGREEN_OTEL_ENABLED=1``

When disabled (the default) every function in this module is a no-op.
``get_tracer()`` returns a no-op tracer so callers never need to
branch on whether tracing is active.

Configuration
-------------
The OTLP gRPC exporter reads standard OTel env vars, but this module
sets sensible defaults:

  * ``OTEL_EXPORTER_OTLP_ENDPOINT`` — no default; must be provided
  * ``OTEL_SERVICE_NAME``           — default ``bluegreen``

Override either via env vars or Spark conf:

  * ``bluegreen.telemetry.endpoint``     → OTLP endpoint
  * ``bluegreen.telemetry.service_name`` → service name
  * ``bluegreen.telemetry.insecure``     → ``true`` to disable TLS
  * ``bluegreen.telemetry.headers``      → comma-separated ``key=value`` pairs
    (e.g. ``x-otlp-key=mysecret``) sent with every OTLP request.
    Falls back to ``OTEL_EXPORTER_OTLP_HEADERS``.
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from opentelemetry.trace import Tracer, TracerProvider
    from pyspark.sql import SparkSession

log = logging.getLogger("bluegreen.telemetry")

_DEFAULT_ENDPOINT = ""
_DEFAULT_SERVICE_NAME = "bluegreen"

_provider: TracerProvider | None = None
_enabled: bool | None = None
_console_handler_attached: bool = False


def _ensure_console_handler() -> None:
    """Attach a ``StreamHandler`` to the ``bluegreen`` logger (idempotent).

    This guarantees every ``log.info()`` call prints to stdout so output
    is visible in Databricks notebook cells and driver logs.
    """
    global _console_handler_attached
    if _console_handler_attached:
        return

    bg_logger = logging.getLogger("bluegreen")
    # Only add if no StreamHandler already exists (avoid duplicates)
    if not any(isinstance(h, logging.StreamHandler) for h in bg_logger.handlers):
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("[%(name)s] %(levelname)s %(message)s"))
        bg_logger.addHandler(handler)
    bg_logger.setLevel(logging.INFO)
    _console_handler_attached = True


def _spark_conf_get(spark: SparkSession | None, key: str, default: str = "") -> str:
    """Read a spark conf key, returning *default* on any failure."""
    if spark is None:
        return default
    try:
        return spark.conf.get(key) or default
    except Exception:
        return default


def is_enabled(spark: SparkSession | None = None) -> bool:
    """Check whether OTel tracing should be active."""
    global _enabled
    if _enabled is not None:
        return _enabled

    # Spark conf takes precedence
    flag = _spark_conf_get(spark, "bluegreen.telemetry.enabled")
    if not flag:
        flag = os.environ.get("BLUEGREEN_OTEL_ENABLED", "")
    _enabled = flag.lower() in ("1", "true", "yes")
    return _enabled


def init(spark: SparkSession | None = None) -> None:
    """
    Initialise the OTel TracerProvider with an OTLP/gRPC exporter.

    Also ensures the ``bluegreen`` logger has a console handler so that
    all log output is visible in Databricks notebook output cells.

    Safe to call multiple times — second calls are no-ops.
    Does nothing (except console handler) if tracing is disabled.
    """
    global _provider

    # Always ensure a console handler is attached so log.info() is visible
    _ensure_console_handler()

    if not is_enabled(spark):
        log.debug("OTel tracing disabled — skipping init")
        return

    if _provider is not None:
        return

    try:
        from opentelemetry import trace
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
    except ImportError:
        log.warning(
            "OTel packages not installed — tracing disabled. "
            "Install with: pip install bluegreen[otel]"
        )
        _provider = None
        return

    endpoint = (
        _spark_conf_get(spark, "bluegreen.telemetry.endpoint")
        or os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "")
        or _DEFAULT_ENDPOINT
    )
    service_name = (
        _spark_conf_get(spark, "bluegreen.telemetry.service_name")
        or os.environ.get("OTEL_SERVICE_NAME", "")
        or _DEFAULT_SERVICE_NAME
    )
    insecure = _spark_conf_get(spark, "bluegreen.telemetry.insecure").lower() in (
        "1",
        "true",
        "yes",
    ) or os.environ.get("OTEL_EXPORTER_OTLP_INSECURE", "").lower() in ("1", "true")

    headers_raw = _spark_conf_get(spark, "bluegreen.telemetry.headers") or os.environ.get(
        "OTEL_EXPORTER_OTLP_HEADERS", ""
    )
    headers: dict[str, str] | None = None
    if headers_raw:
        headers = {}
        for pair in headers_raw.split(","):
            pair = pair.strip()
            if "=" in pair:
                k, v = pair.split("=", 1)
                headers[k.strip()] = v.strip()

    resource = Resource.create({"service.name": service_name})
    provider = TracerProvider(resource=resource)

    exporter = OTLPSpanExporter(endpoint=endpoint, insecure=insecure, headers=headers)
    provider.add_span_processor(BatchSpanProcessor(exporter))

    trace.set_tracer_provider(provider)
    _provider = provider

    log.info(
        "OTel tracing initialised — endpoint=%s service=%s insecure=%s headers=%s",
        endpoint,
        service_name,
        insecure,
        list(headers.keys()) if headers else "none",
    )

    # Attach OTel log handler so Python log records are exported as OTLP logs
    _attach_otel_log_handler(resource, endpoint, insecure, headers)


def _attach_otel_log_handler(resource, endpoint: str, insecure: bool, headers: dict | None):
    """Wire the ``bluegreen`` Python logger to the OTLP log exporter.

    This makes every ``log.info()`` / ``log.warning()`` etc. visible in
    Grafana alongside traces — no ``print()`` required.
    """
    try:
        from opentelemetry._logs import set_logger_provider
        from opentelemetry.exporter.otlp.proto.grpc._log_exporter import (
            OTLPLogExporter,
        )
        from opentelemetry.sdk._logs import LoggerProvider, LoggingHandler
        from opentelemetry.sdk._logs.export import BatchLogRecordProcessor
    except ImportError:
        log.debug("OTel log packages not available — skipping log handler")
        return

    try:
        log_provider = LoggerProvider(resource=resource)
        log_exporter = OTLPLogExporter(endpoint=endpoint, insecure=insecure, headers=headers)
        log_provider.add_log_record_processor(BatchLogRecordProcessor(log_exporter))
        set_logger_provider(log_provider)

        otel_handler = LoggingHandler(level=logging.DEBUG, logger_provider=log_provider)
        logging.getLogger("bluegreen").addHandler(otel_handler)
        log.info("OTel log handler attached to 'bluegreen' logger")
    except Exception as exc:
        log.warning("Failed to attach OTel log handler: %s", exc)


def get_tracer(name: str = "bluegreen") -> Tracer:
    """
    Return a Tracer for manual span creation.

    If OTel is disabled or not initialised, returns a no-op tracer —
    callers never need to guard with ``if is_enabled()``.
    """
    from opentelemetry import trace

    return trace.get_tracer(name)


def shutdown() -> None:
    """Flush pending spans and shut down the provider."""
    global _provider, _enabled
    if _provider is not None:
        try:
            _provider.force_flush()
            _provider.shutdown()
        except Exception as e:
            log.warning("OTel shutdown error: %s", e)
        _provider = None
    _enabled = None
