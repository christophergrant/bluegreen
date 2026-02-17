"""
Unit tests for bluegreen.telemetry.

Tests the enablement logic, configuration parsing, and lifecycle
without requiring a real OTel collector or Spark session.
"""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

import pytest

import bluegreen.telemetry as tel

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class MockSparkConf:
    def __init__(self, values: dict):
        self._values = values

    def get(self, key, default=None):
        if key in self._values:
            return self._values[key]
        if default is not None:
            return default
        raise Exception(f"not found: {key}")


class MockSpark:
    def __init__(self, conf_values: dict):
        self.conf = MockSparkConf(conf_values)


@pytest.fixture(autouse=True)
def reset_telemetry_state():
    """Reset module-level state between tests."""
    tel._enabled = None
    tel._provider = None
    yield
    tel._enabled = None
    tel._provider = None


# ===========================================================================
# _spark_conf_get
# ===========================================================================


class TestSparkConfGet:
    def test_returns_value(self):
        spark = MockSpark({"my.key": "hello"})
        assert tel._spark_conf_get(spark, "my.key") == "hello"  # type: ignore[invalid-argument-type]

    def test_returns_default_on_miss(self):
        spark = MockSpark({})
        assert tel._spark_conf_get(spark, "missing", "fallback") == "fallback"  # type: ignore[invalid-argument-type]

    def test_returns_default_on_none_spark(self):
        assert tel._spark_conf_get(None, "key", "fb") == "fb"

    def test_returns_default_on_exception(self):
        spark = MockSpark({})
        assert tel._spark_conf_get(spark, "no.default") == ""  # type: ignore[invalid-argument-type]

    def test_empty_value_uses_default(self):
        spark = MockSpark({"my.key": ""})
        assert tel._spark_conf_get(spark, "my.key", "fallback") == "fallback"  # type: ignore[invalid-argument-type]


# ===========================================================================
# is_enabled
# ===========================================================================


class TestIsEnabled:
    def test_disabled_by_default(self):
        spark = MockSpark({})
        with patch.dict(os.environ, {}, clear=False):
            env_backup = os.environ.pop("BLUEGREEN_OTEL_ENABLED", None)
            try:
                assert not tel.is_enabled(spark)  # type: ignore[invalid-argument-type]
            finally:
                if env_backup is not None:
                    os.environ["BLUEGREEN_OTEL_ENABLED"] = env_backup

    def test_enabled_via_spark_conf(self):
        spark = MockSpark({"bluegreen.telemetry.enabled": "true"})
        assert tel.is_enabled(spark)  # type: ignore[invalid-argument-type]

    def test_enabled_via_env_var(self):
        spark = MockSpark({})
        with patch.dict(os.environ, {"BLUEGREEN_OTEL_ENABLED": "1"}):
            assert tel.is_enabled(spark)  # type: ignore[invalid-argument-type]

    def test_spark_conf_false_disables(self):
        """Spark conf 'false' disables even if env var is set."""
        spark = MockSpark({"bluegreen.telemetry.enabled": "false"})
        with patch.dict(os.environ, {"BLUEGREEN_OTEL_ENABLED": "1"}):
            assert not tel.is_enabled(spark)  # type: ignore[invalid-argument-type]

    def test_caches_result(self):
        spark = MockSpark({})
        with patch.dict(os.environ, {"BLUEGREEN_OTEL_ENABLED": "1"}):
            assert tel.is_enabled(spark)  # type: ignore[invalid-argument-type]
        # Cached — still True even without env var
        assert tel.is_enabled()

    def test_various_truthy_values(self):
        for val in ("1", "true", "TRUE", "yes", "YES", "True"):
            tel._enabled = None
            with patch.dict(os.environ, {"BLUEGREEN_OTEL_ENABLED": val}):
                assert tel.is_enabled(MockSpark({})), f"Expected {val!r} to enable"  # type: ignore[invalid-argument-type]

    def test_various_falsy_values(self):
        for val in ("0", "false", "no", "off", ""):
            tel._enabled = None
            with patch.dict(os.environ, {"BLUEGREEN_OTEL_ENABLED": val}):
                assert not tel.is_enabled(MockSpark({})), f"Expected {val!r} to disable"  # type: ignore[invalid-argument-type]

    def test_no_spark_still_checks_env(self):
        tel._enabled = None
        with patch.dict(os.environ, {"BLUEGREEN_OTEL_ENABLED": "yes"}):
            assert tel.is_enabled(None)


# ===========================================================================
# init
# ===========================================================================


class TestInit:
    def test_noop_when_disabled(self):
        spark = MockSpark({})
        env_backup = os.environ.pop("BLUEGREEN_OTEL_ENABLED", None)
        try:
            tel.init(spark)  # type: ignore[invalid-argument-type]
            assert tel._provider is None
        finally:
            if env_backup is not None:
                os.environ["BLUEGREEN_OTEL_ENABLED"] = env_backup

    def test_idempotent(self):
        """Second init call is a no-op."""
        tel._enabled = True
        mock_provider = MagicMock()
        tel._provider = mock_provider
        tel.init()
        assert tel._provider is mock_provider

    def test_multiple_calls_safe(self):
        """Multiple init calls with disabled don't cause errors."""
        tel._enabled = False
        tel.init()
        tel.init()
        assert tel._provider is None


# ===========================================================================
# init — full configuration wiring (headers, endpoint, insecure)
# ===========================================================================


def _otel_mocks():
    """Return a dict of mocks for OTel imports used inside ``init()``."""
    mock_trace = MagicMock()
    mock_exporter_cls = MagicMock()
    mock_resource_cls = MagicMock()
    mock_provider_cls = MagicMock()
    mock_processor_cls = MagicMock()

    modules = {
        "opentelemetry": MagicMock(trace=mock_trace),
        "opentelemetry.trace": mock_trace,
        "opentelemetry.context": MagicMock(),
        "opentelemetry.exporter": MagicMock(),
        "opentelemetry.exporter.otlp": MagicMock(),
        "opentelemetry.exporter.otlp.proto": MagicMock(),
        "opentelemetry.exporter.otlp.proto.grpc": MagicMock(),
        "opentelemetry.exporter.otlp.proto.grpc.trace_exporter": MagicMock(
            OTLPSpanExporter=mock_exporter_cls,
        ),
        "opentelemetry.sdk": MagicMock(),
        "opentelemetry.sdk.resources": MagicMock(Resource=mock_resource_cls),
        "opentelemetry.sdk.trace": MagicMock(TracerProvider=mock_provider_cls),
        "opentelemetry.sdk.trace.export": MagicMock(
            BatchSpanProcessor=mock_processor_cls,
        ),
    }
    return {
        "modules": modules,
        "trace": mock_trace,
        "OTLPSpanExporter": mock_exporter_cls,
        "Resource": mock_resource_cls,
        "TracerProvider": mock_provider_cls,
        "BatchSpanProcessor": mock_processor_cls,
    }


class TestInitConfig:
    """Tests that ``init()`` correctly wires endpoint, headers, and insecure to the exporter."""

    def _run_init(self, spark, otel, env=None):
        """Enable telemetry, patch OTel modules, call init, return mocks."""
        tel._enabled = True
        tel._provider = None
        env = env or {}
        with patch.dict("sys.modules", otel["modules"]), patch.dict(os.environ, env):
            tel.init(spark)  # type: ignore[invalid-argument-type]
        return otel

    # -- headers from spark conf -------------------------------------------

    def test_headers_from_spark_conf(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
                "bluegreen.telemetry.headers": "x-otlp-key=secret123",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        otel["OTLPSpanExporter"].assert_called_once()
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["headers"] == {"x-otlp-key": "secret123"}

    def test_headers_multiple_pairs(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
                "bluegreen.telemetry.headers": "x-otlp-key=secret123, x-org-id=myorg",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["headers"] == {
            "x-otlp-key": "secret123",
            "x-org-id": "myorg",
        }

    def test_headers_with_equals_in_value(self):
        """Header values containing '=' (e.g. base64 tokens) are preserved."""
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
                "bluegreen.telemetry.headers": "Authorization=Basic dXNlcjpwYXNz",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["headers"] == {
            "Authorization": "Basic dXNlcjpwYXNz",
        }

    # -- headers from env var ----------------------------------------------

    def test_headers_from_env_var(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
            }
        )
        otel = self._run_init(
            spark,
            _otel_mocks(),
            env={"OTEL_EXPORTER_OTLP_HEADERS": "x-otlp-key=fromenv"},
        )
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["headers"] == {"x-otlp-key": "fromenv"}

    def test_spark_conf_headers_override_env(self):
        """Spark conf headers take precedence over the env var."""
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
                "bluegreen.telemetry.headers": "x-otlp-key=from-spark",
            }
        )
        otel = self._run_init(
            spark,
            _otel_mocks(),
            env={"OTEL_EXPORTER_OTLP_HEADERS": "x-otlp-key=from-env"},
        )
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["headers"] == {"x-otlp-key": "from-spark"}

    # -- no headers --------------------------------------------------------

    def test_no_headers_passes_none(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["headers"] is None

    # -- endpoint and insecure ---------------------------------------------

    def test_endpoint_from_spark_conf(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://otlp.gran.systems:443",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["endpoint"] == "https://otlp.gran.systems:443"

    def test_endpoint_from_env_var(self):
        spark = MockSpark({})
        otel = self._run_init(
            spark,
            _otel_mocks(),
            env={"OTEL_EXPORTER_OTLP_ENDPOINT": "https://env-collector:443"},
        )
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["endpoint"] == "https://env-collector:443"

    def test_insecure_from_spark_conf(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "http://localhost:4317",
                "bluegreen.telemetry.insecure": "true",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["insecure"] is True

    def test_insecure_defaults_false(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        call_kwargs = otel["OTLPSpanExporter"].call_args
        assert call_kwargs.kwargs["insecure"] is False

    def test_service_name_from_spark_conf(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
                "bluegreen.telemetry.service_name": "my-service",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        otel["Resource"].create.assert_called_once_with({"service.name": "my-service"})

    def test_service_name_default(self):
        spark = MockSpark(
            {
                "bluegreen.telemetry.endpoint": "https://collector:443",
            }
        )
        otel = self._run_init(spark, _otel_mocks())
        otel["Resource"].create.assert_called_once_with({"service.name": "bluegreen"})


# ===========================================================================
# get_tracer
# ===========================================================================


class TestGetTracer:
    def test_returns_tracer(self):
        tracer = tel.get_tracer("test")
        assert tracer is not None

    def test_default_name(self):
        tracer = tel.get_tracer()
        assert tracer is not None


# ===========================================================================
# shutdown
# ===========================================================================


class TestShutdown:
    def test_shutdown_with_provider(self):
        mock_provider = MagicMock()
        tel._provider = mock_provider
        tel._enabled = True
        tel.shutdown()
        mock_provider.force_flush.assert_called_once()
        mock_provider.shutdown.assert_called_once()
        assert tel._provider is None
        assert tel._enabled is None

    def test_shutdown_without_provider(self):
        tel._provider = None
        tel.shutdown()  # should not raise

    def test_shutdown_handles_exception(self):
        mock_provider = MagicMock()
        mock_provider.force_flush.side_effect = Exception("flush error")
        tel._provider = mock_provider
        tel._enabled = True
        tel.shutdown()  # should not raise
        assert tel._provider is None

    def test_shutdown_resets_enabled(self):
        tel._enabled = True
        tel._provider = None
        tel.shutdown()
        assert tel._enabled is None
