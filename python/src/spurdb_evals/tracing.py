# Copyright 2026 Onehouse, Inc.
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
import logging
from typing import Any, Mapping

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.trace import Span, Status, StatusCode

META = "trace.observation.metadata."
INPUT = "trace.observation.input"
OUTPUT = "trace.observation.output"

log = logging.getLogger("spurdb_evals")


def as_json(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, allow_nan=False)
    except (TypeError, ValueError):
        return repr(value)


def dataset_attributes(ctx: Any) -> dict[str, Any]:
    return {
        META + "dataset.id": ctx.dataset_id,
        META + "dataset.version_id": str(ctx.dataset_version),
        META + "dataset.item.id": ctx.item_id,
        META + "dataset.item.revision_id": ctx.item_revision_id,
        META + "dataset.run_id": ctx.run_id,
        META + "dataset.result_id": ctx.result_id,
        META + "dataset.attempt": ctx.attempt,
    }


class Tracing:
    def __init__(self, provider: Any = None) -> None:
        # Read at run time, so a provider installed after import is used.
        self.provider = provider if provider is not None else trace.get_tracer_provider()
        self.tracer = self.provider.get_tracer("spurdb_evals")
        self._warned = False

    def start(self, name: str, attributes: dict[str, Any]) -> Span:
        # An empty parent context: a caller's ambient span must not adopt the attempt, nor two attempts share a trace.
        return self.tracer.start_span(name, context=Context(), attributes=attributes)

    def ids(self, span: Span) -> dict[str, str]:
        sc = span.get_span_context()
        if not sc.is_valid:
            if not self._warned:
                self._warned = True
                log.warning("no tracer provider is configured; results and scores are written without trace_id/span_id")
            return {}
        return {"trace_id": format(sc.trace_id, "032x"), "span_id": format(sc.span_id, "016x")}

    @staticmethod
    def fail(span: Span, e: BaseException) -> None:
        span.record_exception(e)
        span.set_status(Status(StatusCode.ERROR, f"{type(e).__name__}: {e}"))

    def flush(self) -> bool:
        flush = getattr(self.provider, "force_flush", None)
        return True if flush is None else bool(flush())


def setup_tracing(
    endpoint: str,
    headers: Mapping[str, str] | None = None,
    service_name: str = "spurdb-evals",
    set_global: bool = False,
) -> Any:
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service_name}))
    exporter = OTLPSpanExporter(endpoint=endpoint.rstrip("/") + "/v1/traces", headers=dict(headers or {}))
    provider.add_span_processor(BatchSpanProcessor(exporter))
    if set_global:
        trace.set_tracer_provider(provider)
    return provider
