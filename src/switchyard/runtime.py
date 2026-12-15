"""Shared startup for the background services (relay, worker, dispatcher)."""

from __future__ import annotations

import asyncio
import signal

from prometheus_client import start_http_server

from .config import Settings
from .log import get_logger, setup_logging
from .telemetry import setup_tracing

log = get_logger(__name__)


def bootstrap(settings: Settings, service: str, metrics_port: int | None = None) -> None:
    setup_logging(settings.log_level)
    setup_tracing(f"{settings.service_name}-{service}", settings.otel_endpoint)
    port = metrics_port if metrics_port is not None else settings.metrics_port
    if port:
        start_http_server(port)
        log.info("metrics server listening", extra={"fields": {"service": service, "port": port}})


def stop_event() -> asyncio.Event:
    """An event set on SIGTERM/SIGINT, so services drain in-flight work before exiting.

    Kubernetes sends SIGTERM and waits terminationGracePeriodSeconds before SIGKILL.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # pragma: no cover - Windows
            pass
    return stop
