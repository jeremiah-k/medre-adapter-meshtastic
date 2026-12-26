"""Lifecycle race regressions for queue drain, stop cancellation, and retirement."""

from __future__ import annotations

import asyncio
import logging
import threading
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from medre.core.contracts.adapter import AdapterContext
from medre.core.events import DeliveryAttemptProvenance
from medre_meshtastic_tests.helpers.async_utils import wait_until
from medre_meshtastic_tests.helpers.delivery_callbacks import make_attempt_provenance
from medre_meshtastic_tests.helpers.meshtastic import make_meshtastic_config

from medre.adapters.meshtastic.adapter import MeshtasticAdapter
from medre.adapters.meshtastic.session import MeshtasticSession
from medre.config.adapters.meshtastic import MeshtasticConfig


@pytest.fixture(autouse=True)
def _allow_injected_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake tier injects the SDK boundary, not a real native installation."""
    monkeypatch.setattr("medre.adapters.meshtastic.session.HAS_MESHTASTIC", True)


def _stub_install(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(MeshtasticSession, "_subscribe_callbacks", lambda _self: None)
    monkeypatch.setattr(MeshtasticSession, "_refresh_node_id", lambda _self: None)


def _tcp_config() -> MeshtasticConfig:
    return make_meshtastic_config(
        adapter_id="mesh-1",
        connection_type="tcp",
        host="127.0.0.1",
        sync_timeout_ms=100,
    )


def _make_ctx(report_delivery_feedback: Any = None) -> AdapterContext:
    async def noop_publish(_event: Any) -> None:
        pass

    return AdapterContext(
        adapter_id="mesh-1",
        publish_inbound=noop_publish,
        logger=logging.getLogger("test.mesh-1"),
        clock=lambda: datetime.now(timezone.utc),
        shutdown_event=asyncio.Event(),
        report_delivery_feedback=report_delivery_feedback,
    )


def _provenance(event_id: str) -> DeliveryAttemptProvenance:
    return make_attempt_provenance(
        event_id=event_id,
        target_adapter="mesh-1",
        outbox_id=f"outbox-{event_id}",
        attempt_number=1,
        delivery_plan_id="plan-race",
        target_channel="0",
    )


async def test_timed_out_stop_drain_preserves_restarted_session_queue(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A detached shutdown drain cannot remove deliveries queued after restart."""
    adapter = MeshtasticAdapter(make_meshtastic_config(connection_type="fake"))
    feedback_started = asyncio.Event()
    release_feedback = asyncio.Event()
    feedback: list[tuple[str, str]] = []

    async def report(record: Any) -> None:
        feedback.append((str(record.outcome), str(record.attempt_provenance.event_id)))
        if record.outcome == "cancelled":
            feedback_started.set()
            await release_feedback.wait()

    cancelled_item = {
        "event_id": "evt-cancelled",
        "outbox_id": "outbox-evt-cancelled",
        "delivery_plan_id": "plan-race",
        "attempt_number": 1,
        "payload": {"text": "cancelled in flight"},
        "channel_index": 0,
        "attempt_provenance": _provenance("evt-cancelled"),
    }
    in_flight = asyncio.Event()
    send_calls = 0

    async def controlled_send_one() -> None:
        nonlocal send_calls
        send_calls += 1
        if send_calls == 1:
            adapter._queue._last_cancelled_item = cancelled_item
            in_flight.set()
            await asyncio.Event().wait()
        return None

    monkeypatch.setattr(adapter, "send_one", controlled_send_one)
    ctx = _make_ctx(report)
    old_drain: asyncio.Task[Any] | None = None
    try:
        await adapter._queue.enqueue(
            {"text": "old remaining"},
            0,
            event_id="evt-old-remaining",
            outbox_id="outbox-evt-old-remaining",
            delivery_plan_id="plan-race",
            attempt_number=1,
            attempt_provenance=_provenance("evt-old-remaining"),
        )
        await adapter.start(ctx)
        async with asyncio.timeout(1):
            await in_flight.wait()
        old_drain = adapter._drain_task
        assert old_drain is not None

        await adapter.stop(timeout=0.05)
        async with asyncio.timeout(1):
            await feedback_started.wait()

        await adapter.start(ctx)
        await adapter._queue.enqueue(
            {"text": "new after restart"},
            0,
            event_id="evt-new",
            outbox_id="outbox-evt-new",
            delivery_plan_id="plan-race",
            attempt_number=1,
            attempt_provenance=_provenance("evt-new"),
        )
        assert adapter._queue.pending_count == 1

        release_feedback.set()
        done, _pending = await asyncio.wait((old_drain,), timeout=1)
        assert old_drain in done
        assert adapter._queue.pending_count == 1
        assert feedback == [
            ("cancelled", "evt-cancelled"),
            ("abandoned", "evt-old-remaining"),
        ]
    finally:
        release_feedback.set()
        if old_drain is not None and not old_drain.done():
            await asyncio.wait((old_drain,), timeout=1)
        await adapter.stop(timeout=0.2)


async def test_stop_cancellation_during_drain_wait_drains_background_tasks(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    """Cancelling stop during the drain-task wait drains tracked work first."""
    closed = threading.Event()
    connected = threading.Event()
    connected.set()
    native = SimpleNamespace(isConnected=connected, close=closed.set)
    monkeypatch.setattr(MeshtasticSession, "_create_client", lambda _: native)
    _stub_install(monkeypatch)
    adapter = MeshtasticAdapter(_tcp_config())
    ctx = make_adapter_context("mesh-1")
    await adapter.start(ctx)

    original_drain = adapter._drain_task
    assert original_drain is not None
    original_drain.cancel()
    await asyncio.wait((original_drain,), timeout=1)

    drain_cancelled = asyncio.Event()

    async def stubborn_drain() -> None:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            drain_cancelled.set()
            await asyncio.Event().wait()

    stubborn = asyncio.create_task(stubborn_drain())
    adapter._drain_task = stubborn
    background_cancelled = asyncio.Event()

    async def tracked_background() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            background_cancelled.set()

    background = asyncio.create_task(tracked_background())
    adapter._background_tasks.add(background)

    events: list[str] = []
    drain_background = adapter._drain_background_tasks
    session = adapter._session
    assert session is not None
    original_session_stop = MeshtasticSession.stop

    async def record_drain(timeout: float = 5.0) -> None:
        events.append("drain-start")
        await drain_background(timeout)
        events.append("drain-end")

    async def record_session_stop(
        self: MeshtasticSession, timeout: float = 5.0
    ) -> None:
        if self is session:
            events.append("session-stop")
        await original_session_stop(self, timeout=timeout)

    monkeypatch.setattr(adapter, "_drain_background_tasks", record_drain)
    monkeypatch.setattr(MeshtasticSession, "stop", record_session_stop)
    stopping = asyncio.create_task(adapter.stop(timeout=0.1))
    try:
        async with asyncio.timeout(1):
            await drain_cancelled.wait()
        stopping.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stopping
        assert events == ["drain-start", "drain-end", "session-stop"]
        assert background not in adapter._background_tasks
        assert await asyncio.to_thread(closed.wait, 1)
        assert adapter._session is None
        assert await wait_until(background.done, timeout=1)
        assert background_cancelled.is_set()
        assert background.cancelled()
    finally:
        if not stopping.done():
            stopping.cancel()
        stubborn.cancel()
        background.cancel()
        await asyncio.wait((stopping, stubborn, background), timeout=1)
        if adapter._session is not None:
            await adapter._session.stop(timeout=0.2)


async def test_adapter_retirement_exposes_pending_session_close(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    """The retirement property exposes an active session's pending close."""
    close_entered, close_released = threading.Event(), threading.Event()

    def close(*_args: object, **_kwargs: object) -> None:
        close_entered.set()
        assert close_released.wait(2), "blocked close was never released"

    connected = threading.Event()
    connected.set()
    native = SimpleNamespace(isConnected=connected, close=close)
    monkeypatch.setattr(MeshtasticSession, "_create_client", lambda _: native)
    _stub_install(monkeypatch)
    adapter = MeshtasticAdapter(_tcp_config())
    ctx = make_adapter_context("mesh-1")
    try:
        await adapter.start(ctx)
        assert adapter.retirement is None
        session = adapter._session
        assert session is not None
        await session.stop(timeout=0.05)
        assert await asyncio.to_thread(close_entered.wait, 1)
        pending = session.retirement
        assert pending is not None and not pending.done()
        assert adapter.retirement is pending
        close_released.set()
        assert await wait_until(pending.done, timeout=1)
        assert adapter.retirement is None
    finally:
        close_released.set()
        await adapter.stop(timeout=0.2)


async def test_adapter_retirement_exposes_retained_close_until_complete(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    """A timed-out stop retains its pending close on the adapter retirement fence."""
    close_entered, close_released, close_finished = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )

    def close() -> None:
        close_entered.set()
        assert close_released.wait(2), "blocked close was never released"
        close_finished.set()

    connected = threading.Event()
    connected.set()
    native = SimpleNamespace(isConnected=connected, close=close)
    monkeypatch.setattr(MeshtasticSession, "_create_client", lambda _: native)
    _stub_install(monkeypatch)
    adapter = MeshtasticAdapter(_tcp_config())
    ctx = make_adapter_context("mesh-1")
    try:
        await adapter.start(ctx)
        session = adapter._session
        assert session is not None
        await adapter.stop(timeout=0.05)
        assert await asyncio.to_thread(close_entered.wait, 1)
        assert adapter._session is None
        pending = session.retirement
        assert pending is not None and not pending.done()
        assert adapter.retirement is pending
        close_released.set()
        assert await asyncio.to_thread(close_finished.wait, 1)
        assert await wait_until(pending.done, timeout=1)
        assert adapter.retirement is None
    finally:
        close_released.set()
        await adapter.stop(timeout=0.2)
