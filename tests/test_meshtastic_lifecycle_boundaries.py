"""Lifecycle and queue-ownership boundary regressions."""

from __future__ import annotations

import asyncio
import logging
import threading
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from medre.core.contracts.adapter import AdapterContext, AdapterPermanentError
from medre_meshtastic_tests.helpers.async_utils import wait_until
from medre_meshtastic_tests.helpers.delivery_callbacks import make_attempt_provenance
from medre_meshtastic_tests.helpers.meshtastic import (
    make_meshtastic_config,
    make_meshtastic_rendering_result,
)

from medre.adapters.meshtastic.adapter import MeshtasticAdapter
from medre.adapters.meshtastic.lifecycle import NativeLifecycle
from medre.adapters.meshtastic.session import MeshtasticSession
from medre.config.adapters.meshtastic import MeshtasticConfig


@pytest.fixture(autouse=True)
def _allow_injected_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("medre.adapters.meshtastic.session.HAS_MESHTASTIC", True)


def _stub_install(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake tier stubs the SDK install boundary; no pubsub is present."""
    monkeypatch.setattr(MeshtasticSession, "_subscribe_callbacks", lambda _self: None)
    monkeypatch.setattr(MeshtasticSession, "_refresh_node_id", lambda _self: None)


def _make_context(adapter_id: str = "mesh-1", feedback: Any = None) -> AdapterContext:
    async def noop_publish(_event: Any) -> None:
        pass

    return AdapterContext(
        adapter_id=adapter_id,
        publish_inbound=noop_publish,
        logger=logging.getLogger(f"test.{adapter_id}"),
        clock=lambda: datetime.now(timezone.utc),
        shutdown_event=asyncio.Event(),
        report_delivery_feedback=feedback,
    )


def _provenance(event_id: str, adapter_id: str = "mesh-1") -> Any:
    return make_attempt_provenance(
        event_id=event_id,
        target_adapter=adapter_id,
        outbox_id=f"outbox-{event_id}",
        attempt_number=1,
        delivery_plan_id="plan-boundary",
        target_channel="0",
    )


def _guarded_result(
    event_id: str,
    before_native_send: Any,
    *,
    adapter_id: str = "mesh-1",
    text: str = "guarded",
) -> Any:
    base = make_meshtastic_rendering_result(
        event_id=event_id,
        target_adapter=adapter_id,
        payload={"text": text, "channel_index": 0},
        outbox_id=f"outbox-{event_id}",
    )
    return replace(base, before_native_send=before_native_send)


def _queued_result(
    event_id: str,
    *,
    adapter_id: str = "mesh-1",
    text: str = "queued",
) -> Any:
    return make_meshtastic_rendering_result(
        event_id=event_id,
        target_adapter=adapter_id,
        payload={"text": text, "channel_index": 0},
        outbox_id=f"outbox-{event_id}",
    )


def _reconnect_loop_tasks() -> list[asyncio.Task[Any]]:
    return [
        task
        for task in asyncio.all_tasks()
        if "_reconnect_loop" in getattr(task.get_coro(), "__qualname__", "")
    ]


def _connected_client(
    closed: list[int] | None = None, sent: list[str] | None = None
) -> SimpleNamespace:
    connected = threading.Event()
    connected.set()

    def send_text(text: str, channelIndex: int = 0) -> Any:
        if sent is not None:
            sent.append(text)
        return SimpleNamespace(id=1)

    def close() -> None:
        if closed is not None:
            closed.append(threading.get_ident())

    return SimpleNamespace(
        isConnected=connected,
        myInfo=SimpleNamespace(my_node_num=1),
        sendText=send_text,
        close=close,
    )


async def test_notify_during_pending_start_keeps_single_attempt_and_recovery_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A loss notification cannot race the startup attempt into a second dial."""
    entered, release = threading.Event(), threading.Event()
    constructors: list[int] = []
    closed: list[int] = []
    config = MeshtasticConfig(
        adapter_id="radio-start",
        connection_type="tcp",
        host="127.0.0.1",
        sync_timeout_ms=50,
        connect_attempt_timeout_seconds=1.0,
        reconnect_backoff_initial_seconds=0.01,
        reconnect_backoff_max_seconds=0.05,
    )

    def connect(_session: MeshtasticSession, *, cancel_event=None) -> Any:
        constructors.append(len(constructors) + 1)
        if len(constructors) == 1:
            entered.set()
            assert release.wait(3), "startup constructor was never released"
        return _connected_client(closed)

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    adapter = MeshtasticAdapter(config)
    ctx = _make_context("radio-start")
    try:
        starting = asyncio.create_task(adapter.start(ctx))
        assert await asyncio.to_thread(entered.wait, 2)
        session = adapter._session
        assert session is not None
        session.notify_connection_lost()
        await asyncio.wait_for(starting, 2)
        assert session.reconnecting
        assert session._startup_connect_task is not None
        assert len(_reconnect_loop_tasks()) == 1
        session.notify_connection_lost()
        assert len(_reconnect_loop_tasks()) == 1
        release.set()
        assert await wait_until(lambda: session.connected, timeout=2)
        assert constructors == [1]
        assert session.diagnostics().reconnect_total_attempts == 0
        assert await wait_until(lambda: not _reconnect_loop_tasks(), timeout=1)
    finally:
        release.set()
        await adapter.stop(timeout=1.0)
    assert len(closed) == 1 and closed[0] != threading.get_ident()


async def test_native_construction_overlap_is_rejected_without_orphaning_client() -> (
    None
):
    """A second construction cannot replace the active publication owner."""
    lifecycle = NativeLifecycle("overlap", logging.getLogger("test.overlap"))
    entered, release = threading.Event(), threading.Event()
    closed: list[int] = []

    def factory() -> Any:
        entered.set()
        assert release.wait(2)
        return SimpleNamespace(close=lambda: closed.append(threading.get_ident()))

    try:
        first = asyncio.create_task(lifecycle.construct(factory))
        assert await asyncio.to_thread(entered.wait, 1)
        with pytest.raises(RuntimeError, match="already in progress"):
            await lifecycle.construct(lambda: SimpleNamespace())
        release.set()
        client = await asyncio.wait_for(first, 1)
        assert closed == []
        lifecycle.dispose(client, "test")
        assert lifecycle.retirement is not None
        await asyncio.wait_for(asyncio.wrap_future(lifecycle.retirement), timeout=1)
        assert len(closed) == 1
    finally:
        release.set()
        lifecycle.shutdown()


async def test_stale_drain_cleanup_is_isolated_after_restart(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Deferred cancellation cleanup from an old drain cannot touch new work."""
    config = make_meshtastic_config(
        adapter_id="mesh-stale",
        connection_type="tcp",
        host="127.0.0.1",
        sync_timeout_ms=100,
        startup_packet_drain_seconds=0.0,
        message_delay_seconds=0.0,
    )
    closed: list[int] = []
    sent: list[str] = []

    def connect(_session: MeshtasticSession, *, cancel_event=None) -> Any:
        return _connected_client(closed, sent)

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    feedback: list[tuple[str, str]] = []

    async def report(record: Any) -> None:
        feedback.append((str(record.outcome), str(record.attempt_provenance.event_id)))

    ctx = _make_context("mesh-stale", report)
    adapter = MeshtasticAdapter(config)
    await adapter.start(ctx)
    old_drain = adapter._drain_task
    assert old_drain is not None
    old_epoch = adapter._drain_epoch
    grant_entered = asyncio.Event()
    grant_cancelled = asyncio.Event()
    release_grant = asyncio.Event()

    async def blocked_grant() -> None:
        grant_entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            grant_cancelled.set()
            await release_grant.wait()
            raise

    old_guarded = asyncio.create_task(
        adapter.deliver(
            _guarded_result("evt-old-guarded", blocked_grant, adapter_id="mesh-stale")
        )
    )
    stopping: asyncio.Task[None] | None = None
    new_guarded: asyncio.Task[Any] | None = None
    drain_block = asyncio.Event()
    try:
        await asyncio.wait_for(grant_entered.wait(), 2)
        await adapter.deliver(
            _queued_result(
                "evt-old-remaining",
                adapter_id="mesh-stale",
                text="old remaining",
            )
        )
        assert adapter._queue.pending_count == 1
        stopping = asyncio.create_task(adapter.stop(timeout=0.05))
        await asyncio.wait_for(grant_cancelled.wait(), 2)
        await asyncio.wait_for(stopping, 2)
        with pytest.raises(AdapterPermanentError):
            await asyncio.wait_for(old_guarded, 1)

        await adapter.start(ctx)
        new_epoch = adapter._drain_epoch
        assert new_epoch != old_epoch

        async def paused_send_one(*_args: Any, **_kwargs: Any) -> None:
            await drain_block.wait()
            return None

        monkeypatch.setattr(adapter, "send_one", paused_send_one)
        await adapter.deliver(
            _queued_result(
                "evt-new-remaining",
                adapter_id="mesh-stale",
                text="new remaining",
            )
        )
        new_guarded = asyncio.create_task(
            adapter.deliver(
                _guarded_result(
                    "evt-new-guarded",
                    AsyncMock(),
                    adapter_id="mesh-stale",
                    text="new guarded",
                )
            )
        )
        assert await wait_until(lambda: len(adapter._guarded_sends) == 1, timeout=1)
        assert adapter._queue.pending_count == 3

        release_grant.set()
        assert await wait_until(old_drain.done, timeout=2)
        assert await wait_until(
            lambda: feedback == [("abandoned", "evt-old-remaining")], timeout=2
        )
        assert adapter._queue.pending_count == 2
        assert [item["event_id"] for item in adapter._queue._queue] == [
            "evt-new-remaining",
            "evt-new-guarded",
        ]
        assert not new_guarded.done()
        assert len(adapter._guarded_sends) == 1
    finally:
        release_grant.set()
        drain_block.set()
        if stopping is not None and not stopping.done():
            stopping.cancel()
        if not old_drain.done():
            old_drain.cancel()
        await asyncio.gather(old_drain, return_exceptions=True)
        try:
            await adapter.stop(timeout=0.2)
        except Exception:
            pass
        await asyncio.gather(old_guarded, return_exceptions=True)
        if new_guarded is not None:
            await asyncio.gather(new_guarded, return_exceptions=True)


async def test_repeated_cancellation_still_reports_abandoned_remaining_items() -> None:
    """Snapshotted remaining work is reported even if feedback wait is cancelled."""
    adapter = MeshtasticAdapter(make_meshtastic_config(connection_type="fake"))
    started = asyncio.Event()
    release = asyncio.Event()
    records: list[tuple[str, str]] = []

    async def feedback(record: Any) -> None:
        records.append((str(record.outcome), str(record.attempt_provenance.event_id)))
        if record.outcome == "cancelled":
            started.set()
            await release.wait()

    adapter.ctx = _make_context("mesh-1", feedback)
    adapter._queue._last_cancelled_item = {
        "event_id": "evt-cancelled",
        "outbox_id": "outbox-evt-cancelled",
        "delivery_plan_id": "plan-boundary",
        "attempt_number": 1,
        "payload": {"text": "cancelled"},
        "channel_index": 0,
        "attempt_provenance": _provenance("evt-cancelled"),
    }
    await adapter._queue.enqueue(
        {"text": "remaining"},
        0,
        event_id="evt-remaining",
        outbox_id="outbox-evt-remaining",
        delivery_plan_id="plan-boundary",
        attempt_number=1,
        attempt_provenance=_provenance("evt-remaining"),
    )
    try:
        reporting = asyncio.create_task(adapter._report_cancelled_and_drain())
        await asyncio.wait_for(started.wait(), 1)
        assert adapter._queue.pending_count == 0
        reporting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reporting
        release.set()
        assert await wait_until(
            lambda: records
            == [("cancelled", "evt-cancelled"), ("abandoned", "evt-remaining")],
            timeout=2,
        )
        assert await wait_until(lambda: not adapter._background_tasks, timeout=1)
    finally:
        release.set()


async def test_timed_out_stop_warns_after_recent_retirement_barrier_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Shutdown reports unresolved retirement even inside the barrier throttle."""
    session = MeshtasticSession(
        MeshtasticConfig(
            adapter_id="radio-warn",
            connection_type="tcp",
            host="127.0.0.1",
            sync_timeout_ms=1,
            connect_attempt_timeout_seconds=0.01,
        ),
        adapter_id="radio-warn",
        platform="meshtastic",
    )
    close_entered, release = threading.Event(), threading.Event()

    def blocked_close() -> None:
        close_entered.set()
        assert release.wait(2)

    session._started = True
    session._loop = asyncio.get_running_loop()
    session._lifecycle.dispose(
        SimpleNamespace(isConnected=threading.Event(), close=blocked_close), "old"
    )
    barrier: asyncio.Task[None] | None = None
    try:
        assert await asyncio.to_thread(close_entered.wait, 1)
        with caplog.at_level(logging.WARNING, logger=session._logger.name):
            barrier = asyncio.create_task(session._await_retirement_barrier())
            assert await wait_until(
                lambda: any(
                    "native retirement unresolved" in record.getMessage()
                    for record in caplog.records
                ),
                timeout=1,
            )
            barrier.cancel()
            with pytest.raises(asyncio.CancelledError):
                await barrier
            before = sum(
                "native retirement unresolved" in record.getMessage()
                for record in caplog.records
            )
            await session.stop(timeout=0.02)
            after = sum(
                "native retirement unresolved" in record.getMessage()
                for record in caplog.records
            )
            assert after == before + 1
    finally:
        if barrier is not None and not barrier.done():
            barrier.cancel()
            await asyncio.gather(barrier, return_exceptions=True)
        release.set()
        await wait_until(lambda: session.retirement is None, timeout=1)
