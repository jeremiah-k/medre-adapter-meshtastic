"""Native construction ownership, recovery, and ordinary send failures."""

from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace
from typing import Callable

import pytest
from medre_meshtastic_tests.helpers.async_utils import wait_until

from medre.adapters.meshtastic.adapter import MeshtasticAdapter
from medre.adapters.meshtastic.errors import (
    MeshtasticConnectionError,
    MeshtasticSendError,
)
from medre.adapters.meshtastic.session import MeshtasticSession
from medre.config.adapters.meshtastic import MeshtasticConfig


def _tcp_config(**overrides: object) -> MeshtasticConfig:
    values: dict[str, object] = {
        "adapter_id": "ble-lifecycle",
        "connection_type": "tcp",
        "host": "127.0.0.1",
        "reconnect_backoff_initial_seconds": 1.0,
        "reconnect_backoff_max_seconds": 4.0,
    }
    values.update(overrides)
    return MeshtasticConfig(**values).validate()  # type: ignore[arg-type]


def _session(
    config: MeshtasticConfig | None = None,
    **config_overrides: object,
) -> MeshtasticSession:
    return MeshtasticSession(
        config or _tcp_config(**config_overrides),
        adapter_id="ble-lifecycle",
        platform="meshtastic",
    )


@pytest.fixture(autouse=True)
def _allow_injected_transport(monkeypatch: pytest.MonkeyPatch) -> None:
    """The fake tier injects the SDK boundary, not a real native installation."""
    monkeypatch.setattr("medre.adapters.meshtastic.session.HAS_MESHTASTIC", True)


def _stub_install(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(MeshtasticSession, "_subscribe_callbacks", lambda _self: None)
    monkeypatch.setattr(MeshtasticSession, "_refresh_node_id", lambda _self: None)


_NO_TIMEOUT = object()


# ---------------------------------------------------------------------------
# Attempt watchdog
# ---------------------------------------------------------------------------


async def test_sdk_timeout_is_not_a_watchdog_or_startup_observation_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def timeout(_session):
        raise TimeoutError("native phase expired")

    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", timeout)
    session = _session()
    try:
        await session.start()
        assert session.reconnecting
        assert session.diagnostics().last_error == "native phase expired"
        assert session.diagnostics().last_connect_attempt_duration_ms is not None
    finally:
        await session.stop()


async def test_watchdog_bounds_constructor_that_ignores_cancellation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A blocked native constructor ends at the attempt watchdog with a
    translated retryable failure; the late client is disposed on the worker."""
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    closed_by: list[int] = []

    def connect(_self, *, cancel_event=None):
        entered.set()
        assert release.wait(5), "watchdog never fenced the constructor"
        return SimpleNamespace(
            isConnected=threading.Event(),
            close=lambda: (closed_by.append(threading.get_ident()), closed.set()),
        )

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    session = _session(sync_timeout_ms=100, connect_attempt_timeout_seconds=0.2)
    try:
        attempt = asyncio.create_task(session._create_client_timed())
        assert await asyncio.to_thread(entered.wait, 2)
        with pytest.raises(MeshtasticConnectionError) as excinfo:
            await attempt
        assert not isinstance(excinfo.value, TimeoutError)
        assert not attempt.cancelled()
        assert session.diagnostics().last_connect_attempt_duration_ms >= 190.0
        release.set()
        assert await wait_until(closed.is_set, timeout=2)
        assert closed_by and closed_by[0] != threading.get_ident()
        assert session.client is None
    finally:
        release.set()
        await session.stop(timeout=0.2)


async def test_startup_timeout_then_watchdog_expiry_keeps_single_attempt(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The startup budget expires without cancelling the attempt; the attempt's
    own watchdog ends it later and recovery launches one fresh constructor."""
    gate = threading.Event()
    constructor_calls = 0

    def connect(_self, *, cancel_event=None):
        nonlocal constructor_calls
        constructor_calls += 1
        if constructor_calls == 1:
            assert gate.wait(5)
            assert cancel_event.is_set()
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", lambda _s, _a: 0.0)
    session = _session(sync_timeout_ms=50, connect_attempt_timeout_seconds=0.3)
    try:
        await session.start()
        assert session.reconnecting and not session.connected
        assert constructor_calls == 1
        assert await wait_until(
            lambda: "watchdog" in (session.diagnostics().last_error or ""), timeout=2
        )
        assert constructor_calls == 1
        assert session.diagnostics().reconnect_total_attempts == 0
        gate.set()
        assert await wait_until(lambda: session.connected, timeout=2)
        assert constructor_calls == 2
        assert session.diagnostics().reconnect_total_attempts == 1
    finally:
        gate.set()
        await session.stop()


# ---------------------------------------------------------------------------
# Publication / cancellation races and retirement
# ---------------------------------------------------------------------------


async def test_cancellation_before_publication_disposes_once_on_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancelling a blocked attempt makes the worker dispose its own late client."""
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    closed_by: list[int] = []

    def connect(_self, *, cancel_event=None):
        entered.set()
        assert release.wait(5)
        return SimpleNamespace(
            isConnected=threading.Event(),
            close=lambda: (closed_by.append(threading.get_ident()), closed.set()),
        )

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    session = _session()
    try:
        attempt = asyncio.create_task(session._create_client_timed())
        assert await asyncio.to_thread(entered.wait, 2)
        attempt.cancel()
        with pytest.raises(asyncio.CancelledError):
            await attempt
        release.set()
        assert await wait_until(closed.is_set, timeout=2)
        assert len(closed_by) == 1
        assert closed_by[0] != threading.get_ident()
    finally:
        release.set()
        await session.stop(timeout=0.2)


async def test_cancel_after_native_publication_still_closes_once_off_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation between worker completion and wrapper resumption owns the result."""
    closed_by = []
    native = SimpleNamespace(close=lambda: closed_by.append(threading.get_ident()))
    monkeypatch.setattr(MeshtasticSession, "_create_client", lambda _session: native)
    session = _session()
    original_wait = asyncio.wait

    async def cancel_on_resume(*args, **kwargs):
        done, pending = await original_wait(*args, **kwargs)
        if asyncio.current_task() is owner and done:
            raise asyncio.CancelledError
        return done, pending

    monkeypatch.setattr(asyncio, "wait", cancel_on_resume)
    owner = asyncio.create_task(session._create_client_offloop())
    try:
        with pytest.raises(asyncio.CancelledError):
            await owner
        assert await wait_until(lambda: bool(closed_by), timeout=1)
    finally:
        await session.stop(timeout=0.2)
    assert len(closed_by) == 1 and closed_by[0] != threading.get_ident()


async def test_completed_before_cancel_result_is_claimed_and_disposed_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Cancellation racing a finished constructor claims and disposes exactly once."""
    closed_by: list[int] = []
    connected = threading.Event()
    connected.set()
    native = SimpleNamespace(
        isConnected=connected,
        close=lambda: closed_by.append(threading.get_ident()),
    )
    session = _session()

    async def complete_and_cancel(_self):
        starting.cancel()
        return native

    monkeypatch.setattr(
        MeshtasticSession, "_create_client_offloop", complete_and_cancel
    )
    starting = asyncio.create_task(session.start())
    with pytest.raises(asyncio.CancelledError):
        await starting
    assert await wait_until(lambda: len(closed_by) == 1, timeout=2)
    await asyncio.sleep(0)
    assert len(closed_by) == 1
    assert closed_by[0] != threading.get_ident()
    assert session.client is None
    await session.stop(timeout=0.2)


async def test_reconnect_loop_holds_until_native_retirement_settles(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """No constructor launch and no attempt increment while a previous
    attempt's native retirement is unresolved; a throttled warning explains it."""
    import logging

    entered, release = threading.Event(), threading.Event()

    def connect(_self, *, cancel_event=None):
        if entered.is_set():
            return SimpleNamespace(close=lambda: None)
        entered.set()
        assert release.wait(5), "retired constructor was never released"
        raise MeshtasticConnectionError("radio vanished")

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", lambda _s, _a: 0.0)
    session = _session(sync_timeout_ms=100, connect_attempt_timeout_seconds=0.2)
    session._started = True
    session._loop = asyncio.get_running_loop()
    try:
        attempt = asyncio.create_task(session._create_client_timed())
        assert await asyncio.to_thread(entered.wait, 2)
        attempt.cancel()
        with pytest.raises(asyncio.CancelledError):
            await attempt
        with caplog.at_level(logging.WARNING, logger=session._logger.name):
            session._start_reconnect_task()
            assert await wait_until(
                lambda: any(
                    "retirement" in record.getMessage().lower()
                    for record in caplog.records
                ),
                timeout=2,
            )
            assert session.reconnect_attempts == 0
            assert session.diagnostics().reconnect_total_attempts == 0
            release.set()
            assert await wait_until(lambda: session.connected, timeout=2)
            assert session.diagnostics().reconnect_total_attempts == 1
    finally:
        release.set()
        await session.stop(timeout=0.2)


# ---------------------------------------------------------------------------
# Stop budget, executor fencing, adapter restart fence
# ---------------------------------------------------------------------------


async def test_stop_bounds_a_blocked_close_and_keeps_the_loop_responsive(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """stop() runs the close off-loop, stays within its budget, and the
    event loop keeps servicing callbacks while the close is blocked."""
    close_entered, close_released, close_finished = (
        threading.Event(),
        threading.Event(),
        threading.Event(),
    )
    close_timeouts: list[object] = []
    close_threads: list[int] = []

    class BlockedCloseClient:
        def __init__(self) -> None:
            self.isConnected = threading.Event()
            self.isConnected.set()

        def close(self, *, timeout: object = _NO_TIMEOUT) -> None:
            close_timeouts.append(timeout)
            close_threads.append(threading.get_ident())
            close_entered.set()
            assert close_released.wait(5), "blocked close was never released"
            close_finished.set()

    session = _session()
    session._started = True
    loop = asyncio.get_running_loop()
    session._loop = loop
    session._activate_client(BlockedCloseClient())

    started_at = loop.time()
    stop_task = asyncio.create_task(session.stop(timeout=0.1))
    try:
        assert await asyncio.to_thread(close_entered.wait, 2)
        async with asyncio.timeout(1):
            await stop_task
        elapsed = loop.time() - started_at
        # 0.1 s budget plus 0.4 s scheduling tolerance; larger waits fail.
        assert elapsed < 0.5
        assert not close_finished.is_set()
        pending = session.retirement
        assert pending is not None and not pending.done()
        assert close_timeouts == [_NO_TIMEOUT]
        assert close_threads and close_threads[0] != threading.get_ident()
    finally:
        close_released.set()
        await stop_task
    assert await asyncio.to_thread(close_finished.wait, 2)
    assert await wait_until(lambda: session.retirement is None, timeout=2)


async def test_stop_before_first_supervisor_step_fences_submissions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stopping before the reconnect supervisor runs still fences the lifecycle
    executor and disposes the late client."""
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    connected = threading.Event()
    connected.set()

    def connect(_self, *, cancel_event=None):
        entered.set()
        assert release.wait(5)
        return SimpleNamespace(
            isConnected=connected,
            close=closed.set,
            myInfo=SimpleNamespace(my_node_num=1),
        )

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    session = _session(sync_timeout_ms=60_000)
    starting = asyncio.create_task(session.start())
    assert await asyncio.to_thread(entered.wait, 2)
    await session.stop(timeout=0.2)
    assert session.retirement is not None
    release.set()
    assert await wait_until(closed.is_set, timeout=2)
    with pytest.raises(asyncio.CancelledError):
        await starting
    assert session.client is None


async def test_stop_contains_a_raising_close(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A native close() that raises cannot break shutdown and stays visible."""
    import logging

    class ExplodingCloseClient:
        def __init__(self) -> None:
            self.isConnected = threading.Event()
            self.isConnected.set()

        def close(self) -> None:
            raise RuntimeError("native close refused")

    session = _session()
    session._started = True
    session._loop = asyncio.get_running_loop()
    session._activate_client(ExplodingCloseClient())
    with caplog.at_level(logging.WARNING):
        await session.stop(timeout=1.0)
    assert any(
        "close" in record.getMessage().lower() for record in caplog.records
    ), "a failing native close was silently dropped"
    assert session.client is None


async def test_restarting_the_same_session_opens_a_fresh_native_client(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed = []
    clients = [SimpleNamespace(close=lambda i=i: closed.append(i)) for i in range(2)]
    monkeypatch.setattr(
        MeshtasticSession, "_create_client", lambda _: clients[len(closed)]
    )
    _stub_install(monkeypatch)
    session = _session()
    for client in clients:
        try:
            await session.start()
            assert session.client is client and session.connected
        finally:
            await session.stop()
    assert closed == [0, 1]


async def test_adapter_stop_during_startup_cannot_leave_a_live_owner(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()

    def connect(_self, *, cancel_event):
        entered.set()
        assert release.wait(2)
        return SimpleNamespace(close=closed.set)

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    adapter = MeshtasticAdapter(_tcp_config())
    starting = asyncio.create_task(adapter.start(make_adapter_context("ble-lifecycle")))
    try:
        assert await asyncio.to_thread(entered.wait, 1)
        await adapter.stop(timeout=0.01)
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await starting
        assert await asyncio.to_thread(closed.wait, 1)
        assert adapter._session is None
    finally:
        release.set()
        await adapter.stop()


async def test_cancelled_adapter_drain_still_fences_its_native_session(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    draining, closed = asyncio.Event(), threading.Event()

    async def drain(_self, timeout):
        draining.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(MeshtasticAdapter, "_drain_background_tasks", drain)
    monkeypatch.setattr(
        MeshtasticSession, "_create_client", lambda _: SimpleNamespace(close=closed.set)
    )
    _stub_install(monkeypatch)
    adapter = MeshtasticAdapter(_tcp_config())
    await adapter.start(make_adapter_context("ble-lifecycle"))
    stopping = asyncio.create_task(adapter.stop())
    try:
        async with asyncio.timeout(1):
            await draining.wait()
        stopping.cancel()
        with pytest.raises(asyncio.CancelledError):
            await stopping
        assert await asyncio.to_thread(closed.wait, 1)
        assert adapter._session is None
    finally:
        if adapter._session is not None:
            await adapter._session.stop()


async def test_restart_after_stop_waits_for_blocked_native_close(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    """A stop deadline cannot give another pool permission to dial the same radio."""
    entered, release = threading.Event(), threading.Event()
    constructors = []
    close_timeouts: list[object] = []

    def blocked_close(*, timeout: object = _NO_TIMEOUT) -> None:
        close_timeouts.append(timeout)
        entered.set()
        assert release.wait(3)

    def connect(_session):
        constructors.append(len(constructors) + 1)
        return SimpleNamespace(close=blocked_close if len(constructors) == 1 else None)

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    adapter = MeshtasticAdapter(_tcp_config(sync_timeout_ms=50))
    ctx = make_adapter_context("ble-lifecycle")
    try:
        await adapter.start(ctx)
        await adapter.stop(timeout=0.05)
        assert await asyncio.to_thread(entered.wait, 1)
        assert close_timeouts == [_NO_TIMEOUT]
        retained = adapter.retirement
        assert retained is not None and not retained.done()
        async with asyncio.timeout(1):
            await adapter.start(ctx)
        assert constructors == [1]
        assert adapter._session.reconnecting and not adapter._session.connected
        diagnostic = adapter.diagnostics()["session"]
        assert diagnostic["last_connect_attempt_duration_ms"] is None
        assert adapter.retirement is retained
        release.set()
        assert await wait_until(lambda: adapter._session.connected, timeout=1)
        assert constructors == [1, 2]
        assert await wait_until(lambda: adapter.retirement is None, timeout=1)
    finally:
        release.set()
        await adapter.stop()


async def test_stop_during_second_loss_does_not_close_previous_result_twice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A completed reconnect has transferred ownership out of the attempt."""
    closed: list[tuple[int, object]] = []
    close_entered, release = threading.Event(), threading.Event()

    def close(*, timeout: object = _NO_TIMEOUT) -> None:
        closed.append((threading.get_ident(), timeout))
        close_entered.set()
        assert release.wait(3), "blocked close was never released"

    native = SimpleNamespace(close=close)
    session = _session()
    session._started = True
    session._loop = asyncio.get_running_loop()
    _stub_install(monkeypatch)
    monkeypatch.setattr(MeshtasticSession, "_create_client", lambda _: native)
    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", lambda *_: 0.0)
    await session._reconnect_loop()
    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", lambda *_: 10.0)
    session.notify_connection_lost()
    try:
        assert await asyncio.to_thread(close_entered.wait, 1)
        pending = session.retirement
        assert pending is not None and not pending.done()
        release.set()
        assert await wait_until(pending.done, timeout=1)
        assert session.retirement is None
    finally:
        release.set()
        await session.stop(timeout=0.2)
    assert len(closed) == 1
    assert closed[0][0] != threading.get_ident()
    assert closed[0][1] is _NO_TIMEOUT


async def test_adapter_restart_carries_the_retirement_fence(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    """A cancelled startup fences its session; an immediate restart awaits the
    fence and never adopts the previous attempt's late client."""
    entered_first, release = threading.Event(), threading.Event()
    constructors: list[int] = []

    def connect(_self, *, cancel_event=None):
        constructors.append(1)
        if len(constructors) == 1:
            entered_first.set()
            assert release.wait(2), "retired constructor was never released"
            raise MeshtasticConnectionError("radio vanished")
        connected = threading.Event()
        connected.set()
        return SimpleNamespace(
            isConnected=connected,
            myInfo=SimpleNamespace(my_node_num=2),
            close=lambda: None,
        )

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    monkeypatch.setattr("medre.adapters.meshtastic.compat.HAS_MESHTASTIC", True)
    _stub_install(monkeypatch)
    config = MeshtasticConfig(
        adapter_id="restart-radio",
        connection_type="tcp",
        host="127.0.0.1",
        sync_timeout_ms=50,
    )
    adapter = MeshtasticAdapter(config)
    ctx = make_adapter_context("restart-radio")
    try:
        start_task = asyncio.create_task(adapter.start(ctx))
        assert await asyncio.to_thread(entered_first.wait, 2)
        start_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await start_task
        async with asyncio.timeout(1):
            await adapter.start(ctx)
        assert adapter._session.reconnecting and not adapter._session.connected
        assert len(constructors) == 1
        release.set()
        assert await wait_until(
            lambda: adapter._session is not None and adapter._session.connected,
            timeout=3,
        )
        assert len(constructors) == 2
    finally:
        release.set()
        await adapter.stop()


# ---------------------------------------------------------------------------
# Install death (P1-3)
# ---------------------------------------------------------------------------


async def test_startup_dead_client_enters_degraded_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client that died before activation fails the installation with a
    private typed error and recovery starts from a degraded start()."""
    dying = SimpleNamespace(isConnected=threading.Event())
    replacement = SimpleNamespace(isConnected=threading.Event())
    replacement.isConnected.set()
    clients = iter((dying, replacement))

    async def create_client(_self):
        return next(clients)

    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", create_client)
    _stub_install(monkeypatch)
    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", lambda _s, _a: 0.0)
    session = _session(
        MeshtasticConfig(
            adapter_id="ble-lifecycle",
            connection_type="ble",
            ble_address="AA:BB:CC:DD:EE:FF",
        )
    )
    try:
        await session.start()
        assert session._started is True
        assert session.client is None
        assert "disconnected" in (session._last_error or "")
        assert await wait_until(lambda: session.client is replacement, timeout=2)
        assert session.connected is True
    finally:
        await session.stop()


async def test_already_dead_client_cannot_publish_receive_readiness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fired = []
    dead = SimpleNamespace(isConnected=threading.Event())
    monkeypatch.setattr(MeshtasticSession, "_create_client", lambda _: dead)
    _stub_install(monkeypatch)
    session = MeshtasticSession(
        _tcp_config(),
        "ble-lifecycle",
        "meshtastic",
        on_connection_ready=lambda generation, initial: fired.append(generation),
        on_initial_connection=lambda: fired.append("startup"),
    )
    try:
        await session.start()
        assert session.reconnecting and not fired
    finally:
        await session.stop()


async def test_client_death_during_ready_hook_enters_degraded_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A disconnect observed while the ready hooks run fails the installation
    with the same typed error and starts recovery."""
    dying = SimpleNamespace(isConnected=threading.Event())
    dying.isConnected.set()
    replacement = SimpleNamespace(isConnected=threading.Event())
    replacement.isConnected.set()
    clients = iter((dying, replacement))

    async def create_client(_self):
        return next(clients)

    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", create_client)
    _stub_install(monkeypatch)
    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", lambda _s, _a: 0.0)
    session = MeshtasticSession(
        MeshtasticConfig(
            adapter_id="ble-lifecycle",
            connection_type="ble",
            ble_address="AA:BB:CC:DD:EE:FF",
        ),
        adapter_id="ble-lifecycle",
        platform="meshtastic",
        on_connection_ready=lambda _generation, _initial: dying.isConnected.clear(),
    )
    try:
        await session.start()
        assert session.client is None
        assert await wait_until(lambda: session.client is replacement, timeout=2)
    finally:
        await session.stop()


async def test_client_without_connection_event_installs_normally(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client without a native isConnected signal is not presumed dead."""
    native = SimpleNamespace(myInfo=SimpleNamespace(my_node_num=7))

    async def create_client(_self):
        return native

    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", create_client)
    _stub_install(monkeypatch)
    session = _session(
        MeshtasticConfig(
            adapter_id="ble-lifecycle",
            connection_type="ble",
            ble_address="AA:BB:CC:DD:EE:FF",
        )
    )
    try:
        await session.start()
        assert session.client is native
        assert session.connected is True
    finally:
        await session.stop()


async def test_failed_install_waits_for_its_offloop_close_before_raising(
    monkeypatch: pytest.MonkeyPatch, make_adapter_context
) -> None:
    """A failed subscription must not return ownership while close is running."""
    entered, release = threading.Event(), threading.Event()
    closes = []

    def close():
        entered.set()
        assert release.wait(2)
        closes.append(threading.get_ident())

    def fail_subscription(_session):
        raise MeshtasticConnectionError("subscription refused")

    monkeypatch.setattr(
        MeshtasticSession, "_create_client", lambda _: SimpleNamespace(close=close)
    )
    monkeypatch.setattr(MeshtasticSession, "_subscribe_callbacks", fail_subscription)
    adapter = MeshtasticAdapter(_tcp_config())
    starting = asyncio.create_task(adapter.start(make_adapter_context("ble-lifecycle")))
    try:
        assert await asyncio.to_thread(entered.wait, 1)
        assert not starting.done()
    finally:
        release.set()
        with pytest.raises(MeshtasticConnectionError, match="subscription refused"):
            await starting
    assert len(closes) == 1 and closes[0] != threading.get_ident()
    assert adapter._session is None


async def test_connection_ready_hook_failure_remains_startup_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A raising ready hook is a fatal setup error, not degraded recovery."""
    connected = threading.Event()
    connected.set()
    native = SimpleNamespace(isConnected=connected)

    async def create_client(_self):
        return native

    def raise_hook(_generation: int, _initial: bool) -> None:
        raise RuntimeError("hook exploded")

    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", create_client)
    _stub_install(monkeypatch)
    session = MeshtasticSession(
        MeshtasticConfig(
            adapter_id="ble-lifecycle",
            connection_type="ble",
            ble_address="AA:BB:CC:DD:EE:FF",
        ),
        adapter_id="ble-lifecycle",
        platform="meshtastic",
        on_connection_ready=raise_hook,
    )
    with pytest.raises(RuntimeError, match="hook exploded"):
        await session.start()
    assert session._started is False
    await session.stop()


# ---------------------------------------------------------------------------
# Send-exhaustion recovery notification (P1-4)
# ---------------------------------------------------------------------------


def _started_session_with_client(
    client: object,
    config: MeshtasticConfig | None = None,
) -> MeshtasticSession:
    session = _session(config)
    session._started = True
    session._loop = asyncio.get_running_loop()
    session._activate_client(client)
    return session


class _DyingClient:
    """A live-shaped client whose native send fails with a fixed error."""

    def __init__(self, error_factory: Callable[[], Exception]) -> None:
        self.isConnected = threading.Event()
        self.isConnected.set()
        self._error_factory = error_factory

    def sendText(self, _text: str, channelIndex: int = 0) -> object:
        raise self._error_factory()


class _BLEWriteError(Exception):
    kind = "write_error"


def _wrapped_timeout_error() -> Exception:
    try:
        raise TimeoutError("radio write timed out")
    except TimeoutError as cause:
        error = MeshtasticSendError("native send failed")
        error.__cause__ = cause
        return error


@pytest.mark.parametrize(
    ("error_factory", "expected_reason"),
    [
        (
            lambda: ConnectionError("transport gone"),
            "ConnectionError: transport gone",
        ),
        (_wrapped_timeout_error, "TimeoutError: radio write timed out"),
    ],
)
async def test_send_exhaustion_connection_loss_notifies_recovery(
    monkeypatch: pytest.MonkeyPatch,
    error_factory: Callable[[], Exception],
    expected_reason: str,
) -> None:
    """Exhausted retries whose last error is a connection loss schedule
    recovery for the accepting attempt's generation."""
    notifications: list[dict[str, object]] = []
    session = _started_session_with_client(_DyingClient(error_factory))
    generation = session.connection_generation
    monkeypatch.setattr(
        MeshtasticSession,
        "notify_connection_lost",
        lambda _self, **kwargs: notifications.append(dict(kwargs)),
    )
    with pytest.raises(MeshtasticSendError):
        await session.send_with_provenance({"text": "hello", "channel_index": 0})
    assert notifications == [
        {"expected_generation": generation, "reason": expected_reason}
    ]


@pytest.mark.meshtastic_sdk
async def test_pinned_ble_write_failure_restarts_the_transport() -> None:
    """mtjk wraps GATT failures in its BLEError, not OSError."""
    from meshtastic.ble_interface import BLEInterface

    class NativeClient(_DyingClient):
        BLEError = BLEInterface.BLEError

    native = NativeClient(
        lambda: BLEInterface.BLEError(
            "write refused", BLEInterface.BLEError.WRITE_ERROR
        )
    )
    session = _started_session_with_client(
        native, _tcp_config(connection_type="ble", ble_address="AA:BB:CC:DD:EE:FF")
    )
    try:
        with pytest.raises(MeshtasticSendError) as failure:
            await session.send_with_provenance({"text": "hello"})
        assert isinstance(failure.value.__cause__, BLEInterface.BLEError)
        assert await wait_until(lambda: session.reconnecting, timeout=1)
    finally:
        await session.stop()


@pytest.mark.parametrize("disguise", ["kind-only", "unrelated-cause"])
async def test_generic_sdk_failures_do_not_restart_a_healthy_radio(disguise) -> None:
    def error():
        if disguise == "kind-only":
            return _BLEWriteError("not a native BLE error")
        exc = RuntimeError("queue capacity reached")
        exc.__cause__ = TimeoutError("waiting for queue slot")
        return exc

    session = _started_session_with_client(
        _DyingClient(error),
        _tcp_config(connection_type="ble", ble_address="AA:BB:CC:DD:EE:FF"),
    )
    try:
        with pytest.raises(MeshtasticSendError):
            await session.send_with_provenance({"text": "hello"})
        await asyncio.sleep(0)
        assert session.connected and not session.reconnecting
    finally:
        await session.stop()


async def test_structured_retry_during_disconnect_remains_transient(
    monkeypatch,
) -> None:
    """A lost client between attempts is not a permanently missing SDK method."""
    session = _started_session_with_client(object())
    invocations = []

    async def send(_self, *args, client, **kwargs):
        invocations.append(client)
        session._invalidate_client()
        raise ConnectionError("transport dropped")

    monkeypatch.setattr(MeshtasticSession, "_send_structured", send)
    try:
        with pytest.raises(MeshtasticSendError) as failure:
            await session.send_with_provenance({"text": "hello", "reply_id": 7})
        assert failure.value.transient
        assert len(invocations) == 1 and invocations[0] is not None
        assert session.permanent_delivery_failures == 0
    finally:
        await session.stop()


@pytest.mark.parametrize(
    "scenario",
    ["generic", "swapped-generation", "not-started", "reconnecting", "stopping"],
)
async def test_send_exhaustion_without_live_connection_loss_does_not_notify(
    monkeypatch: pytest.MonkeyPatch,
    scenario: str,
) -> None:
    """Generic errors, stale generations, and inactive sessions never notify."""
    notifications: list[dict[str, object]] = []
    session = _started_session_with_client(
        _DyingClient(lambda: ConnectionError("transport gone"))
    )
    monkeypatch.setattr(
        MeshtasticSession,
        "notify_connection_lost",
        lambda _self, **kwargs: notifications.append(dict(kwargs)),
    )

    if scenario == "generic":

        class GenericClient:
            def __init__(self) -> None:
                self.isConnected = threading.Event()
                self.isConnected.set()

            def sendText(self, _text: str, channelIndex: int = 0) -> object:
                raise RuntimeError("firmware hiccup")

        session._activate_client(GenericClient())
    elif scenario == "swapped-generation":
        original_send = session._client.sendText

        def send_and_swap(_text: str, channelIndex: int = 0) -> object:
            session._connection_generation += 1
            return original_send(_text, channelIndex=channelIndex)

        session._client.sendText = send_and_swap  # type: ignore[union-attr]
    elif scenario == "not-started":
        session._started = False
    elif scenario == "reconnecting":
        session._reconnecting = True
    elif scenario == "stopping":
        session._stop_requested = True

    with pytest.raises(MeshtasticSendError):
        await session.send_with_provenance({"text": "hello", "channel_index": 0})
    assert notifications == []


async def test_send_retry_success_and_cancellation_do_not_notify(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A recovered transient and a cancelled send never schedule recovery."""
    notifications: list[dict[str, object]] = []
    calls = 0
    session = _started_session_with_client(
        _DyingClient(lambda: ConnectionError("flaky"))
    )
    monkeypatch.setattr(
        MeshtasticSession,
        "notify_connection_lost",
        lambda _self, **kwargs: notifications.append(dict(kwargs)),
    )

    def send_flaky(_text: str, channelIndex: int = 0) -> object:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("flaky")
        return type("Packet", (), {"id": 1})()

    session._client.sendText = send_flaky  # type: ignore[union-attr]
    attempt = await session.send_with_provenance({"text": "hello", "channel_index": 0})
    assert attempt.native is not None
    assert notifications == []

    send_entered, send_release = threading.Event(), threading.Event()

    def blocking_send(_text: str, channelIndex: int = 0) -> object:
        send_entered.set()
        assert send_release.wait(2)
        return type("Packet", (), {"id": 2})()

    session._client.sendText = blocking_send  # type: ignore[union-attr]
    task = asyncio.create_task(
        session.send_with_provenance({"text": "hello", "channel_index": 0})
    )
    try:
        assert await asyncio.to_thread(send_entered.wait, 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
        assert notifications == []
    finally:
        send_release.set()
        if not task.done():
            task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_structured_send_exhaustion_notifies_recovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The protobuf _sendPacket path classifies connection losses the same way."""
    import sys
    from types import ModuleType

    notifications: list[dict[str, object]] = []

    mesh_pb2 = ModuleType("meshtastic.protobuf.mesh_pb2")

    class Data:
        portnum = None
        payload = b""
        emoji = 0
        reply_id = 0

        def CopyFrom(self, other: object) -> None:
            self.portnum = other.portnum
            self.payload = other.payload
            self.emoji = other.emoji
            self.reply_id = other.reply_id

    class MeshPacket:
        def __init__(self) -> None:
            self.decoded = Data()
            self.channel = 0
            self.id = 0

    mesh_pb2.Data = Data  # type: ignore[attr-defined]
    mesh_pb2.MeshPacket = MeshPacket  # type: ignore[attr-defined]
    portnums_pb2 = ModuleType("meshtastic.protobuf.portnums_pb2")
    portnums_pb2.TEXT_MESSAGE_APP = 1  # type: ignore[attr-defined]
    protobuf = ModuleType("meshtastic.protobuf")
    protobuf.mesh_pb2 = mesh_pb2  # type: ignore[attr-defined]
    protobuf.portnums_pb2 = portnums_pb2  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "meshtastic.protobuf.mesh_pb2", mesh_pb2)
    monkeypatch.setitem(sys.modules, "meshtastic.protobuf.portnums_pb2", portnums_pb2)
    monkeypatch.setitem(sys.modules, "meshtastic.protobuf", protobuf)

    class DyingStructuredClient:
        def __init__(self) -> None:
            self.isConnected = threading.Event()
            self.isConnected.set()

        def _sendPacket(self, _packet: object, **_kwargs: object) -> object:
            raise ConnectionError("radio write refused")

        def _generatePacketId(self) -> int:
            return 42

    session = _started_session_with_client(DyingStructuredClient())
    generation = session.connection_generation
    monkeypatch.setattr(
        MeshtasticSession,
        "notify_connection_lost",
        lambda _self, **kwargs: notifications.append(dict(kwargs)),
    )
    with pytest.raises(MeshtasticSendError):
        await session.send_with_provenance(
            {"text": "hello", "channel_index": 0, "reply_id": 7}
        )
    assert notifications == [
        {
            "expected_generation": generation,
            "reason": "ConnectionError: radio write refused",
        }
    ]


async def test_disconnected_real_session_send_does_not_report_fake_success() -> None:
    """A real-transport session without a client must not report fake success."""
    session = _session()
    session._started = True
    with pytest.raises(MeshtasticSendError) as excinfo:
        await session.send_with_provenance({"text": "hello", "channel_index": 0})
    assert excinfo.value.transient is True


async def test_fake_session_send_without_client_still_succeeds() -> None:
    """Fake mode keeps its None-native success without a client."""
    config = MeshtasticConfig(adapter_id="fake-radio", connection_type="fake")
    session = MeshtasticSession(config, adapter_id="fake-radio", platform="meshtastic")
    session._started = True
    attempt = await session.send_with_provenance({"text": "hello", "channel_index": 0})
    assert attempt.native is None


# ---------------------------------------------------------------------------
# Per-attempt construction duration (P1-6)
# ---------------------------------------------------------------------------


async def test_connect_attempt_duration_is_measured_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Diagnostics record one launch→terminal construction duration."""
    started, release = threading.Event(), threading.Event()

    def connect(_self, *, cancel_event=None):
        started.set()
        assert release.wait(2)
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    session = _session(sync_timeout_ms=50)
    try:
        await session.start()
        assert await asyncio.to_thread(started.wait, 1)
        assert session.diagnostics().last_connect_attempt_duration_ms is None
        release.set()
        assert await wait_until(lambda: session.connected, timeout=1)
        duration = session.diagnostics().last_connect_attempt_duration_ms
        assert duration is not None and duration >= 40.0
    finally:
        release.set()
        await session.stop()
    assert session.diagnostics().last_connect_attempt_duration_ms == duration


async def test_startup_observation_timeout_records_no_duration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The startup budget expiring is not a completed attempt."""
    gate = threading.Event()

    def connect(_self, *, cancel_event=None):
        gate.wait(3)
        raise MeshtasticConnectionError("radio offline")

    monkeypatch.setattr(MeshtasticSession, "_create_client", connect)
    _stub_install(monkeypatch)
    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", lambda _s, _a: 0.0)
    session = _session(sync_timeout_ms=50, connect_attempt_timeout_seconds=0.4)
    try:
        await session.start()
        assert session.diagnostics().last_connect_attempt_duration_ms is None
    finally:
        gate.set()
        await session.stop(timeout=0.2)
