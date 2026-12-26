"""Outages back off calmly while native SDK diagnostics remain opt-in."""

import asyncio
import logging
from types import SimpleNamespace

import pytest
from medre.core.observability.logging import dependency_logger_defaults, setup_logging
from medre_meshtastic_tests.helpers.async_utils import wait_until

from medre.adapters.meshtastic.session import MeshtasticSession
from medre.config.adapters.meshtastic import MeshtasticConfig


def _ble_config(**options):
    return MeshtasticConfig(
        adapter_id="radio",
        connection_type="ble",
        ble_address="AA:BB:CC:DD:EE:FF",
        **options,
    ).validate()


@pytest.mark.parametrize("mode", ["tcp", "serial", "websocket"])
def test_other_transports_retain_the_configured_exponential_cadence(monkeypatch, mode):
    owner = MeshtasticSession(
        MeshtasticConfig(adapter_id="radio", connection_type=mode),
        "radio",
        "meshtastic",
    )
    monkeypatch.setattr(
        "medre.adapters.meshtastic.session.random.uniform", lambda _a, _b: 0
    )
    assert [owner._reconnect_delay(n) for n in (1, 2, 3, 10_000)] == [10, 20, 40, 300]


def test_default_outage_backoff_reaches_five_minutes(monkeypatch):
    """The outer rollover curve still reaches five minutes; the inner fast
    retries cap at sixty seconds without disabling recovery."""
    owner = MeshtasticSession(_ble_config(), "radio", "meshtastic")
    monkeypatch.setattr(
        "medre.adapters.meshtastic.session.random.uniform", lambda _a, _b: 0
    )
    assert owner._reconnect_delay(1) >= 10
    assert owner._reconnect_delay(10_000) == 60
    assert owner._outer_rollover_delay(10_000) == 300


def test_inner_fast_retry_cadence(monkeypatch):
    """After the first outer delay, retries run 2, 4, 8, 16, 32, 60, 60…."""
    owner = MeshtasticSession(_ble_config(), "radio", "meshtastic")
    monkeypatch.setattr(
        "medre.adapters.meshtastic.session.random.uniform", lambda _a, _b: 0
    )
    assert owner._reconnect_delay(1) == 10
    assert owner._reconnect_delay(2) == 2
    assert owner._reconnect_delay(3) == 4
    assert owner._reconnect_delay(4) == 8
    assert owner._reconnect_delay(6) == 32
    assert owner._reconnect_delay(7) == 60
    assert owner._reconnect_delay(8) == 60
    assert owner._reconnect_delay(10_000) == 60


def test_inner_fast_range_stays_between_one_and_a_half_and_two_and_a_half(
    monkeypatch,
):
    """The 2-second step jitters within ±25% without a floor above it."""
    owner = MeshtasticSession(_ble_config(), "radio", "meshtastic")
    monkeypatch.setattr(
        "medre.adapters.meshtastic.session.random.uniform", lambda _a, _b: _a
    )
    assert owner._reconnect_delay(2) == 1.5
    monkeypatch.setattr(
        "medre.adapters.meshtastic.session.random.uniform", lambda _a, _b: _b
    )
    assert owner._reconnect_delay(2) == 2.5


def test_outer_rollover_curve_advances_to_the_configured_ceiling(monkeypatch):
    """Rollover events advance 10, 20, 40, 80, 160, 300, 300…."""
    owner = MeshtasticSession(_ble_config(), "radio", "meshtastic")
    monkeypatch.setattr(
        "medre.adapters.meshtastic.session.random.uniform", lambda _a, _b: 0
    )
    assert [owner._outer_rollover_delay(index) for index in range(1, 7)] == [
        10,
        20,
        40,
        80,
        160,
        300,
    ]
    assert owner._outer_rollover_delay(7) == 300


async def test_six_consecutive_watchdog_timeouts_trigger_one_rollover_delay(
    monkeypatch,
):
    """MMRelay parity: six true construction-watchdog timeouts hand one delay
    to the advancing outer stage, then the fast inner cadence resumes."""
    from medre.adapters.meshtastic.session import _ConnectAttemptTimeout

    session = MeshtasticSession(_ble_config(), "radio", "meshtastic")
    session._started = True
    session._loop = asyncio.get_running_loop()
    calls: list[str] = []

    def fake_inner(_owner, attempt):
        calls.append(f"inner:{attempt}")
        if len(calls) == 8:
            session._stop_requested = True
        return 0.0

    def fake_outer(_owner, index):
        calls.append(f"outer:{index}")
        return 0.0

    async def always_timeout(_owner):
        raise _ConnectAttemptTimeout("watchdog expired")

    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", fake_inner)
    monkeypatch.setattr(MeshtasticSession, "_outer_rollover_delay", fake_outer)
    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", always_timeout)
    loop_task = asyncio.ensure_future(session._reconnect_loop())
    assert await wait_until(loop_task.done, timeout=3)
    await loop_task
    assert calls == [
        "inner:1",
        "inner:2",
        "inner:3",
        "inner:4",
        "inner:5",
        "inner:6",
        "outer:2",
        "inner:2",
    ]
    assert session.diagnostics().reconnect_total_attempts == 7


async def test_non_timeout_failure_resets_the_consecutive_timeout_count(monkeypatch):
    """A non-timeout failure resets the classifier, so isolated watchdog
    timeouts never reach the six-in-a-row rollover."""
    from medre.adapters.meshtastic.session import _ConnectAttemptTimeout

    session = MeshtasticSession(_ble_config(), "radio", "meshtastic")
    session._started = True
    session._loop = asyncio.get_running_loop()
    calls: list[str] = []
    attempts = 0

    def fake_inner(_owner, attempt):
        nonlocal attempts
        calls.append(f"inner:{attempt}")
        attempts += 1
        if attempts >= 10:
            session._stop_requested = True
        return 0.0

    def unexpected_outer(_owner, index):
        calls.append(f"outer:{index}")
        raise AssertionError("rollover must not trigger on isolated timeouts")

    sequence = [
        _ConnectAttemptTimeout("watchdog expired"),
        _ConnectAttemptTimeout("watchdog expired"),
        OSError("radio offline"),
        _ConnectAttemptTimeout("watchdog expired"),
        _ConnectAttemptTimeout("watchdog expired"),
    ]
    position = 0

    async def failing_offloop(_owner):
        nonlocal position
        error = sequence[position % len(sequence)]
        position += 1
        raise error

    monkeypatch.setattr(MeshtasticSession, "_reconnect_delay", fake_inner)
    monkeypatch.setattr(MeshtasticSession, "_outer_rollover_delay", unexpected_outer)
    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", failing_offloop)
    loop_task = asyncio.ensure_future(session._reconnect_loop())
    assert await wait_until(loop_task.done, timeout=3)
    await loop_task
    assert calls and all(call.startswith("inner:") for call in calls)


async def test_reconnect_lines_log_their_stage(monkeypatch, caplog):
    """Reconnect warnings name the cadence stage for the current delay."""
    replacement = SimpleNamespace(isConnected=asyncio.Event())
    replacement.isConnected.set()
    attempts = 0

    async def offloop(_owner):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("radio offline")
        return replacement

    monkeypatch.setattr(MeshtasticSession, "_create_client_offloop", offloop)
    monkeypatch.setattr(MeshtasticSession, "_subscribe_callbacks", lambda _self: None)
    monkeypatch.setattr(MeshtasticSession, "_refresh_node_id", lambda _self: None)
    session = MeshtasticSession(
        _ble_config(
            reconnect_backoff_initial_seconds=0.01,
            reconnect_backoff_max_seconds=0.02,
        ),
        "radio",
        "meshtastic",
    )
    session._started = True
    session._loop = asyncio.get_running_loop()
    with caplog.at_level(logging.WARNING, logger=session._logger.name):
        loop_task = asyncio.ensure_future(session._reconnect_loop())
        assert await wait_until(lambda: session.client is replacement, timeout=2)
        await loop_task
    stages = [
        record.getMessage()
        for record in caplog.records
        if "stage=" in record.getMessage()
    ]
    assert any("stage=initial-backoff" in message for message in stages)
    assert any("stage=fast-retry" in message for message in stages)


@pytest.fixture
def logging_output(monkeypatch, capsys):
    """Give setup_logging private handlers and restore all modified logger levels."""
    root = logging.getLogger()
    medre = logging.getLogger("medre")
    monkeypatch.setattr(root, "handlers", [])
    monkeypatch.setattr(medre, "handlers", [])
    monkeypatch.setattr(medre, "propagate", True)
    names = set(dependency_logger_defaults()) | {
        "medre",
        "meshtastic",
        "meshtastic.ble",
        "meshtastic.ble_interface",
        "bleak",
        "bleak.backends",
    }
    levels = {logging.getLogger(name): logging.getLogger(name).level for name in names}
    levels[root] = root.level
    try:
        for name in ("bleak", "bleak.backends"):
            logging.getLogger(name).setLevel(logging.NOTSET)
        yield capsys
    finally:
        for logger, level in levels.items():
            logger.setLevel(level)


@pytest.mark.parametrize("debug", [False, True])
def test_ble_debug_overrides_expose_native_loggers_and_restore(logging_output, debug):
    """A parent-only override must not bypass the adapter's dotted ERROR pins."""
    setup_logging(
        overrides=(
            {
                "meshtastic.ble": "DEBUG",
                "meshtastic.ble_interface": "DEBUG",
                "bleak": "DEBUG",
            }
            if debug
            else {"meshtastic": "DEBUG"}
        )
    )
    for name in ("meshtastic.ble", "meshtastic.ble_interface", "bleak.backends"):
        logging.getLogger(name).debug("native trace for %s!", name)
        assert (f"native trace for {name}!" in logging_output.readouterr().out) is debug


@pytest.mark.parametrize("debug", [False, True])
def test_native_connection_tracebacks_require_explicit_sdk_logging(
    logging_output, debug
):
    """Keep the adapter's actionable warning and expose native tracebacks on request."""
    setup_logging(overrides={"meshtastic.ble": "DEBUG"} if debug else None)
    try:
        raise RuntimeError("No powered Bluetooth adapters found")
    except RuntimeError:
        logging.getLogger("meshtastic.ble").warning("Failed to connect", exc_info=True)
    logging.getLogger("medre.adapters.radio").warning(
        "Bluetooth controller unavailable; retrying"
    )
    output = logging_output.readouterr().out
    assert "Bluetooth controller unavailable; retrying" in output
    assert ("Traceback" in output) is debug
