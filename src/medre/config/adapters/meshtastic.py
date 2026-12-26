"""Meshtastic adapter configuration.

:class:`MeshtasticConfig` is a frozen dataclass that holds all settings
required to connect to a Meshtastic radio node.  Use
:meth:`MeshtasticConfig.validate` to verify the configuration before
passing it to :class:`MeshtasticAdapter`.
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from typing import Literal, Self
from urllib.parse import urlsplit

from medre.core.rendering.attribution import (
    TRUNCATABLE_RELAY_LABELS,
    validate_relay_prefix,
)

from medre.config.adapters.meshtastic_errors import MeshtasticConfigError

__all__ = ["MeshtasticConfig", "websocket_ca_path_problem"]

# Per-attempt construction watchdog. When the operator omits the explicit
# setting, the watchdog is floored at 60 seconds or rises to the native sync
# budget plus a margin, so a long ``sync_timeout_ms`` never yields a watchdog
# that fires before the SDK phases it is meant to bound.
_CONNECT_ATTEMPT_WATCHDOG_FLOOR_SECONDS: float = 60.0
_CONNECT_ATTEMPT_WATCHDOG_SYNC_MARGIN_SECONDS: float = 20.0


def websocket_ca_path_problem(ca_path: str) -> str | None:
    """Describe why *ca_path* cannot serve as a CA bundle, or return ``None``.

    Shared by :meth:`MeshtasticConfig.validate` and the session's TLS
    context construction so both reject an unusable CA bundle path with
    the same diagnosis.  An unusable path is a configuration error, not a
    transient transport failure, so callers must not retry it.
    """
    if not os.path.isfile(ca_path):
        return f"websocket_ca does not name an existing file: {ca_path}"
    if not os.access(ca_path, os.R_OK):
        return f"websocket_ca names a file that is not readable: {ca_path}"
    return None


def _validate_websocket_url(url: str) -> str:
    """Validate a WebSocket endpoint URL and return its normalized scheme."""
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in url):
        raise MeshtasticConfigError(
            "websocket_url must not contain whitespace or control characters"
        )
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError as exc:
        raise MeshtasticConfigError(
            "websocket_url has an invalid host or port"
        ) from exc
    if parts.scheme not in ("ws", "wss"):
        raise MeshtasticConfigError("websocket_url must use a ws:// or wss:// scheme")
    if not parts.hostname:
        raise MeshtasticConfigError("websocket_url must include a host")
    if port == 0:
        raise MeshtasticConfigError("websocket_url has an invalid host or port")
    if parts.username is not None or parts.password is not None:
        raise MeshtasticConfigError("websocket_url must not include credentials")
    if parts.query or parts.fragment:
        raise MeshtasticConfigError(
            "websocket_url must not include a query string or fragment"
        )
    return parts.scheme


@dataclass(frozen=True)
class MeshtasticConfig:
    """Immutable configuration for a
    :class:`~medre.adapters.meshtastic.adapter.MeshtasticAdapter`.

    Attributes
    ----------
    adapter_id:
        Unique identifier for this adapter instance.
    connection_type:
        Connection mode: ``"fake"``, ``"tcp"``, ``"serial"``, ``"ble"``, or
        ``"websocket"``.  Defaults to ``"fake"`` for testing without hardware.
    host:
        Hostname or IP for TCP connections.
    port:
        Port number for TCP connections.
    serial_port:
        Serial device path for serial connections.
    ble_address:
        BLE MAC address for BLE connections.  Required when
        *connection_type* is ``"ble"``.
    websocket_url:
        WebSocket endpoint URL (``ws://`` or ``wss://``) for WebSocket
        connections.  Required when *connection_type* is ``"websocket"``.
        A bare server URL defaults to path ``/api/v1/ws`` in the client
        library.
    websocket_ca:
        Optional PEM CA bundle path for ``wss://`` connections.  Only valid
        when *websocket_url* uses ``wss://``.  Passing a CA bundle instructs
        Python's ``ssl.create_default_context(cafile=...)`` to replace the
        system trust store rather than augment it.  When set, the path must
        name an existing, readable file; :meth:`validate` rejects anything
        else, and the session re-checks the path when building the TLS
        context so a file that becomes unusable after startup fails as a
        configuration error instead of a retried connection failure.
    default_channel:
        Default radio channel index for outbound messages.
    channel_mapping:
        Mapping of channel index to human-readable channel name.
        **This is a display-label map, not a relay allowlist.** Packets
        on unmapped channel indices are still classified normally (the
        packet classifier does not gate on channel membership). If a
        channel-allowlist gate is needed in the future, introduce a
        separate ``allowed_channels`` field rather than overloading this
        one.
    message_delay_seconds:
        Minimum delay between outbound messages (pacing).
    startup_backlog_suppress_seconds:
        Tolerance in seconds before each connection generation's receive-ready
        watermark for stale rxTime suppression. Zero disables this filter.
    startup_packet_drain_seconds:
        Content-independent startup drain window in seconds.  While the
        window is open from the first receive-ready connection, every
        relay-classified inbound packet is dropped before decode and publish,
        regardless of ``rxTime``. This drains the packet backlog the radio dumps from
        its FROMRADIO queue on connect (BLE in particular), including
        packets whose ``rxTime`` is missing, malformed, or skewed by an
        unsynced node clock.  Behavioral reference: mmrelay's
        ``STARTUP_PACKET_DRAIN_SECS`` (``15.0``).  ``0`` disables the
        drain and the fixed five-second reconnect bootstrap window for relay
        packets without a usable ``rxTime``. Degraded startup does not consume
        the initial window before connection; transparent reconnects retire
        it and do not re-arm it. Non-relay classifications (nodeinfo, routing
        correlation, enrichment) are not gated.
    sync_timeout_ms:
        Initial connection wait budget in milliseconds. Default: 30000. The
        same value bounds SDK connection/configuration phases. Expiry leaves
        the started adapter degraded while its owned attempt and lifetime
        recovery continue in the background.
    connect_attempt_timeout_seconds:
        Watchdog for one native construction attempt, including every
        reconnect retry. The deadline is created once per attempt at its
        actual launch and expires independently of the startup observation
        window. Expiry signals cooperative cancellation; recovery waits for
        native cleanup before the next attempt. Default: ``None`` selects
        ``max(60, sync_timeout_ms / 1000 + 20)``. An explicit value must be a
        finite number strictly greater than the sync budget in seconds;
        booleans, NaN, infinities, and unrepresentable integers are rejected
        by :meth:`validate`.
    relay_prefix:
        Template string prepended to messages relayed to the Meshtastic
        radio, regardless of the source transport.  Uses ``str.format``-style
        named placeholders with generic variables: ``{sender}``,
        ``{sender_short}``, ``{sender_id}``, ``{origin_label}``,
        ``{platform}``, ``{channel}``, ``{route_id}``.

        Radio displays are constrained: the label variables ``sender``,
        ``sender_short``, and ``origin_label`` additionally accept a
        numeric-suffix truncation form ``{nameN}`` that renders the
        first N Unicode code points (N >= 1).  ``{sender5}`` yields the
        first five code points of the sender label.  A placeholder that
        is not a known variable, or whose numeric-suffix stem is not one
        of those truncatable labels, is rejected by :meth:`validate`;
        see the shared relay-prefix formatter specification for the full
        contract.

        Default: ``None`` composes source-aware attribution for any
        source.  A known foreign source platform renders
        ``[<origin code>] {sender5}/{origin_label}: `` — for example
        ``[MA] Alice/MatrixRoom: `` for a Matrix source, with the
        ``/{origin_label}`` segment omitted when no label resolved and
        a missing display name falling back to the sender identity —
        while same-transport and unknown sources render
        ``{sender_short}: `` with no origin-code tag.  An explicit empty
        string disables attribution; any other string is a custom
        template.

        Example: ``"{sender3}: "``
    max_text_parts:
        Explicit long-message opt-in from 2 through 128; 1 keeps single-packet
        clipping. Guarded packet waiters retain core ownership through the
        existing paced queue. This does not promise remote RF receipt.
    max_text_bytes:
        Maximum UTF-8 byte budget for the final radio text after
        rendering.  Applied after all prefix, reply, and reaction
        formatting is complete.  Default: ``227``.

        **Relation overhead tradeoff.** The Meshtastic-Android
        ``DATA_PAYLOAD_LEN = 233`` applies to the *entire encoded*
        ``Data`` protobuf — not just the text payload.  When
        ``reply_id`` (field 7, up to 6 encoded bytes) and ``emoji``
        (field 8, up to 2 encoded bytes) are present, the combined
        overhead is up to ~8 bytes.  At the default 227-byte text
        budget this leaves marginal headroom for the worst-case
        relation-structured send.  Operators tuning for
        relation-heavy workloads should consider lowering this to
        ~219-225.  The field is per-adapter so different radios can
        use different budgets. A zero budget refuses a nonempty body.
        Env override:
        ``MEDRE_ADAPTER__<TOKEN>__MAX_TEXT_BYTES``.
    queue_send_max_attempts:
        Maximum number of send attempts per queued item (first attempt
        + retries).  When a transient send failure occurs and the
        attempt count is below this limit the item is requeued to the
        front of the queue for immediate retry.  When attempts are
        exhausted the item is dropped and counted as exhausted.
        ``bool``, non-``int``, and ``<= 0`` values are invalid.
        Default: ``3``.
    queue_max_size:
        Maximum number of adapter-local outbound items accepted before
        enqueue is rejected transiently. Default: ``1024``.
    max_pending_ingress_callbacks:
        Maximum number of relayable inbound packets the SDK reader thread
        may stage toward admission at once. Each staged packet holds one
        ``run_coroutine_threadsafe`` future; a packet arriving when every
        slot is held is refused before scheduling: it is not admitted,
        consumes no dedup or native identity, and is reported as explicit
        ``callback_capacity`` overflow through the optional
        ``report_producer_pressure`` sink plus the ``producer_overflow``
        diagnostics counter. ACK/NAK, routing-correlation, and other
        non-relay classifications never consume a slot.

        The value is finite-only: there is no unbounded option, and
        non-positive values are rejected by :meth:`validate`. Default:
        ``100``, provisionally aligned with the core admission default.
        The default is **provisional** pending the measured-budget
        qualification round; it is not a throughput guarantee.
    queue_warning_threshold_pct:
        Queue-utilization percentage that enters advisory ``warning``
        pressure. Default: ``75``.
    queue_critical_threshold_pct:
        Queue-utilization percentage that enters ``critical`` pressure and
        degrades adapter health. Must be greater than the warning threshold.
        Default: ``90``.
    reconnect_backoff_initial_seconds:
        Initial MEDRE session-level reconnect delay after a started adapter
        loses transport. Default: ``10.0``.
    reconnect_backoff_max_seconds:
        Maximum MEDRE session-level reconnect delay. Reconnect attempts have no
        finite count ceiling and continue until shutdown. Default: ``300.0``.
    tcp_liveness_interval_seconds:
        Interval between active TCP round-trip probes. ``0`` disables active
        probing. Serial, BLE, and WebSocket are unaffected. Default: ``60``.
    tcp_liveness_timeout_seconds:
        Maximum time to wait for a TCP liveness probe metadata response before
        triggering session-level client recreation. Default: ``30``.
    outbound_mode:
        Controls whether outbound radio sends are enabled.

        * ``"enabled"`` (default) — outbound messages are enqueued and
          delivered normally.
        * ``"listen_only"`` — outbound radio sends are suppressed before
          queue enqueue.  The adapter still receives and classifies
          inbound packets.  Suppressed deliveries raise
          :class:`~medre.core.contracts.adapter.AdapterPermanentError`
          with a stable prefix ``"outbound suppressed: listen_only mode"``
          so that delivery evidence records a permanent failure with
          ``failure_kind="adapter_permanent"`` and a derivable
          ``failure_kind_detail="meshtastic_outbound_suppressed"``.

        Invalid values are rejected by :meth:`validate`.
    """

    adapter_id: str
    connection_type: Literal["fake", "tcp", "serial", "ble", "websocket"] = "fake"
    host: str | None = None
    port: int | None = None
    serial_port: str | None = None
    ble_address: str | None = None
    websocket_url: str | None = None
    websocket_ca: str | None = None
    origin_label: str = ""
    default_channel: int = 0
    channel_mapping: dict[int, str] = field(default_factory=dict)
    message_delay_seconds: float = 2.2
    startup_backlog_suppress_seconds: float = 5.0
    startup_packet_drain_seconds: float = 15.0
    sync_timeout_ms: int = 30000
    relay_prefix: str | None = None
    max_text_bytes: int = 227
    queue_send_max_attempts: int = 3
    queue_max_size: int = 1024
    queue_warning_threshold_pct: float = 75.0
    queue_critical_threshold_pct: float = 90.0
    reconnect_backoff_initial_seconds: float = 10.0
    reconnect_backoff_max_seconds: float = 300.0
    tcp_liveness_interval_seconds: float = 60.0
    tcp_liveness_timeout_seconds: float = 30.0
    outbound_mode: Literal["enabled", "listen_only"] = "enabled"

    # Packet routing configuration (configurable classification policy)
    encrypted_action: Literal["drop", "deferred"] = "drop"
    chat_portnums: frozenset[str] = field(default_factory=frozenset)
    disabled_portnums: frozenset[str] = field(default_factory=frozenset)
    detection_sensor_relay: bool = False
    max_text_parts: int = 1
    max_pending_ingress_callbacks: int = 100
    connect_attempt_timeout_seconds: float | None = None

    def validate(self) -> Self:
        """Validate the configuration and return *self* for chaining.

        Raises
        ------
        MeshtasticConfigError
            If any required field is missing or malformed.
        """
        if not self.adapter_id:
            raise MeshtasticConfigError("adapter_id must be non-empty")
        if self.connection_type not in ("fake", "tcp", "serial", "ble", "websocket"):
            raise MeshtasticConfigError(
                f"connection_type must be one of fake/tcp/serial/ble/websocket, "
                f"got {self.connection_type!r}"
            )
        if self.message_delay_seconds < 0:
            raise MeshtasticConfigError(
                f"message_delay_seconds must be >= 0, "
                f"got {self.message_delay_seconds}"
            )
        if self.default_channel < 0:
            raise MeshtasticConfigError(
                f"default_channel must be >= 0, got {self.default_channel}"
            )
        if self.connection_type == "tcp" and not self.host:
            raise MeshtasticConfigError(
                "host is required when connection_type is 'tcp'"
            )
        if self.connection_type == "serial" and not self.serial_port:
            raise MeshtasticConfigError(
                "serial_port is required when connection_type is 'serial'"
            )
        if self.connection_type == "ble" and not self.ble_address:
            raise MeshtasticConfigError(
                "ble_address is required when connection_type is 'ble'"
            )
        if self.websocket_url is not None and not isinstance(self.websocket_url, str):
            raise MeshtasticConfigError(
                f"websocket_url must be a str or None, "
                f"got {type(self.websocket_url).__name__}"
            )
        if self.websocket_ca is not None and not isinstance(self.websocket_ca, str):
            raise MeshtasticConfigError(
                f"websocket_ca must be a str or None, "
                f"got {type(self.websocket_ca).__name__}"
            )
        if self.websocket_ca is not None and not self.websocket_ca.strip():
            raise MeshtasticConfigError(
                "websocket_ca must be a non-empty path when set"
            )
        websocket_scheme: str | None = None
        if self.connection_type == "websocket":
            if not self.websocket_url:
                raise MeshtasticConfigError(
                    "websocket_url is required when connection_type is 'websocket'"
                )
            websocket_scheme = _validate_websocket_url(self.websocket_url)
        if self.websocket_ca is not None:
            if websocket_scheme is None and self.websocket_url:
                try:
                    parts = urlsplit(self.websocket_url)
                    if parts.hostname:
                        websocket_scheme = parts.scheme
                except ValueError:
                    websocket_scheme = None
            if websocket_scheme != "wss":
                raise MeshtasticConfigError(
                    "websocket_ca is only valid with a wss:// websocket_url"
                )
            ca_problem = websocket_ca_path_problem(self.websocket_ca)
            if ca_problem is not None:
                raise MeshtasticConfigError(ca_problem)
        if type(self.max_text_parts) is not int or not 1 <= self.max_text_parts <= 128:
            raise MeshtasticConfigError(
                "max_text_parts must be an integer between 1 and 128"
            )
        if isinstance(self.max_text_bytes, bool):
            raise MeshtasticConfigError("max_text_bytes must be an int, got bool")
        if not isinstance(self.max_text_bytes, int):
            raise MeshtasticConfigError(
                f"max_text_bytes must be an int, got {type(self.max_text_bytes).__name__}"
            )
        if self.max_text_bytes < 0:
            raise MeshtasticConfigError(
                f"max_text_bytes must be >= 0, got {self.max_text_bytes}"
            )
        for key, value in (
            ("startup_backlog_suppress_seconds", self.startup_backlog_suppress_seconds),
            ("startup_packet_drain_seconds", self.startup_packet_drain_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise MeshtasticConfigError(
                    f"{key} must be an int or float, got {type(value).__name__}"
                )
            try:
                finite = math.isfinite(value)
            except OverflowError:
                finite = False
            if not finite:
                raise MeshtasticConfigError(f"{key} must be finite")
            if value < 0:
                raise MeshtasticConfigError(f"{key} must be >= 0, got {value}")
        if isinstance(self.queue_send_max_attempts, bool):
            raise MeshtasticConfigError(
                "queue_send_max_attempts must be an int, got bool"
            )
        if not isinstance(self.queue_send_max_attempts, int):
            raise MeshtasticConfigError(
                f"queue_send_max_attempts must be an int, "
                f"got {type(self.queue_send_max_attempts).__name__}"
            )
        if self.queue_send_max_attempts <= 0:
            raise MeshtasticConfigError(
                f"queue_send_max_attempts must be > 0, "
                f"got {self.queue_send_max_attempts}"
            )
        if isinstance(self.queue_max_size, bool) or not isinstance(
            self.queue_max_size, int
        ):
            raise MeshtasticConfigError("queue_max_size must be a positive int")
        if self.queue_max_size <= 0:
            raise MeshtasticConfigError(
                f"queue_max_size must be > 0, got {self.queue_max_size}"
            )
        if isinstance(self.max_pending_ingress_callbacks, bool) or not isinstance(
            self.max_pending_ingress_callbacks, int
        ):
            raise MeshtasticConfigError(
                "max_pending_ingress_callbacks must be a positive int"
            )
        if self.max_pending_ingress_callbacks <= 0:
            raise MeshtasticConfigError(
                f"max_pending_ingress_callbacks must be > 0, "
                f"got {self.max_pending_ingress_callbacks}"
            )
        for field_name, value in (
            ("queue_warning_threshold_pct", self.queue_warning_threshold_pct),
            ("queue_critical_threshold_pct", self.queue_critical_threshold_pct),
            (
                "reconnect_backoff_initial_seconds",
                self.reconnect_backoff_initial_seconds,
            ),
            ("reconnect_backoff_max_seconds", self.reconnect_backoff_max_seconds),
            ("tcp_liveness_interval_seconds", self.tcp_liveness_interval_seconds),
            ("tcp_liveness_timeout_seconds", self.tcp_liveness_timeout_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise MeshtasticConfigError(f"{field_name} must be an int or float")
            if not math.isfinite(value):
                raise MeshtasticConfigError(f"{field_name} must be finite")
        if not 0 < self.queue_warning_threshold_pct < 100:
            raise MeshtasticConfigError(
                "queue_warning_threshold_pct must be > 0 and < 100"
            )
        if not 0 < self.queue_critical_threshold_pct < 100:
            raise MeshtasticConfigError(
                "queue_critical_threshold_pct must be > 0 and < 100"
            )
        if self.queue_warning_threshold_pct >= self.queue_critical_threshold_pct:
            raise MeshtasticConfigError(
                "queue_warning_threshold_pct must be less than "
                "queue_critical_threshold_pct"
            )
        if self.reconnect_backoff_initial_seconds <= 0:
            raise MeshtasticConfigError("reconnect_backoff_initial_seconds must be > 0")
        if self.reconnect_backoff_max_seconds < self.reconnect_backoff_initial_seconds:
            raise MeshtasticConfigError(
                "reconnect_backoff_max_seconds must be >= "
                "reconnect_backoff_initial_seconds"
            )
        if self.tcp_liveness_interval_seconds < 0:
            raise MeshtasticConfigError("tcp_liveness_interval_seconds must be >= 0")
        if self.tcp_liveness_timeout_seconds <= 0:
            raise MeshtasticConfigError("tcp_liveness_timeout_seconds must be > 0")
        if self.outbound_mode not in ("enabled", "listen_only"):
            raise MeshtasticConfigError(
                f"outbound_mode must be one of enabled/listen_only, "
                f"got {self.outbound_mode!r}"
            )
        if self.encrypted_action not in ("drop", "deferred"):
            raise MeshtasticConfigError(
                f"encrypted_action must be one of drop/deferred, "
                f"got {self.encrypted_action!r}"
            )
        if not isinstance(self.chat_portnums, frozenset):
            raise MeshtasticConfigError(
                f"chat_portnums must be a frozenset, "
                f"got {type(self.chat_portnums).__name__}"
            )
        if self.chat_portnums and not all(
            isinstance(p, str) for p in self.chat_portnums
        ):
            raise MeshtasticConfigError("chat_portnums must contain only strings")
        if not isinstance(self.disabled_portnums, frozenset):
            raise MeshtasticConfigError(
                f"disabled_portnums must be a frozenset, "
                f"got {type(self.disabled_portnums).__name__}"
            )
        if self.disabled_portnums and not all(
            isinstance(p, str) for p in self.disabled_portnums
        ):
            raise MeshtasticConfigError("disabled_portnums must contain only strings")
        if not isinstance(self.detection_sensor_relay, bool):
            raise MeshtasticConfigError(
                f"detection_sensor_relay must be a bool, "
                f"got {type(self.detection_sensor_relay).__name__}"
            )
        # --- origin_label ---
        if isinstance(self.origin_label, bool):
            raise MeshtasticConfigError("origin_label must be a str, got bool")
        if not isinstance(self.origin_label, str):
            raise MeshtasticConfigError(
                f"origin_label must be a str, "
                f"got {type(self.origin_label).__name__}"
            )
        if type(self.sync_timeout_ms) is not int or self.sync_timeout_ms <= 0:
            raise MeshtasticConfigError("sync_timeout_ms must be a positive integer")
        try:
            sync_seconds = self.sync_timeout_ms / 1000
        except OverflowError as exc:
            raise MeshtasticConfigError("sync_timeout_ms must be finite") from exc
        if self.connect_attempt_timeout_seconds is not None:
            watchdog = self.connect_attempt_timeout_seconds
            if isinstance(watchdog, bool) or not isinstance(watchdog, (int, float)):
                raise MeshtasticConfigError(
                    "connect_attempt_timeout_seconds must be an int or float, "
                    f"got {type(watchdog).__name__}"
                )
            try:
                finite = math.isfinite(watchdog)
            except OverflowError:
                finite = False
            if not finite:
                raise MeshtasticConfigError(
                    "connect_attempt_timeout_seconds must be finite"
                )
            if watchdog <= sync_seconds:
                raise MeshtasticConfigError(
                    "connect_attempt_timeout_seconds must be greater than the "
                    f"sync budget ({sync_seconds} seconds)"
                )
        # --- relay_prefix ---
        if isinstance(self.relay_prefix, bool):
            raise MeshtasticConfigError("relay_prefix must be a str or None, got bool")
        if self.relay_prefix is not None and not isinstance(self.relay_prefix, str):
            raise MeshtasticConfigError(
                f"relay_prefix must be a str or None, "
                f"got {type(self.relay_prefix).__name__}"
            )
        try:
            validate_relay_prefix(
                self.relay_prefix, truncatable=TRUNCATABLE_RELAY_LABELS
            )
        except ValueError as exc:
            raise MeshtasticConfigError(str(exc)) from exc
        return self

    def effective_connect_attempt_timeout_seconds(self) -> float:
        """Return the per-attempt construction watchdog in seconds.

        An omitted field selects ``max(60, sync_timeout_ms / 1000 + 20)``;
        an explicit value was already validated as finite and greater than
        the sync budget.
        """
        configured = self.connect_attempt_timeout_seconds
        if configured is not None:
            return float(configured)
        return max(
            _CONNECT_ATTEMPT_WATCHDOG_FLOOR_SECONDS,
            self.sync_timeout_ms / 1000 + _CONNECT_ATTEMPT_WATCHDOG_SYNC_MARGIN_SECONDS,
        )
