"""Tests for MeshtasticConfig: valid/invalid configuration, validation
chaining, and edge cases.
"""

from __future__ import annotations

import os

import pytest

from medre.config.adapters.meshtastic import MeshtasticConfig
from medre.config.adapters.meshtastic_errors import MeshtasticConfigError


class TestMeshtasticConfigValid:
    """Valid MeshtasticConfig cases."""

    def test_minimal_valid_config(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        result = config.validate()
        assert result is config

    def test_all_fields_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-2",
            connection_type="tcp",
            host="192.168.1.100",
            port=4403,
            default_channel=1,
            message_delay_seconds=1.0,
        )
        result = config.validate()
        assert result.adapter_id == "mesh-2"
        assert result.connection_type == "tcp"
        assert result.host == "192.168.1.100"

    def test_fake_connection_type(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", connection_type="fake")
        assert config.validate() is config

    def test_serial_connection_type(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="serial",
            serial_port="/dev/ttyUSB0",
        )
        assert config.validate() is config

    def test_ble_connection_type(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="ble",
            ble_address="AA:BB:CC:DD:EE:FF",
        )
        assert config.validate() is config

    @pytest.mark.parametrize(
        "url",
        [
            "ws://radio.local",
            "ws://192.168.1.50:80/api/v1/ws",
            "wss://radio.local",
            "wss://radio.local:8443/api/v1/ws",
            "wss://[::1]:8443/api/v1/ws",
            "WSS://radio.local",
        ],
    )
    def test_websocket_connection_type(self, url: str) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url=url,
        )
        assert config.validate() is config

    def test_websocket_wss_with_ca_bundle(self, tmp_path) -> None:
        ca_path = tmp_path / "radio-ca.pem"
        ca_path.write_text(
            "-----BEGIN CERTIFICATE-----\nZm9v\n" "-----END CERTIFICATE-----\n"
        )
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url="wss://radio.local/api/v1/ws",
            websocket_ca=str(ca_path),
        )
        assert config.validate() is config
        assert config.websocket_url == "wss://radio.local/api/v1/ws"
        assert config.websocket_ca == str(ca_path)

    def test_fake_mode_retains_valid_wss_and_ca_fields(self, tmp_path) -> None:
        ca_path = tmp_path / "radio-ca.pem"
        ca_path.write_text(
            "-----BEGIN CERTIFICATE-----\nZm9v\n" "-----END CERTIFICATE-----\n"
        )
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="fake",
            websocket_url="wss://radio.local",
            websocket_ca=str(ca_path),
        )
        assert config.validate() is config

    def test_default_values(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.connection_type == "fake"
        assert config.default_channel == 0
        assert config.message_delay_seconds == 2.2
        assert config.sync_timeout_ms == 30000
        assert config.channel_mapping == {}
        assert config.ble_address is None
        assert config.websocket_url is None
        assert config.websocket_ca is None

    def test_validate_returns_self_for_chaining(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.validate() is config

    def test_ble_address_field_stored(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="ble",
            ble_address="AA:BB:CC:DD:EE:FF",
        )
        assert config.ble_address == "AA:BB:CC:DD:EE:FF"


class TestMeshtasticConfigInvalid:
    """Invalid MeshtasticConfig cases."""

    def test_empty_adapter_id_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="")
        with pytest.raises(MeshtasticConfigError, match="adapter_id"):
            config.validate()

    def test_invalid_connection_type_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", connection_type="wifi")
        with pytest.raises(MeshtasticConfigError, match="connection_type"):
            config.validate()

    def test_negative_message_delay_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", message_delay_seconds=-1.0)
        with pytest.raises(MeshtasticConfigError, match="message_delay_seconds"):
            config.validate()

    def test_zero_message_delay_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", message_delay_seconds=0.0)
        assert config.validate() is config

    def test_negative_default_channel_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", default_channel=-1)
        with pytest.raises(MeshtasticConfigError, match="default_channel"):
            config.validate()

    def test_tcp_without_host_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="tcp",
        )
        with pytest.raises(MeshtasticConfigError, match="host"):
            config.validate()

    def test_tcp_with_host_is_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="tcp",
            host="192.168.1.100",
        )
        assert config.validate() is config

    def test_config_error_is_also_value_error(self) -> None:
        config = MeshtasticConfig(adapter_id="")
        with pytest.raises(ValueError):
            config.validate()

    def test_ble_without_address_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="ble",
        )
        with pytest.raises(MeshtasticConfigError, match="ble_address"):
            config.validate()

    def test_ble_with_address_is_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="ble",
            ble_address="AA:BB:CC:DD:EE:FF",
        )
        assert config.validate() is config

    def test_serial_without_serial_port_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="serial",
        )
        with pytest.raises(MeshtasticConfigError, match="serial_port"):
            config.validate()

    def test_serial_with_blank_serial_port_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="serial",
            serial_port="",
        )
        with pytest.raises(MeshtasticConfigError, match="serial_port"):
            config.validate()

    def test_serial_with_serial_port_is_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="serial",
            serial_port="/dev/ttyUSB0",
        )
        assert config.validate() is config

    # -- websocket validation --

    def test_websocket_without_url_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
        )
        with pytest.raises(
            MeshtasticConfigError,
            match="websocket_url is required when connection_type is 'websocket'",
        ):
            config.validate()

    def test_websocket_with_empty_url_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url="",
        )
        with pytest.raises(MeshtasticConfigError, match="websocket_url is required"):
            config.validate()

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("http://radio.local", "ws:// or wss:// scheme"),
            ("https://radio.local", "ws:// or wss:// scheme"),
            ("tcp://radio.local:4403", "ws:// or wss:// scheme"),
            ("radio.local", "ws:// or wss:// scheme"),
            ("ws://", "must include a host"),
            ("wss://", "must include a host"),
            ("wss://:8443", "must include a host"),
            ("wss://radio.local:0", "invalid host or port"),
            ("wss://radio.local:99999", "invalid host or port"),
            ("wss://radio.local:notaport", "invalid host or port"),
            ("wss://[::1", "invalid host or port"),
            ("wss://user:pass@radio.local", "must not include credentials"),
            ("wss://:pass@radio.local", "must not include credentials"),
            ("wss://radio.local/api/v1/ws?token=1", "query string or fragment"),
            ("wss://radio.local/api/v1/ws#frag", "query string or fragment"),
            (" wss://radio.local", "whitespace or control characters"),
            ("wss://radio.local\n", "whitespace or control characters"),
            ("   ", "whitespace or control characters"),
        ],
    )
    def test_websocket_invalid_url_raises(self, url: str, expected: str) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url=url,
        )
        with pytest.raises(MeshtasticConfigError, match=expected):
            config.validate()

    def test_websocket_url_non_str_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url=123,  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="websocket_url must be a str or None, got int"
        ):
            config.validate()

    def test_websocket_ca_with_ws_scheme_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url="ws://radio.local",
            websocket_ca="/etc/ssl/radio-ca.pem",
        )
        with pytest.raises(
            MeshtasticConfigError,
            match="websocket_ca is only valid with a wss:// websocket_url",
        ):
            config.validate()

    def test_websocket_ca_without_websocket_url_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="fake",
            websocket_ca="/etc/ssl/radio-ca.pem",
        )
        with pytest.raises(
            MeshtasticConfigError,
            match="websocket_ca is only valid with a wss:// websocket_url",
        ):
            config.validate()

    @pytest.mark.parametrize("ca", ["", "   "])
    def test_websocket_ca_blank_raises(self, ca: str) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url="wss://radio.local",
            websocket_ca=ca,
        )
        with pytest.raises(
            MeshtasticConfigError,
            match="websocket_ca must be a non-empty path when set",
        ):
            config.validate()

    def test_websocket_ca_non_str_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url="wss://radio.local",
            websocket_ca=True,  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="websocket_ca must be a str or None, got bool"
        ):
            config.validate()

    def test_websocket_ca_missing_file_raises(self, tmp_path) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url="wss://radio.local",
            websocket_ca=str(tmp_path / "absent-ca.pem"),
        )
        with pytest.raises(
            MeshtasticConfigError,
            match="websocket_ca does not name an existing file",
        ):
            config.validate()

    @pytest.mark.skipif(
        not hasattr(os, "geteuid") or os.geteuid() == 0,
        reason="root and platforms without geteuid ignore POSIX permission bits",
    )
    def test_websocket_ca_unreadable_file_raises(self, tmp_path) -> None:
        ca_path = tmp_path / "radio-ca.pem"
        ca_path.write_text(
            "-----BEGIN CERTIFICATE-----\nZm9v\n" "-----END CERTIFICATE-----\n"
        )
        ca_path.chmod(0o000)
        config = MeshtasticConfig(
            adapter_id="mesh-1",
            connection_type="websocket",
            websocket_url="wss://radio.local",
            websocket_ca=str(ca_path),
        )
        with pytest.raises(
            MeshtasticConfigError,
            match="websocket_ca names a file that is not readable",
        ):
            config.validate()

    # -- startup_backlog_suppress_seconds validation --

    def test_startup_backlog_default_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.startup_backlog_suppress_seconds == 5.0
        assert config.validate() is config

    def test_startup_backlog_zero_is_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=0
        )
        assert config.validate() is config

    def test_startup_backlog_positive_int_is_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=10
        )
        assert config.validate() is config

    def test_startup_backlog_positive_float_is_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=2.5
        )
        assert config.validate() is config

    def test_startup_backlog_bool_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=True  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    def test_startup_backlog_false_bool_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=False  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    def test_startup_backlog_negative_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=-1.0
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    def test_startup_backlog_string_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds="5"  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    def test_startup_backlog_none_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=None  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    def test_startup_backlog_inf_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=float("inf")
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    def test_startup_backlog_negative_inf_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=float("-inf")
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    def test_startup_backlog_nan_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_backlog_suppress_seconds=float("nan")
        )
        with pytest.raises(
            MeshtasticConfigError, match="startup_backlog_suppress_seconds"
        ):
            config.validate()

    # -- startup_packet_drain_seconds validation --

    def test_startup_drain_default_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.startup_packet_drain_seconds == 15.0
        assert config.validate() is config

    def test_startup_drain_zero_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", startup_packet_drain_seconds=0)
        assert config.validate() is config

    def test_startup_drain_positive_int_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", startup_packet_drain_seconds=30)
        assert config.validate() is config

    def test_startup_drain_positive_float_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", startup_packet_drain_seconds=2.5)
        assert config.validate() is config

    def test_startup_drain_bool_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds=True  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_startup_drain_false_bool_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds=False  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_startup_drain_negative_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds=-1.0
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_startup_drain_string_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds="5"  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_startup_drain_none_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds=None  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_startup_drain_inf_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds=float("inf")
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_startup_drain_negative_inf_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds=float("-inf")
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_startup_drain_nan_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", startup_packet_drain_seconds=float("nan")
        )
        with pytest.raises(MeshtasticConfigError, match="startup_packet_drain_seconds"):
            config.validate()

    def test_max_text_bytes_bool_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", max_text_bytes=True)  # type: ignore[arg-type]
        with pytest.raises(MeshtasticConfigError, match="max_text_bytes"):
            config.validate()

    def test_max_text_bytes_string_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", max_text_bytes="227")  # type: ignore[arg-type]
        with pytest.raises(MeshtasticConfigError, match="max_text_bytes"):
            config.validate()

    def test_max_text_bytes_negative_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", max_text_bytes=-1)
        with pytest.raises(MeshtasticConfigError, match="max_text_bytes"):
            config.validate()

    def test_max_text_bytes_zero_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", max_text_bytes=0)
        assert config.validate() is config

    # -- queue_send_max_attempts validation --

    def test_queue_send_max_attempts_default_is_3(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.queue_send_max_attempts == 3

    def test_queue_send_max_attempts_positive_int_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", queue_send_max_attempts=5)
        assert config.validate().queue_send_max_attempts == 5

    def test_queue_send_max_attempts_bool_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", queue_send_max_attempts=True  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="queue_send_max_attempts"):
            config.validate()

    def test_queue_send_max_attempts_string_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", queue_send_max_attempts="3"  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="queue_send_max_attempts"):
            config.validate()

    def test_queue_send_max_attempts_zero_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", queue_send_max_attempts=0)
        with pytest.raises(MeshtasticConfigError, match="queue_send_max_attempts"):
            config.validate()

    def test_queue_send_max_attempts_negative_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", queue_send_max_attempts=-1)
        with pytest.raises(MeshtasticConfigError, match="queue_send_max_attempts"):
            config.validate()

    # -- max_pending_ingress_callbacks validation --

    def test_max_pending_ingress_callbacks_default_is_100(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.max_pending_ingress_callbacks == 100

    def test_max_pending_ingress_callbacks_positive_int_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", max_pending_ingress_callbacks=1)
        assert config.validate().max_pending_ingress_callbacks == 1

    def test_max_pending_ingress_callbacks_bool_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", max_pending_ingress_callbacks=True  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="max_pending_ingress_callbacks"
        ):
            config.validate()

    def test_max_pending_ingress_callbacks_string_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", max_pending_ingress_callbacks="100"  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="max_pending_ingress_callbacks"
        ):
            config.validate()

    def test_max_pending_ingress_callbacks_zero_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", max_pending_ingress_callbacks=0)
        with pytest.raises(
            MeshtasticConfigError, match="max_pending_ingress_callbacks"
        ):
            config.validate()

    def test_max_pending_ingress_callbacks_negative_raises(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", max_pending_ingress_callbacks=-1)
        with pytest.raises(
            MeshtasticConfigError, match="max_pending_ingress_callbacks"
        ):
            config.validate()

    # -- outbound_mode validation --

    def test_outbound_mode_default_is_enabled(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.outbound_mode == "enabled"

    def test_outbound_mode_enabled_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", outbound_mode="enabled")
        assert config.validate() is config
        assert config.outbound_mode == "enabled"

    def test_outbound_mode_listen_only_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", outbound_mode="listen_only")
        assert config.validate() is config
        assert config.outbound_mode == "listen_only"

    def test_outbound_mode_invalid_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", outbound_mode="disabled"  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="outbound_mode"):
            config.validate()

    # -- encrypted_action validation --

    def test_encrypted_action_default_is_drop(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.encrypted_action == "drop"

    def test_encrypted_action_drop_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", encrypted_action="drop")
        assert config.validate().encrypted_action == "drop"

    def test_encrypted_action_deferred_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", encrypted_action="deferred")
        assert config.validate().encrypted_action == "deferred"

    def test_encrypted_action_invalid_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", encrypted_action="allow"  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="encrypted_action"):
            config.validate()

    # -- chat_portnums validation --

    def test_chat_portnums_default_is_empty_frozenset(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.chat_portnums == frozenset()

    def test_chat_portnums_frozenset_strings_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", chat_portnums=frozenset({"1", "3"})
        )
        assert config.validate().chat_portnums == frozenset({"1", "3"})

    def test_chat_portnums_set_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", chat_portnums={"1"}  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="chat_portnums"):
            config.validate()

    def test_chat_portnums_list_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", chat_portnums=["1"]  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="chat_portnums"):
            config.validate()

    def test_chat_portnums_non_string_items_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", chat_portnums=frozenset({1, 2})  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="chat_portnums"):
            config.validate()

    # -- disabled_portnums validation --

    def test_disabled_portnums_default_is_empty_frozenset(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.disabled_portnums == frozenset()

    def test_disabled_portnums_frozenset_strings_valid(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", disabled_portnums=frozenset({"66", "67"})
        )
        assert config.validate().disabled_portnums == frozenset({"66", "67"})

    def test_disabled_portnums_set_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", disabled_portnums={"66"}  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="disabled_portnums"):
            config.validate()

    def test_disabled_portnums_list_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", disabled_portnums=["66"]  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="disabled_portnums"):
            config.validate()

    def test_disabled_portnums_non_string_items_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", disabled_portnums=frozenset({66})  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="disabled_portnums"):
            config.validate()

    # -- detection_sensor_relay validation --

    def test_detection_sensor_relay_default_is_false(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.detection_sensor_relay is False

    def test_detection_sensor_relay_true_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", detection_sensor_relay=True)
        assert config.validate().detection_sensor_relay is True

    def test_detection_sensor_relay_false_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", detection_sensor_relay=False)
        assert config.validate().detection_sensor_relay is False

    def test_detection_sensor_relay_int_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", detection_sensor_relay=1  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="detection_sensor_relay"):
            config.validate()

    def test_detection_sensor_relay_string_raises(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", detection_sensor_relay="true"  # type: ignore[arg-type]
        )
        with pytest.raises(MeshtasticConfigError, match="detection_sensor_relay"):
            config.validate()

    # -- origin_label validation --

    def test_origin_label_default_is_empty_string(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.origin_label == ""

    def test_origin_label_empty_string_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", origin_label="")
        assert config.validate().origin_label == ""

    def test_origin_label_valid_string_accepted(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", origin_label="Meshtastic Node Alpha"
        )
        assert config.validate().origin_label == "Meshtastic Node Alpha"

    def test_origin_label_bool_true_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", origin_label=True  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="origin_label must be a str, got bool"
        ):
            config.validate()

    def test_origin_label_bool_false_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", origin_label=False  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="origin_label must be a str, got bool"
        ):
            config.validate()

    def test_origin_label_int_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", origin_label=42  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="origin_label must be a str, got int"
        ):
            config.validate()

    def test_origin_label_none_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", origin_label=None  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="origin_label must be a str, got NoneType"
        ):
            config.validate()

    # -- relay_prefix validation --

    def test_relay_prefix_default_is_none(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1")
        assert config.relay_prefix is None
        assert config.validate() is config

    def test_relay_prefix_none_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", relay_prefix=None)
        assert config.validate() is config
        assert config.relay_prefix is None

    def test_relay_prefix_empty_string_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", relay_prefix="")
        assert config.validate() is config
        assert config.relay_prefix == ""

    def test_relay_prefix_custom_template_is_valid(self) -> None:
        config = MeshtasticConfig(adapter_id="mesh-1", relay_prefix="{sender5}[M]: ")
        assert config.validate() is config
        assert config.relay_prefix == "{sender5}[M]: "

    def test_relay_prefix_bool_true_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", relay_prefix=True  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="relay_prefix must be a str or None, got bool"
        ):
            config.validate()

    def test_relay_prefix_bool_false_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", relay_prefix=False  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="relay_prefix must be a str or None, got bool"
        ):
            config.validate()

    def test_relay_prefix_int_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", relay_prefix=5  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="relay_prefix must be a str or None, got int"
        ):
            config.validate()

    def test_relay_prefix_float_rejected(self) -> None:
        config = MeshtasticConfig(
            adapter_id="mesh-1", relay_prefix=1.5  # type: ignore[arg-type]
        )
        with pytest.raises(
            MeshtasticConfigError, match="relay_prefix must be a str or None, got float"
        ):
            config.validate()


@pytest.mark.parametrize(
    "field", ["startup_packet_drain_seconds", "startup_backlog_suppress_seconds"]
)
@pytest.mark.parametrize("value", [10**400, -(10**400)])
def test_startup_window_rejects_unrepresentable_integer(field: str, value: int) -> None:
    config = MeshtasticConfig(adapter_id="mesh-1", **{field: value})
    with pytest.raises(MeshtasticConfigError, match=f"{field} must be finite"):
        config.validate()


@pytest.mark.parametrize("watchdog", [None, 60.0])
def test_sync_timeout_must_fit_a_watchdog_deadline(watchdog) -> None:
    config = MeshtasticConfig(
        adapter_id="mesh-1",
        sync_timeout_ms=10**400,
        connect_attempt_timeout_seconds=watchdog,
    )
    with pytest.raises(MeshtasticConfigError, match="sync_timeout_ms"):
        config.validate()


@pytest.mark.parametrize(
    "value",
    [True, False, "60", 29.9, float("nan"), float("inf"), 10**400, 0, -1, 30],
)
def test_connect_attempt_timeout_rejects_invalid(value: object) -> None:
    """Explicit watchdog values must be finite numbers greater than the sync budget."""
    config = MeshtasticConfig(
        adapter_id="mesh-1", connect_attempt_timeout_seconds=value
    )
    with pytest.raises(MeshtasticConfigError, match="connect_attempt_timeout_seconds"):
        config.validate()


def test_connect_attempt_timeout_default_is_valid() -> None:
    """Omitting the field selects the 60s floor or sync+20, whichever is larger."""
    config = MeshtasticConfig(adapter_id="mesh-1").validate()
    assert config.connect_attempt_timeout_seconds is None
    assert config.effective_connect_attempt_timeout_seconds() == 60.0

    long_sync = MeshtasticConfig(adapter_id="mesh-1", sync_timeout_ms=90_000).validate()
    assert long_sync.effective_connect_attempt_timeout_seconds() == 110.0


def test_connect_attempt_timeout_explicit_value_is_kept() -> None:
    config = MeshtasticConfig(
        adapter_id="mesh-1", connect_attempt_timeout_seconds=90.0
    ).validate()
    assert config.effective_connect_attempt_timeout_seconds() == 90.0
