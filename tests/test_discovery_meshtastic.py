"""Discovery contract for a separately installed MEDRE transport."""

from importlib.metadata import entry_points

from medre.adapter_registry import get_adapter_spec
from medre.adapter_spec import AdapterSpec


def test_adapter_entry_point() -> None:
    matches = [
        ep for ep in entry_points(group="medre.adapters") if ep.name == "meshtastic"
    ]
    assert len(matches) == 1
    spec = matches[0].load()()
    assert isinstance(spec, AdapterSpec)
    assert spec.transport == "meshtastic"
    assert spec.adapter.module == "medre.adapters.meshtastic.adapter"
    assert spec.config.module == "medre.config.adapters.meshtastic"
    assert get_adapter_spec("meshtastic") == spec


def test_adapter_spec_declares_websocket_setup_fields() -> None:
    spec = get_adapter_spec("meshtastic")
    assert spec is not None
    fields_by_name = {field.name: field for field in spec.native_setup_fields}

    assert "websocket" in fields_by_name["connection_type"].choices

    url_field = fields_by_name["websocket_url"]
    assert url_field.required is True
    assert url_field.active_when == ("connection_type", "websocket")

    ca_field = fields_by_name["websocket_ca"]
    assert ca_field.required is False
    assert ca_field.active_when == ("connection_type", "websocket")

    assert "websocket_url" in spec.support_endpoint_fields
    assert "websocket_ca" in spec.support_endpoint_fields
