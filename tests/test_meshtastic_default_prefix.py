"""Compact default attribution and final wire-byte budgeting."""

from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from medre.core.events import CanonicalEvent, EventMetadata, NativeMetadata
from medre.core.rendering.renderer import RenderingContext

from medre.adapters.meshtastic.renderer import (
    MeshtasticRenderer,
    build_meshtastic_renderer,
)
from medre.config.adapters.meshtastic import MeshtasticConfig


def message(native, sender="!9f098838", text="Testing from medre"):
    return CanonicalEvent(
        event_id="prefix-proof",
        event_kind="message.created",
        schema_version=1,
        timestamp=datetime.now(timezone.utc),
        source_adapter="source",
        source_transport_id=sender,
        source_channel_id="3",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"body": text},
        metadata=EventMetadata(native=NativeMetadata(data=native)),
    )


@pytest.fixture
def renderer(monkeypatch):
    monkeypatch.setattr(
        "medre.adapters.meshtastic.renderer.project_source_fields",
        lambda *a, **kw: {
            "source_sender_label": "Bob Smith",
            "source_sender_short_label": "bobsmith",
            "source_sender_id": "@bobsmith:example.org",
            "source_platform": "matrix",
        },
    )
    return MeshtasticRenderer(configs={"target": MeshtasticConfig(adapter_id="target")})


async def render(renderer, body="Testing from Matrix"):
    return await renderer.render(
        message({}, sender="@bobsmith:example.org", text=body),
        RenderingContext(
            target_adapter="target",
            target_platform="meshtastic",
            target_channel="3",
            delivery_strategy="direct",
        ),
    )


async def test_default_tags_matrix_source_with_origin_code(renderer):
    result = await render(renderer)
    assert result.payload["text"] == "[MA] Bob S: Testing from Matrix"
    assert result.metadata["relay_prefix_rendered"] == "[MA] Bob S: "
    assert result.payload["channel_index"] == 3


async def test_default_prefix_counts_against_unicode_wire_budget(renderer):
    renderer._configs["target"] = replace(
        renderer._configs["target"], max_text_bytes=30
    )
    result = await render(renderer, "🌍" * 30)
    assert result.payload["text"] == "[MA] Bob S: " + "🌍" * 4
    assert len(result.payload["text"].encode("utf-8")) <= 30
    assert result.truncated


@pytest.mark.parametrize(
    "template,expected",
    [
        ("", "Testing from Matrix"),
        ("{sender_short}: ", "bobsmith: Testing from Matrix"),
    ],
)
async def test_explicit_prefix_and_disable_override_automatic(
    renderer, template, expected
):
    renderer._configs["target"] = replace(
        renderer._configs["target"], relay_prefix=template
    )
    assert (await render(renderer)).payload["text"] == expected


@pytest.mark.parametrize("platform,code", [("xmpp", "XM"), ("simplexchat", "SC")])
async def test_foreign_platforms_carry_their_origin_code(
    renderer, monkeypatch, platform, code
):
    monkeypatch.setattr(
        "medre.adapters.meshtastic.renderer.project_source_fields",
        lambda *a, **kw: {
            "source_platform": platform,
            "source_sender_short_label": "Alice",
        },
    )
    result = await render(renderer)
    assert result.payload["text"] == f"[{code}] Alice: Testing from Matrix"


@pytest.mark.parametrize("platform", [None, "custom", "meshtastic"])
async def test_unknown_and_same_transport_use_untagged_short_sender(
    renderer, monkeypatch, platform
):
    monkeypatch.setattr(
        "medre.adapters.meshtastic.renderer.project_source_fields",
        lambda *a, **kw: {
            "source_platform": platform,
            "source_sender_label": "Alice Waters",
            "source_sender_short_label": "Alice",
        },
    )
    assert (await render(renderer)).payload["text"] == "Alice: Testing from Matrix"


async def test_origin_label_joins_the_tagged_sender(renderer):
    tagged = await renderer.render(
        message({}, sender="@bobsmith:example.org", text="Testing from Matrix"),
        RenderingContext(
            target_adapter="target",
            target_platform="meshtastic",
            target_channel="3",
            delivery_strategy="direct",
            source_origin_label="East Relay",
        ),
    )
    assert tagged.payload["text"] == "[MA] Bob S/East Relay: Testing from Matrix"


async def test_empty_message_cannot_become_attribution_only(renderer):
    result = await render(renderer, "")
    assert result.payload["text"] == ""
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


async def test_utf8_budget_cannot_leave_only_attribution(renderer):
    renderer._configs["target"] = replace(
        renderer._configs["target"], max_text_bytes=len("[MA] Bob S: ") + 1
    )
    with pytest.raises(ValueError, match="no room for the message body"):
        await render(renderer, "🌍")


async def test_unusable_sender_leaves_no_prefix_metadata(renderer, monkeypatch):
    from medre.core.rendering.attribution import RelayAttribution

    monkeypatch.setattr(
        "medre.adapters.meshtastic.renderer.resolve_relay_attribution",
        lambda *args, **kwargs: RelayAttribution(
            source_platform="matrix",
            source_sender_label="\x07",
        ),
    )
    result = await render(renderer)
    assert result.payload["text"] == "Testing from Matrix"
    assert not any(key.startswith("relay_prefix_") for key in result.metadata)


def test_runtime_renderer_uses_config_default_for_missing_instance_config():
    runtime = SimpleNamespace(enabled=True, adapter_id="target", config=None)
    renderer = build_meshtastic_renderer(
        runtime_configs={"target": runtime},
        all_runtime_configs={},
        source_attribution={},
    )
    assert renderer is not None
    assert renderer._configs["target"].relay_prefix is None
