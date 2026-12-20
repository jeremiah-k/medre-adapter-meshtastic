"""Offline pins: edits and deletes never reach the Meshtastic outbound path.

The Meshtastic adapter declares ``edits="unsupported"`` and
``deletes="unsupported"``, and no typing sender port. Core's delivery
planner refuses those legs before any rendering or adapter handoff, so a
suppressed event must produce zero outbound packets. Reactions are
declared native for this adapter and are exercised elsewhere
(``test_meshtastic_reaction_prefix_parity.py``); they are not a negative
here.

Two layers pin the negative:

* **Plan refusal** — the capability decision and the resulting delivery
  plan are read from the real adapter's own declared capabilities. If the
  declaration ever opens an edit or delete leg, these pins fail before
  any packet is sent.
* **Outbound silence** — the event is driven through the full pipeline
  (routing, planning, rendering selection, adapter handoff) with the
  recording fake radio as the target. The pin asserts the skipped
  outcome and zero ``send_text`` calls on the fake client, so a
  regression that transmits a suppressed behaviour fails on the
  outbound-path observation.

Typing has no canonical event kind; its negative is pinned at the
decision surface the runtime builder enforces: the adapter declares no
typing capability and satisfies no ``TypingSender`` port, so a
``forward_typing`` route naming this adapter is refused at build time.
There is no outbound-path observation for typing because the adapter has
no typing outbound path at all.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest
from medre.core.contracts.typing import TypingSender
from medre.core.engine.pipeline import PipelineConfig, PipelineRunner
from medre.core.events import CanonicalEvent, EventMetadata
from medre.core.events.bus import EventBus
from medre.core.events.kinds import EventKind
from medre.core.planning.capability_decision import CapabilityDecisionResolver
from medre.core.planning.delivery_plan import DeliveryOutcome
from medre.core.planning.fallback_resolution import FallbackResolver
from medre.core.planning.relation_resolution import RelationResolver
from medre.core.rendering.renderer import RenderingPipeline
from medre.core.rendering.text import TextRenderer
from medre.core.routing import Route, Router, RouteSource, RouteTarget
from medre.core.storage.sqlite.storage import SQLiteStorage
from medre_meshtastic_tests.helpers.meshtastic import make_meshtastic_config

from medre.adapters.fakes.meshtastic import FakeMeshtasticAdapter
from medre.adapters.meshtastic.adapter import MeshtasticAdapter
from medre.adapters.meshtastic.renderer import MeshtasticRenderer

REAL_ADAPTER_ID = "mesh-pin-real"
TARGET_ID = "mesh-pin-target"
SOURCE_ID = "mesh-pin-source"
PIN_TIMESTAMP = datetime(2026, 1, 1, tzinfo=timezone.utc)

#: Suppressed canonical event kinds with the capability field that
#: refuses them. Meshtastic reactions are native and are pinned by the
#: reaction parity suite, not here.
SUPPRESSED_KINDS: list[tuple[str, str]] = [
    (EventKind.MESSAGE_EDITED, "edits"),
    (EventKind.MESSAGE_DELETED, "deletes"),
]


def _suppressed_event(event_kind: str) -> CanonicalEvent:
    """Build one canonical event of a suppressed kind for a Meshtastic target."""
    return CanonicalEvent(
        event_id=f"evt-pin-{event_kind.replace('.', '-')}",
        event_kind=event_kind,
        schema_version=1,
        timestamp=PIN_TIMESTAMP,
        source_adapter=SOURCE_ID,
        source_transport_id=SOURCE_ID,
        source_channel_id="0",
        parent_event_id=None,
        lineage=(),
        relations=(),
        payload={"body": "suppressed behaviour pin"},
        metadata=EventMetadata(),
    )


def _real_adapter() -> MeshtasticAdapter:
    """Build the unstarted real adapter whose capabilities the pins read."""
    return MeshtasticAdapter(
        make_meshtastic_config(adapter_id=REAL_ADAPTER_ID, connection_type="fake")
    )


class TestDeliveryPlanRefusal:
    """Core planning must refuse suppressed legs from this adapter's own
    declared capabilities."""

    @pytest.mark.parametrize(("event_kind", "capability_field"), SUPPRESSED_KINDS)
    async def test_capability_decision_skips_suppressed_kind(
        self, event_kind: str, capability_field: str
    ) -> None:
        """The resolver maps the event kind to the refusing capability
        field and a skip strategy."""
        adapter = _real_adapter()
        event = _suppressed_event(event_kind)
        decision = CapabilityDecisionResolver().decide(
            event, adapter._capabilities, target_adapter=adapter.adapter_id
        )
        assert decision.supported is False
        assert decision.delivery_strategy == "skip"
        assert decision.capability_level == "unsupported"
        assert decision.capability_field == capability_field
        assert decision.reason is not None
        assert capability_field in decision.reason

    @pytest.mark.parametrize(("event_kind", "capability_field"), SUPPRESSED_KINDS)
    async def test_delivery_plan_skips_suppressed_kind(
        self, event_kind: str, capability_field: str
    ) -> None:
        """The fallback resolver turns the refusal into a skip plan whose
        reason names the refusing capability."""
        adapter = _real_adapter()
        event = _suppressed_event(event_kind)
        target = RouteTarget(adapter=adapter.adapter_id, channel="0")
        plan = FallbackResolver().resolve_fallback(
            event, target, adapter._capabilities, route_id="pin-route", target_index=0
        )
        assert plan.primary_strategy.method == "skip"
        assert plan.capability_level == "unsupported"
        assert plan.capability_field == capability_field
        assert plan.capability_reason is not None
        assert capability_field in plan.capability_reason


class TestTypingPortAbsent:
    """Typing must stay unplumbed: no capability flag and no sender port.

    The runtime builder refuses a ``forward_typing`` route unless every
    named adapter satisfies :class:`TypingSender`. Pinning both the
    capability flag and the port absence pins that refusal to this
    adapter's own surface.
    """

    async def test_adapter_declares_no_typing_support(self) -> None:
        """The adapter is not a typing sender and declares typing False."""
        adapter = _real_adapter()
        assert adapter._capabilities.typing is False
        assert not isinstance(adapter, TypingSender)


async def _run_through_pipeline(
    event_kind: str, temp_storage: SQLiteStorage
) -> tuple[list[DeliveryOutcome], FakeMeshtasticAdapter]:
    """Drive one suppressed event through the full pipeline to the fake radio.

    The target is the recording fake adapter; the real renderer is
    registered for its platform exactly as production assembly does, so a
    regression that opens the leg renders and hands off instead of
    stopping at the planner.
    """
    target_config = make_meshtastic_config(adapter_id=TARGET_ID)
    target = FakeMeshtasticAdapter(target_config)
    route = Route(
        id="pin-route",
        source=RouteSource(
            adapter=SOURCE_ID,
            event_kinds=(event_kind,),
            channel="0",
        ),
        targets=[RouteTarget(adapter=TARGET_ID, channel="0")],
    )
    rendering = RenderingPipeline()
    rendering.register(
        MeshtasticRenderer(configs={TARGET_ID: target_config}), priority=50
    )
    rendering.register_adapter_platform(TARGET_ID, "meshtastic")
    rendering.register(TextRenderer(), priority=100)
    runner = PipelineRunner(
        PipelineConfig(
            storage=temp_storage,
            router=Router(routes=[route]),
            fallback_resolver=FallbackResolver(),
            relation_resolver=RelationResolver(storage=temp_storage),
            adapters={TARGET_ID: target},
            rendering_pipeline=rendering,
            event_bus=EventBus(),
        )
    )
    await runner.start()
    try:
        outcomes = await runner.handle_ingress(_suppressed_event(event_kind))
    finally:
        await runner.stop()
    return outcomes, target


class TestOutboundSilence:
    """A suppressed event destined for this adapter must end in a skipped
    outcome with zero outbound packets."""

    @pytest.mark.parametrize(("event_kind", "capability_field"), SUPPRESSED_KINDS)
    async def test_suppressed_event_sends_nothing(
        self,
        event_kind: str,
        capability_field: str,
        temp_storage: SQLiteStorage,
    ) -> None:
        """The pipeline records a plan-level skip and the fake radio
        observes no send call at all."""
        outcomes, target = await _run_through_pipeline(event_kind, temp_storage)
        assert len(outcomes) == 1
        outcome = outcomes[0]
        assert outcome.status == "skipped"
        assert outcome.error is not None
        assert outcome.error.startswith("capability_suppressed:")
        assert capability_field in outcome.error
        assert target.delivered_payloads == []
        assert target.fake_client.sent_packets == []
        assert target.fake_client.sent_count == 0
