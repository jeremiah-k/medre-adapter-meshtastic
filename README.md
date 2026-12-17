# medre-adapter-meshtastic

The Meshtastic adapter for MEDRE.

Use the [Meshtastic setup guide](docs/setup.md) to prepare and test the connection.

## Install

Use [uv](https://docs.astral.sh/uv/getting-started/installation/) to install
MEDRE and this adapter in the same persistent tool environment:

```bash
uv tool install medre
medre adapters install meshtastic
```

On Windows, the package-changing command prints a uv command to run **after**
`medre.exe` exits, rather than replacing an executable still in use.
Adapter installation defaults to package-index requirements; existing saved
Git requests and catalogs are preserved. For fake smoke, guided route
creation, locked uv deployment projects, private Git sources, local checkouts,
and the same-environment requirement, see the
[MEDRE Getting Started guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/getting-started.md)
and the
[adapter-source guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/adapter-installation.md).
Neither MEDRE nor the adapter installs packages during runtime startup.

## Configure

Save a private `connections.yaml` with one real TCP instance. The common case
needs the connection type and the node host; the default TCP port is shown in
the setup guide's options:

```yaml
adapters:
  meshtastic:
    radio-a:
      connection_type: tcp
      host: meshtastic.local
routes: {}
```

Add another adapter instance (a second radio, or a different transport), then
build routes with guided configuration. Environment overrides use
`MEDRE_ADAPTER__<TOKEN>__<FIELD>`, for example
`MEDRE_ADAPTER__RADIO_A__SERIAL_PORT` for a serial node. For every option,
extra instances, and troubleshooting, see the
[Meshtastic setup guide](docs/setup.md).

Ready-made bridge templates that combine Meshtastic with MeshCore, Bitchat,
LXMF, Matrix, SimpleX Chat, Chatmail, and XMPP live in
[examples/README.md](examples/README.md).

### WebSocket transport

Supported `connection_type` values are `fake`, `tcp`, `serial`, `ble`, and
`websocket`. The WebSocket transport ships with the `mtjk` client library —
`websockets` is a base dependency, so no optional extra is involved. A URL
with no path defaults to `/api/v1/ws`, `websocket_ca` supplies a private CA
bundle for `wss://` endpoints, and the endpoint must stay dedicated to one
client. For the YAML example, TLS trust-store semantics, and the
single-client displacement rule, see the
[WebSocket setup guide](docs/setup.md#websocket-connectivity).

## Verify

Confirm the installed adapter and the saved configuration resolve:

```bash
medre adapters check --config connections.yaml
```

The setup guide's
[Verify](docs/setup.md#verify)
section shows the config check, a healthy start, health states, and delivery
semantics.

## Outbound pacing

The default message_delay_seconds is 2.2 seconds, leaving a margin above
current firmware's two-second phone-originated text limit. Shorter configured
intervals can cause RATE_LIMIT_EXCEEDED even when the SDK returns a packet ID.
Use a lower interval only with separately qualified firmware. A local transport
handoff is not proof of RF reception; verify delivery on an independent node.
The firmware rule is implemented in
[PhoneAPI.cpp](https://github.com/meshtastic/firmware/blob/master/src/mesh/PhoneAPI.cpp).

## Default relay attribution

Cross-transport messages sent to Meshtastic default to
`[MA] Alice/MatrixRoom: message` — the origin code of the source transport,
the first five display-name characters, and the resolved origin label (the
`/label` segment is omitted when no label resolved). The prefix shares the
227-byte UTF-8 budget with the body. Same-transport and unknown-origin
sources retain generic short-name attribution. Set `relay_prefix: ""` to
disable it or supply a custom generic template; omitted/null selects the
source-aware default.

Templates use generic variables such as `{sender}` and `{sender_short}`.
Because radio displays are constrained, the label variables `sender`,
`sender_short`, and `origin_label` also accept truncation suffixes:
`{sender3}` renders the first three Unicode code points of the sender
label (N must be at least 1). A numeric suffix on any other variable
passes through unchanged.

## Offline startup and recovery

An offline radio starts degraded instead of holding up the runtime, and its
lifetime recovery keeps retrying with capped backoff until the radio returns
or MEDRE stops; routes involving a started, degraded radio remain available,
and native handoff still requires independent RF qualification. Budgets, the
reconnect backoff fields, diagnostics, and shutdown limits are covered in the
[setup guide](docs/setup.md#offline-startup-and-recovery) and the
[connection lifecycle contract](docs/spec/connection-lifecycle.md).

## Development

See [contributing](CONTRIBUTING.md) for the shared Trunk quality gate and
uv-based editable development workflow. Transport internals and live smoke
procedures live in
[transport internals](docs/dev/transport-internals.md) and
[live validation](docs/dev/live-validation.md). Maintainer material — packaging
and provenance, ownership and imports, offline samples and diagnostics, tests,
fake smoke sources, coordinated CI, and the adapter contract — lives in
[adapter maintenance](docs/dev/adapter-maintenance.md).
