# Meshtastic Transport Setup

Connect MEDRE to a Meshtastic node over TCP, serial, BLE, or WebSocket.
Use fake mode for development and tests that do not require a radio.

Ready-made bridge configurations that pair this adapter with other transports
are in the [configuration examples](../examples/README.md).

Install MEDRE and this adapter in the same environment first — see
[Install](../README.md#install). The adapter's pinned Meshtastic SDK (`mtjk`)
installs with it and supplies the `meshtastic` CLI. For fake smoke, guided
route creation, and alternative installation sources, see the
[MEDRE Getting Started guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/getting-started.md).

## Before you begin

### Prerequisites

| Requirement          | Details                                                                            |
| -------------------- | ---------------------------------------------------------------------------------- |
| Meshtastic node      | A radio node reachable over TCP, serial, BLE, or the WebSocket PhoneAPI            |
| Python               | 3.11 or later                                                                      |
| Package install      | Install the adapter in the MEDRE environment (see [Install](../README.md#install)) |
| Network access (TCP) | Your machine can reach the node's IP address on port 4403                          |
| Serial access        | USB cable connecting the node; user in `dialout` group on Linux                    |
| Radio channel        | A channel index (default 0) not used for critical or emergency communications      |

### Node Setup

#### TCP Connectivity (recommended)

Most Meshtastic nodes expose a TCP API when connected via WiFi or Ethernet. Default port: 4403.

1. Power on the node and connect it to your network.
1. Find the node's IP address (check the DHCP table).
1. Verify TCP connectivity:

   ```bash
   nc -zv meshtastic.local 4403
   ```

1. Optionally verify with the Meshtastic CLI supplied by the adapter. Use
   the appropriate environment (stop any MEDRE process owning the radio first):

   ```bash
   # Activated deployment project:
   meshtastic --host meshtastic.local --info
   # Persistent uv tool (POSIX):
   "$(uv tool dir)/medre/bin/meshtastic" --host meshtastic.local --info
   ```

   On Windows PowerShell:

   ```powershell
   & (Join-Path (uv tool dir) 'medre/Scripts/meshtastic.exe') --host meshtastic.local --info
   ```

   See [the same-environment SDK
   instructions](https://github.com/jeremiah-k/medre/blob/main/docs/ops/install.md#run-adapter-sdk-tools-in-the-same-environment).

#### Serial Connectivity

Connect the node via USB. The node appears as a serial device.

```bash
# Find the serial port
ls /dev/ttyUSB* /dev/ttyACM*

# Ensure serial port access
sudo usermod -aG dialout $USER
# Log out and back in
```

#### BLE Connectivity

BLE is a supported connection type but has not been validated against real hardware.

```bash
bluetoothctl scan on
# Note the MAC address of your Meshtastic node
```

#### Firmware Compatibility

The adapter distribution pins its Meshtastic SDK (`mtjk`) directly in its
package metadata, which also supplies the `meshtastic` CLI used above; the
installed adapter's declared pin is the version authority. If you encounter
protocol errors, upgrade the installed adapter and node firmware together,
then rerun the installed-SDK and local validation tiers.

## Set up

Install the adapter:

```bash
medre adapters install meshtastic
```

Create the radio instance with guided configuration — interactive prompts
that write a private YAML without contacting the radio:

```bash
medre config native --transport meshtastic --adapter-id radio-a --output connections.yaml
```

The prompts ask for the connection type and the fields it requires; the
default TCP port is shown in [Options](#options). Prefer a hand-written file?
Save a private `connections.yaml` instead; the common case needs the
connection type and the node host:

```yaml
adapters:
  meshtastic:
    radio-a:
      connection_type: tcp
      host: meshtastic.local
routes: {}
```

Add another adapter instance — a second radio, or a different transport — in
either of two ways:

- Guided: `medre config native --transport PROVIDER --adapter-id NEW_ID --config connections.yaml --output connections-2.yaml`
  prompts for the new instance only, then writes the complete configuration —
  existing instances included — to the new file; guided configuration never
  overwrites an existing file.
- Hand-written: append the second instance to `connections.yaml` yourself —
  beside `radio-a` for a second radio, or under its own transport key for any
  other installed provider.

Build routes with guided configuration, reading the file that holds both
instances (`connections-2.yaml` from the guided form, the edited
`connections.yaml` from the hand-written block):

```bash
medre config bridge --config connections-2.yaml --output bridge.yaml
```

The wizard selects both instances, maps conversations (the Meshtastic side
takes a channel number), and sets the message direction. For advanced options
or existing routes, see [guided
configuration](https://github.com/jeremiah-k/medre/blob/main/docs/ops/guided-configuration.md).
For complete bridge templates pairing Meshtastic with MeshCore, Bitchat,
LXMF, Matrix, SimpleX Chat, Chatmail, and XMPP, see
[examples/README.md](../examples/README.md).

### WebSocket connectivity

The WebSocket transport ships with the `mtjk` client library — `websockets`
is a base dependency, so no optional extra is involved. Use a node that
exposes the WebSocket PhoneAPI at `/api/v1/ws`. Set the WebSocket listener's
port if it differs from the URL scheme's default. Edit the radio instance in
your connections file:

```yaml
adapters:
  meshtastic:
    radio-a:
      connection_type: websocket
      websocket_url: wss://meshtastic.example.net:8443
routes: {}
```

A URL with no path uses `/api/v1/ws`. For a server whose certificate is signed
by a private CA, set `websocket_ca` to that CA bundle's path in the MEDRE
environment. When set, the bundle replaces the system trust store for this
connection.

Dedicate the endpoint to one client. A second client displaces the first with
close code 4001. MEDRE automatically reconnects, so two clients configured to
reconnect can repeatedly take the slot from each other.

The WebSocket interface is imported lazily at connect time and treats an
installed client library without WebSocket transport support as a broken
installation, raising an actionable error that directs an upgrade or
reinstall of the client library.

### Environment Overrides

Override an existing YAML adapter:

```bash
export MEDRE_ADAPTER__RADIO_A__SERIAL_PORT=/dev/ttyUSB0
```

Create an adapter entirely from env vars:

```bash
export MEDRE_ADAPTER__RADIO_A__TRANSPORT=meshtastic
export MEDRE_ADAPTER__RADIO_A__CONNECTION_TYPE=serial
export MEDRE_ADAPTER__RADIO_A__SERIAL_PORT=/dev/ttyUSB0
```

`MEDRE_MESHTASTIC_*` runtime config variables are unsupported. Use
`MEDRE_ADAPTER__<TOKEN>__<FIELD>`; see the
[MEDRE configuration
guide](https://github.com/jeremiah-k/medre/blob/main/docs/ops/configuration.md#environment-variable-overrides)
for the complete override contract.

## Verify

Check and run the bridge configuration saved by guided configuration:

```bash
medre config check --config bridge.yaml
medre routes plan --config bridge.yaml
medre run --config bridge.yaml
```

A healthy start logs `MeshtasticAdapter radio-a started (mode=tcp)` and
health settles at `healthy`. Configurations missing the fields required for
their connection type are rejected at load — see
[Configuration Validation](#configuration-validation).

### Health States

| State      | Meaning                                                                                                                                                                                                                      |
| ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `unknown`  | Adapter has not started, or has been stopped                                                                                                                                                                                 |
| `healthy`  | Adapter started successfully; client is connected                                                                                                                                                                            |
| `degraded` | Started adapter not fully ready: client not connected (initial connection settling, or reconnect recovery running after a lost transport), or client connected while inbound queue pressure is critical or the queue is full |
| `failed`   | Client exists but start did not complete (subscription failure)                                                                                                                                                              |

An offline radio reports `degraded` while its recovery loop keeps retrying —
see [Offline startup and recovery](#offline-startup-and-recovery).

### Delivery Semantics

#### Two-Phase Delivery

Meshtastic delivery is two-phase: `queued` (local queue acceptance) then `sent` (queue drain completed radio send). Neither `queued` nor `sent` means RF confirmation, remote-node receipt, or ACK.

- The queue is in-memory and non-durable across process restart.
- If the process crashes between phases, evidence correctly shows `queued` with no `sent` receipt.
- `sent` means the local node queued the packet for LoRa transmission. Remote receipt is unknown. Fire-and-forget.

#### Outbound Gate

When configured with `outbound_mode = "listen_only"`, outbound deliveries are suppressed before RF transmission. Suppressed deliveries appear as non-retryable adapter failures with detail `outbound suppressed: listen_only mode`.

#### Renderer Truncation

The renderer applies a UTF-8 byte budget of 227 bytes (`max_text_bytes=227` default) for outbound text. Messages exceeding this are truncated.

### Offline startup and recovery

An offline radio no longer holds up the runtime for the SDK's multi-minute
connection defaults. `sync_timeout_ms` (default `30000`) bounds the initial
connection wait and the native SDK connection/configuration phases: MEDRE
waits up to that budget, then reports the instance degraded while its owned
attempt and lifetime recovery continue in the background.

The first retry waits `reconnect_backoff_initial_seconds` (default `10`).
TCP, serial, and WebSocket double that delay on each failure, up to
`reconnect_backoff_max_seconds` (default `300`). BLE instead retries after
2, 4, 8, 16, 32, then 60 seconds, subject to the same configured maximum.
After six consecutive BLE retry watchdog expiries, the next delay follows
the doubling schedule, then fast retries restart at 2 seconds. Delays
include up to 25% jitter within their limits.

`connect_attempt_timeout_seconds` bounds the wait for one native connection,
including configuration. It defaults to the larger of 60 seconds or the
sync budget plus 20 seconds. If set, it must exceed `sync_timeout_ms / 1000`.
Expiry requests cancellation. If the SDK ignores it, MEDRE stays degraded
and waits for the old call and cleanup to finish before dialing again, even
after an adapter restart. A stuck call can also delay process exit.

Recovery continues until the radio returns or MEDRE stops. Invalid
configuration and missing dependencies still fail startup. See
[offline startup and recovery](../README.md#offline-startup-and-recovery) in
the README and the
[connection lifecycle contract](spec/connection-lifecycle.md) for ownership
and shutdown limits.

### Debugging BLE connections

If a BLE radio will not connect, enable the SDK's own BLE diagnostics
temporarily with logging overrides in your MEDRE configuration:

```yaml
logging:
  overrides:
    meshtastic.ble: DEBUG
    meshtastic.ble_interface: DEBUG
    bleak: DEBUG
```

The adapter pins `meshtastic.ble` and `meshtastic.ble_interface` to ERROR by
default, so a parent `meshtastic: DEBUG` alone does not expose them; the
dotted overrides above do. DEBUG output can include Bluetooth addresses,
GATT traffic, and packet payloads — remove the overrides again after
debugging. The adapter's own reconnect and watchdog warnings stay visible at
the normal level; see the
[connection lifecycle contract](spec/connection-lifecycle.md) for what it
logs itself.

Check for `meshtastic.ble` and `bleak.backends` DEBUG records during a
connection attempt. Reconnect logs show the retry delay and construction
time separately. Do not run `medre diagnostics --refresh-health` alongside
a live bridge: it starts another runtime that can compete for the radio.

## Options

| Key                                 | Default    | What it changes                                                                                       | When to touch it                                        |
| ----------------------------------- | ---------- | ----------------------------------------------------------------------------------------------------- | ------------------------------------------------------- |
| `port`                              | SDK (4403) | TCP port of the node API                                                                              | Non-default node port                                   |
| `serial_port`                       | unset      | Serial device path (required for `serial`)                                                            | Serial connections                                      |
| `ble_address`                       | unset      | BLE MAC address (required for `ble`)                                                                  | BLE connections                                         |
| `websocket_url`                     | unset      | WebSocket endpoint URL (`ws://` or `wss://`; required for `websocket`)                                | WebSocket connections                                   |
| `websocket_ca`                      | unset      | Optional custom CA bundle path for `wss://` WebSocket connections                                     | Custom TLS CA for `wss://` endpoints                    |
| `default_channel`                   | `0`        | Channel used for outbound channel messages                                                            | Routing on a non-zero channel                           |
| `channel_mapping`                   | empty      | Display-label map of channel index to channel name                                                    | Naming channels in attribution and diagnostics          |
| `outbound_mode`                     | `enabled`  | `listen_only` suppresses all outbound sends before RF transmission                                    | Receive-only monitoring                                 |
| `max_text_bytes`                    | `227`      | UTF-8 byte budget for rendered radio text                                                             | Longer payloads on LoRa                                 |
| `max_text_parts`                    | `1`        | Explicit long-message opt-in from 2 through 128; `1` keeps single-packet clipping                     | Multi-part delivery on capable links                    |
| `message_delay_seconds`             | `2.2`      | Minimum spacing between outbound messages                                                             | Congested channels                                      |
| `chat_portnums`                     | empty      | Portnums promoted to relay (non-direct messages only)                                                 | Relaying custom/app portnums alongside text             |
| `disabled_portnums`                 | empty      | Portnum blacklist; always wins over `chat_portnums`                                                   | Excluding a noisy or sensitive portnum                  |
| `detection_sensor_relay`            | `false`    | Master switch promoting detection-sensor packets when their portnum is also listed in `chat_portnums` | Relaying sensor alerts                                  |
| `encrypted_action`                  | `drop`     | `drop` discards encrypted packets; `deferred` counts them without admitting                           | Auditing encrypted traffic on a channel                 |
| `tcp_liveness_interval_seconds`     | `60.0`     | Seconds between TCP round-trip liveness probes; `0` disables                                          | Long-running TCP bridges keep the default               |
| `tcp_liveness_timeout_seconds`      | `30.0`     | Bound for each liveness probe                                                                         | Slow nodes                                              |
| `reconnect_backoff_initial_seconds` | `10.0`     | First session-level reconnect delay after a started adapter loses transport                           | Faster recovery on reliable links                       |
| `reconnect_backoff_max_seconds`     | `300.0`    | Maximum retry delay; fast BLE retries also cap at 60 seconds                                          | Limit the longest pause between retries                 |
| `startup_packet_drain_seconds`      | `15.0`     | Startup drain for relay-classified backlog; `0` disables                                              | Radios that replay queued packets on connect            |
| `startup_backlog_suppress_seconds`  | `5.0`      | Post-reconnect stale-`rxTime` tolerance; `0` disables the timestamp cutoff                            | Clock-synchronized radios or deliberate replay testing  |
| `sync_timeout_ms`                   | `30000`    | Initial connection wait and native SDK phase budget                                                   | Slow radios or long firmware restarts                   |
| `connect_attempt_timeout_seconds`   | unset      | Watchdog for one native construction attempt; default `max(60, sync budget + 20)` when unset          | Radios whose constructors ignore the SDK phase timeouts |
| `queue_send_max_attempts`           | `3`        | Send attempts per queued item before exhaustion                                                       | Lossy local links                                       |
| `queue_max_size`                    | `1024`     | Adapter-local outbound queue capacity                                                                 | Bursty outbound traffic                                 |
| `queue_warning_threshold_pct`       | `75.0`     | Utilization entering advisory `warning` pressure                                                      | Tuning queue alerts                                     |
| `queue_critical_threshold_pct`      | `90.0`     | Utilization degrading adapter health                                                                  | Tuning queue alerts                                     |
| `max_pending_ingress_callbacks`     | `100`      | Bound on inbound packets staged toward admission from the SDK reader thread                           | Sustained ingress bursts; default is provisional        |
| `origin_label`                      | empty      | Prefix identifying this origin on the other side                                                      | Labeling in mixed bridges                               |
| `relay_prefix`                      | unset      | Custom rendering template for relayed text                                                            | Custom presentation                                     |

With `relay_prefix` unset (the default), outbound text composes source-aware
attribution: known foreign platforms render as
`[<origin code>] {sender5}/{origin_label}: ` — for example
`[MA] Alice/MatrixRoom: message` for a Matrix source (the `/label` segment is
omitted when no label resolved) — while same-transport and unknown origins
render as `{sender_short}: `. An explicit empty string (`""`) disables
attribution; any other string is a custom template using the generic
variables documented in
[default relay attribution](../README.md#default-relay-attribution).
The prefix shares the 227-byte budget with the body.

Packet-routing options work together: `disabled_portnums` is a blacklist that
always wins; `chat_portnums` promotes listed portnums to relay but never
direct messages; `detection_sensor_relay` requires both the master switch and
the portnum in `chat_portnums`, and promoted sensor alerts bypass the
direct-message guard by design.

### Configuration Validation

`MeshtasticConfig.validate()` enforces:

| Connection type | Required fields               |
| --------------- | ----------------------------- |
| `fake`          | `adapter_id` only             |
| `tcp`           | `adapter_id`, `host`          |
| `serial`        | `adapter_id`, `serial_port`   |
| `ble`           | `adapter_id`, `ble_address`   |
| `websocket`     | `adapter_id`, `websocket_url` |

Invalid configurations raise `MeshtasticConfigError` before any connection attempt.

The startup drain and reconnect receive watermark behavior behind
`startup_packet_drain_seconds` and `startup_backlog_suppress_seconds` is
described in the
[transport internals](dev/transport-internals.md).

## Troubleshooting

Protocol errors after a firmware update point at the SDK pin; see
[Firmware Compatibility](#firmware-compatibility). Suppressed outbound
deliveries with detail `outbound suppressed: listen_only mode` are the
[outbound gate](#outbound-gate) working as configured. A healthy adapter
proves only the MEDRE-to-local-radio API round trip, never remote mesh peer
reachability.

### Known Limitations

1. **Fire-and-forget delivery.** `sent` means local node acceptance. No remote receipt confirmation.
2. **In-memory queue is non-durable.** Process crash loses queued items. Receipts in SQLite survive.
3. **Recovery is local-client supervision, not peer reachability.** TCP liveness proves the MEDRE↔local-radio API round trip only. A healthy adapter does not imply that any remote mesh peer is reachable.
4. **No ACK confirmation for broadcast sends.** Local send acceptance is not remote receipt confirmation.
5. **BLE not validated.** BLE connectivity is implemented but not exercised against real hardware.
6. **Single-channel operation.** Current validation covers text on a single channel index only.
7. **No inbound pubsub delivery proven at Docker level.** meshtasticd simulation mode may not relay packets between TCP clients.

### Sharing a room with MMRelay

MMRelay can share a Matrix room with a MEDRE deployment that owns its own
mesh. The full walkthrough — what each side sets, verification, privacy
notes, and account migration — lives in
[Sharing a room with
MMRelay](https://github.com/jeremiah-k/medre/blob/main/docs/ops/shared-rooms-with-mmrelay.md)
in the core MEDRE docs.

## Reference

- Connection mode construction, manual adapter wiring, startup and shutdown
  sequences, queue diagnostics, and packet classification:
  [transport internals](dev/transport-internals.md)
- [Guided
  configuration](https://github.com/jeremiah-k/medre/blob/main/docs/ops/guided-configuration.md)
  — the route builder used to connect two adapters

### See Also

- [Live validation](dev/live-validation.md) — live smoke test procedures
- [Diagnostics and
  evidence](https://github.com/jeremiah-k/medre/blob/main/docs/ops/diagnostics-and-evidence.md)
  — evidence provenance and bundle collection
- [Recovery and
  replay](https://github.com/jeremiah-k/medre/blob/main/docs/ops/recovery-and-replay.md)
  — crash recovery and replay
