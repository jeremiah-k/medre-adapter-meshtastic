# Meshtastic connection lifecycle

## Initial connection

The session MUST run native interface construction outside the asyncio event
loop. The positive integer sync_timeout_ms setting (default 30000) bounds the
initial asynchronous wait in milliseconds and supplies the SDK connection and
configuration phase timeouts. TCP socket connection and WebSocket open
handshakes use the smaller of that budget and ten seconds.

An unavailable transport or an expired initial wait MUST leave the adapter
started and degraded, with recovery supervision active. Other adapters can then
start, and routes involving this instance remain eligible. Invalid configuration,
missing native dependencies (including an absent WebSocket transport
module), and initial callback setup errors remain startup failures.

If the native client disconnects before subscription, including while
receive-readiness hooks run, the session MUST retire it and enter degraded
recovery. A client already known to be dead MUST NOT arm those hooks. A
hook or subscription failure is not itself evidence of a disconnect.

Active admin-channel liveness probing applies only to `connection_type: tcp`,
where socket keepalive cannot reliably detect half-open peers on operational
timescales. WebSocket sessions rely on the client library's own ping/pong
keepalive (a ping every 20 seconds with a hard pong-timeout deadline) and
close-code failure signaling (such as close code 4001 when another client
replaces the session), which publish `meshtastic.connection.lost` and drive the
session reconnect loop directly.

The radio accepts one WebSocket client at a time, so a reconnect following
close code 4001 takes the slot back from the replacing client and two
competing clients can displace each other. The capped reconnect backoff
(starting at `reconnect_backoff_initial_seconds`, ceiling
`reconnect_backoff_max_seconds`) bounds how often either side retries.
Operators sharing the radio with another WebSocket client, such as a phone
app, should expect this contention rather than a permanent yield.

## Recovery ownership

Expiry of the initial wait MUST NOT launch a competing constructor. The session
MUST retain and adopt that attempt if it succeeds, or enter capped lifetime
retries after it fails. Transport recovery MUST stop when session shutdown begins.

A client completing after its async owner is cancelled MUST be closed instead
of adopted, and late constructor errors MUST be consumed. Stopping before the
recovery supervisor first runs MUST retain the same cleanup guarantee.

Recovery MUST NOT launch a new construction while a previous attempt's native
worker or queued disposal is still unresolved. Until that retirement barrier
settles, the loop holds — no constructor, no queued retry, no attempt
increment — and reports the hold with a throttled warning. Client closes run
off the event loop on the session's dedicated single-worker lifecycle worker
without an adapter-imposed close timeout, and the retirement future settles
only after the SDK close call returns. A close that outlives the session stop
deadline therefore holds the retirement barrier and blocks redial until it
returns; the stop deadline bounds how long shutdown waits and keeps the event
loop responsive, but it neither cancels the SDK close nor guarantees process
exit. The lifecycle executor is fenced before shutdown releases it without
waiting, so queued disposals keep running.
The same barrier MUST survive a stopped, failed, or cancelled start.
Restart may return degraded while waiting; neither the restart nor its
supervisor may bypass a still-running native operation. Waiting for an old
session's retirement MUST NOT consume a new construction watchdog.

The retirement fence is per `MeshtasticAdapter` instance. Each instance
exposes its pending native retirement future through its public `retirement`
property, covering the active session and any retained prior-session close;
the property is `None` when no retirement is pending. Callers replacing an
adapter for the same radio MUST await the prior instance's retirement before
starting the replacement; no global or cross-instance fence is provided.

Python cancellation cannot forcibly terminate a blocking SDK thread. The native
SDK phase limits bound ordinary attempts; a malfunctioning dependency that
ignores them can delay executor or process teardown. The startup deadline is an
async wait budget, not a guarantee that every native phase has terminated.

## Construction watchdog

Every native construction attempt — the initial connection and every retry —
runs inside an intrinsically timed watchdog,
`connect_attempt_timeout_seconds`. The deadline is created once per attempt at
its actual launch; the startup observation window (bounded by
`sync_timeout_ms`) observes the attempt without cancelling it, so expiry of
either bound MUST NOT duplicate construction. The watchdog default is
`max(60, sync_timeout_ms / 1000 + 20)` seconds; an explicit value must be
finite and greater than the sync budget. Only the watchdog's own expiry is
translated (into a retryable failure); external cancellation, SDK exceptions,
and fatal configuration or missing-dependency errors keep their identities.

An abandoned attempt MUST have its late client closed
on the lifecycle worker when abandonment precedes publication, or by exactly
one queued off-loop disposal when a result was already published; the two
outcomes are decided atomically. Session shutdown waits — within one absolute
budget shared by every teardown stage — for actual native completion and any
queued disposal, reports unresolved retirement, and then bounds adapter
shutdown, not process exit.

## Health and delivery

Health MUST report degraded while disconnected and healthy after the connection
is restored, subject to existing queue-pressure diagnostics. Recovery MUST NOT
turn a queued or failed delivery into confirmed RF receipt. Core retry and native
handoff evidence retain their existing meanings and limits.

When the ordinary bounded send retry path exhausts its attempts and the last
error classifies as a native connection loss — `ConnectionError`/`OSError`
(including `TimeoutError`) or the BLE client's own `BLEError` with kind
`WRITE_ERROR`, directly or as the cause of a transient `MeshtasticSendError`
— with the last attempt's client and generation still current on a started,
real-transport session that is neither stopping nor already recovering, the
session schedules its reconnect recovery directly. Permanent failures,
generic errors, guarded-send cancellation and staleness, fake mode, and
post-stop exhaustion MUST NOT schedule recovery this way. A real-transport
session without a client MUST NOT report a send success.

## Native construction during interpreter shutdown

Cancellation MUST mark a pending constructor result as abandoned independently
of its asyncio wrapper. A client returned after abandonment MUST be closed in
the native thread, even when event-loop shutdown has cancelled that wrapper.
A result published before cancellation MUST be retired exactly once by the
retained disposer. Neither path may activate a stopped session.

An outstanding native constructor MUST be reported when session shutdown leaves
it running. Coroutine cancellation does not terminate the SDK's synchronous
constructor; interpreter exit may await its timeout. Hard process-exit bounds
require an SDK-supported cancellation mechanism or an owned process boundary.

### Cooperative SDK construction cancellation

For SDK constructors that explicitly declare keyword-capable `cancelEvent`, the session passes
its invocation-owned abandonment event. Cancelling the construction coroutine
sets this event before late-result retirement. The event MUST NOT be retained as
session-wide cancellation state or reused for another attempt. SDKs without this
parameter retain the late-client disposal path. Native operations that do not
observe the event can still delay interpreter exit; the host does not claim to
terminate a thread.

## Recovery cadence and native diagnostics

The first delay after transport loss is the jittered
`reconnect_backoff_initial_seconds` (default 10 seconds), floored at its
configured value. TCP, serial, and WebSocket retain exponential backoff to
`reconnect_backoff_max_seconds` (default 300 seconds).

BLE recovery follows MMRelay's two-stage pattern. After the first delay,
fast inner retries wait 2, 4, 8, 16, 32, then 60 seconds, capped at
`min(60, reconnect_backoff_max_seconds)`. The configured initial delay
is not a floor for these inner retries. Jitter
stays at ±25% of the base delay (the 2-second step spans 1.5–2.5 seconds),
every delay clamps to its applicable ceiling, and the exponent is bounded
before it is computed. Recovery MUST continue until connected or stopped.

After six consecutive BLE retry watchdog expiries, one delay is taken from
the advancing outer curve — the initial value doubling to the configured
ceiling. The next inner retry starts again at two seconds. The retry counter
does not reset at rollover. mtjk's configuration-phase timeout
surfaces as `MeshInterfaceError`, not `TimeoutError`, so only the session's
own watchdog expiry counts as a true timeout; any non-timeout failure resets
the consecutive count. Consecutive attempts reset on success; the cumulative
attempt count is retained. Retained startup attempts that are adopted do not
count as launched retries. Reconnect warnings name the stage of the delay
they announce (`initial-backoff`, `fast-retry`, `outer-rollover`, or
`backoff` for later non-BLE delays), and
attempt success/failure lines include the attempt's construction duration.

Diagnostics add `last_connect_attempt_duration_ms`: one launch→terminal
construction duration per attempt, recorded once, excluding backoff and
close time. The startup observation window expiring is not a completed
attempt.

The adapter MUST retain its actionable reconnect warnings. Its declared SDK
logging defaults suppress duplicate warning-level BLE connection tracebacks;
ERROR records remain visible. Explicit `logging.overrides` for
`meshtastic.ble`, `meshtastic.ble_interface`, or `bleak` MUST take
precedence, allowing DEBUG diagnostics; the adapter pins the two
`meshtastic` BLE loggers to ERROR, so a parent `meshtastic: DEBUG` alone
does not expose them. DEBUG output can expose Bluetooth addresses, GATT
traffic, and packet payloads, and is meant to be removed after debugging.
This log policy MUST NOT convert an unavailable host controller into a permanent
adapter failure or change Bluetooth power or pairing state.

## Reconnect receive watermark

A radio can hold undelivered packets in its FROMRADIO queue across a transport
drop and hand the whole queue to the next successful connection. Judged against
the original startup baselines, that queued pre-reconnect traffic could relay as
fresh. The adapter therefore records a receive-ready watermark — a wall-clock
epoch and a monotonic arm time — for every connection generation the session
installs, before that client can subscribe or dispatch receive callbacks.

The wall-clock `rxTime` gate judges each packet against the watermark of its own
captured generation instead of the original startup epoch, with
`startup_backlog_suppress_seconds` (default 5.0; `0` disables) as the cutoff
tolerance. The semantics per timestamp class are explicit:

- A valid `rxTime` older than the current generation's cutoff is suppressed as
  queue backlog, permanently within that generation.
- On a replacement generation, a valid `rxTime` at or after the cutoff is
  eligible for relay immediately, including while the monotonic window below
  is open, subject to ordinary admission and generation ownership. A reconnect
  never spends a blind content-independent drain on live packets.
- A missing or malformed `rxTime` cannot prove age. During the short monotonic
  bootstrap window armed on every installation after successful initial setup,
  such packets are dropped and counted; after lazy expiry of the window they
  relay, because their age cannot be judged. This bounds the unprovable-case
  loss to a few seconds per reconnect episode instead of leaving queue backlog
  a permanent blind spot.
- A future `rxTime` is never suppressed. The local radio is trusted
  infrastructure; a timestamp ahead of the host clock is treated as clock skew,
  not stale backlog. Honest limit: queue backlog on a radio whose clock runs
  ahead of the host by more than the tolerance is indistinguishable from live
  traffic by `rxTime` and relays.
- A radio clock trailing the host by more than the tolerance can have genuinely
  fresh packets suppressed. `startup_backlog_suppress_seconds` doubles as the
  skew tolerance; the same failure class exists at the initial connection.

Repeated reconnects record a fresh watermark and arm a fresh window per
generation; loss stays bounded per episode. A constructor failure records no
watermark. An activation whose callback subscription or node refresh fails can
record a watermark, but the failed generation is retired and cannot authorize
subsequent publication. A retry before initial setup succeeds remains an initial
attempt and receives the initial drain, not a reconnect bootstrap. A pending
degraded start installs no client and spends neither the watermark nor any
window. Stop and start reset the watermark history and
evidence counters with the rest of the connect-window state.

The bootstrap window is fixed at five seconds and shares the startup drain's
operator opt-out: `startup_packet_drain_seconds == 0` disables the window as
well as the initial drain, keeping the connect-window drop family on one
switch. No new configuration key is introduced. The initial-connect startup
drain remains content-independent and is armed before the first receive
subscription (including initial setup retries). It is retired on a transparent
reconnect even if its deadline has not elapsed; it is never re-armed on a
replacement generation.

On the first relay packet that reaches its gate at or after expiry, the owning
generation emits one INFO completion line with the window's drop count. An idle
or retired generation need not emit a completion summary. Each in-window drop
logs at DEBUG with the suppression log format. Diagnostics add
`receive_ready_generation` (latest recorded activation watermark, not a health
or successful-subscription claim),
`reconnect_backlog_packets_dropped` (cumulative unprovable-age drops), and
`reconnect_receive_bootstrap_seconds` (the fixed window length). A late hook
from a retired adapter lifecycle MUST NOT record a watermark or arm a window.

## Native health observations

The adapter MUST report completed native health changes through the runtime's
optional `AdapterContext.report_health` sink when available. Explicit probes and
native notifications MUST use the same readiness calculation. Reports MUST be
bound to the started adapter lifetime; stop and replacement MUST retire their
callbacks. Observer exceptions MUST NOT interrupt native lifecycle or delivery.
Contexts without the optional sink MUST retain explicit-probe compatibility.

Connection loss and owned client replacement MUST update retained health.
Queue transitions into and out of critical/full pressure MUST also update it;
connectivity alone MUST NOT hide critical queue pressure. Native health MUST NOT
imply independent RF reception or change paced submission ownership.
