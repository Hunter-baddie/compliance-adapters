# horizon-listener

> **Naming note:** despite its name, this package does **not** consume the
> Horizon REST/SSE API. It polls **Soroban RPC `getEvents`** for contract
> events (cursor-based polling, no persistent stream). Configure it with a
> Soroban RPC URL (e.g. `STELLAR_RPC_URL=https://soroban-testnet.stellar.org`),
> not a Horizon URL. A rename (e.g. to `@compliance-adapters/event-listener`
> with this name kept as a deprecation alias) is tracked as a follow-up; see
> the discussion linked from the issue tracker.

An example/reference service that polls Soroban RPC for contract events emitted
by the `denylist-gate` and `allowlist-token` contracts, logs them, and
re-emits them to a webhook. Soroban RPC's `getEvents` is a cursor-based polling
API — there is no persistent server-sent-events stream for contract events at
that layer — so this package polls on an interval and tracks a cursor between
calls rather than holding open a live connection. "Reconnect" here means the
polling loop hit an error (RPC unreachable, rate-limited, cursor expired) and
backed off before retrying, not a literal TCP reconnect. This package
demonstrates the integration pattern app developers would build on top of;
it is not itself a production event pipeline.

## Architecture

```mermaid
flowchart LR
  subgraph Chain["Stellar / Soroban"]
    DG["denylist-gate<br/>(contract)"]
    AT["allowlist-token<br/>(contract)"]
  end

  subgraph Listener["horizon-listener"]
    RPC["RpcEventSource<br/>(getEvents polling)"]
    HL["HorizonListener<br/>(cursor, backoff,<br/>concurrency, metrics)"]
    WH["HttpWebhookSender<br/>(HMAC signing,<br/>batching, retries)"]
  end

  subgraph Downstream["Downstream consumers"]
    Hook["Webhook receiver"]
  end

  subgraph Siblings["Sibling packages"]
    Oracle["oracle<br/>(price feeds)"]
    Auth["auth<br/>(credential /<br/>session checks)"]
  end

  DG -- "contract events" --> RPC
  AT -- "contract events" --> RPC
  RPC --> HL
  HL -- "onEvent" --> WH
  WH -- "POST + X-Signature" --> Hook

  Oracle -. "reads same contracts" .-> Chain
  Auth -. "gates access to<br/>listener / webhook" .-> Listener
```

The listener is a read-only observer: it never writes to the contracts. The
`oracle` package reads the same on-chain primitives for price data, and the
`auth` package sits in front of the listener/webhook surface to decide who may
consume the forwarded events.

## Runtime compatibility
=======

This package requires **Node.js 20 or newer** because its HTTP webhook sender
uses the native `fetch` API provided by Node 20. Older Node.js versions do not
provide the required runtime fetch support and are not supported.

## Install

```sh
npm install
```

(This package is part of the `compliance-adapters` npm workspace; run install
from the repo root.)

## Configuration

Copy the root [`.env.example`](../.env.example) to `.env` at the repo root and
fill in the `horizon-listener` variables before running the service:

| Variable | Description |
|---|---|
| `STELLAR_RPC_URL` | Soroban RPC endpoint to poll for contract events |
| `STELLAR_NETWORK_PASSPHRASE` | Must match the network the RPC endpoint serves |
| `DENYLIST_GATE_CONTRACT_ID` | Deployed `denylist-gate` contract to subscribe to |
| `ALLOWLIST_TOKEN_CONTRACT_ID` | Deployed `allowlist-token` contract to subscribe to |
| `WEBHOOK_URL` | Endpoint that receives POSTed contract events |
| `POLL_INTERVAL_MS` | Polling interval in milliseconds (default `5000`) |
| `MAX_RETRIES` | Consecutive failures before the listener gives up (default `10`) |
| `START_LEDGER` | Starting ledger for the very first cursor-less event query (required; must be within the RPC node's retention window) |

See the comments in `.env.example` for allowed values and testnet guidance.

## Quick start: `createWebhookForwarder`

For the common case � forward every contract event to a webhook � use the
`createWebhookForwarder` factory, which wires `RpcEventSource`,
`HttpWebhookSender`, and `HorizonListener` together in one call:

```ts
import { Networks } from '@stellar/stellar-sdk';
import { createWebhookForwarder } from 'horizon-listener';

const listener = createWebhookForwarder({
  eventSource: {
    rpcUrl: 'https://soroban-testnet.stellar.org',
    networkPassphrase: Networks.TESTNET,
    contractIds: [process.env.DENYLIST_GATE_CONTRACT_ID!, process.env.ALLOWLIST_TOKEN_CONTRACT_ID!],
    // Required for the first cursor-less query: a recent ledger within the
    // RPC node's event retention window.
    startLedger: Number(process.env.START_LEDGER),
  },
  webhook: {
    url: 'http://localhost:4000/webhook',
    signingSecret: process.env.WEBHOOK_SIGNING_SECRET,
  },
  listenerOptions: {
    pollIntervalMs: 5000,
  },
});

listener.start().catch((err) => {
  console.error('horizon-listener gave up after repeated failures', err);
  process.exit(1);
});
```

`listenerOptions` accepts every `HorizonListenerOptions` field except
`eventSource` and `onEvent` (e.g. `mode`, `maxRetries`, `logger`,
`onEventFailure`, `cursorStore`, `continueOnFailureHandlerError`, `metrics`,
`tracer`).

## Tailing decoded events from the CLI

For debugging, use the CLI to follow decoded events for one or more contracts.
Each event is printed to stdout as a single line of JSON (bigint values as
decimal strings, bytes as hex, maps as objects), so it can be piped to `jq`:

```sh
compliance-adapters tail \
  --contract CAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAABH4M \
  --from 1000000 \
  --rpc-url https://soroban-testnet.stellar.org
```

`horizon-listener tail ...` is an alias for the same command. Flags:
`--contract` (repeatable, required), `--from` (starting ledger, required),
`--rpc-url`, `--network-passphrase`, `--poll-interval-ms` (default `1000`) and
`--limit` (stop after N events). The source is `RpcEventSource` with
`decode: 'native'`; cursor values are reused between polls. Press Ctrl+C to
stop; the command also exits cleanly on SIGTERM.

## Manual wiring

If you need more control (a custom `EventSource`, extra processing in
`onEvent`, multiple sinks), wire the pieces together yourself:

```ts
import { Networks } from '@stellar/stellar-sdk';
import { RpcEventSource, HorizonListener, HttpWebhookSender } from 'horizon-listener';

const eventSource = new RpcEventSource({
  rpcUrl: 'https://soroban-testnet.stellar.org',
  networkPassphrase: Networks.TESTNET,
  contractIds: [process.env.DENYLIST_GATE_CONTRACT_ID!, process.env.ALLOWLIST_TOKEN_CONTRACT_ID!],
  startLedger: Number(process.env.START_LEDGER),
});

const webhook = new HttpWebhookSender({
  url: 'http://localhost:4000/webhook',
  signingSecret: process.env.WEBHOOK_SIGNING_SECRET,
});

const listener = new HorizonListener({
  eventSource,
  pollIntervalMs: 5000,
  onEvent: async (event, context) => {
    // Passing the relay context nests the webhook span under event_relay.
    await webhook.send(event, context);
  },
});

listener.start().catch((err) => {
  console.error('horizon-listener gave up after repeated failures', err);
  process.exit(1);
});
```

A minimal stub receiver to point `HttpWebhookSender` at during local
development (using [Express](https://expressjs.com/), not a dependency of this
package):

```ts
import express from 'express';

const app = express();
app.use(express.json());
app.post('/webhook', (req, res) => {
  console.log('received event', req.body);
  res.sendStatus(200);
});
app.listen(4000);
```

## Forwarding to Kafka / a message bus

`EventForwarder` is the pluggable sink interface (`send(event)`, optional
`stop()`); `HttpWebhookSender` already implements it. `KafkaForwarder`
publishes the same decoded JSON envelope to a Kafka topic, keyed by the stable
event id so consumers can deduplicate. It takes any kafkajs-compatible
producer — `horizon-listener` has no new runtime dependency:

```ts
import { Kafka } from 'kafkajs';
import { createForwarder, KafkaForwarder } from 'horizon-listener';

const producer = new Kafka({ brokers: ['localhost:9092'] }).producer();
await producer.connect();

const listener = createForwarder({
  eventSource: { rpcUrl, networkPassphrase, contractIds, startLedger, decode: 'native' },
  forwarder: new KafkaForwarder({ topic: 'stellar.contract-events', producer }),
});
await listener.start();
```

Custom buses only need to implement `EventForwarder` and be passed to
`createForwarder`. Call `await forwarder.stop()` on shutdown to disconnect the
producer. See [`examples/kafka-forwarder.ts`](examples/kafka-forwarder.ts) for a
complete example.

## Decoding events to native JS (`decode`)

By default (`decode: 'none'`) `RpcEventSource` emits raw SDK values. Pass
`decode: 'native'` to apply `scValToNative` to topics and value with JSON-safe
encoding — bigint (e.g. `i128`) as a decimal string, bytes as hex, maps as
plain objects — so webhook receivers don't need stellar-sdk:

```ts
const eventSource = new RpcEventSource({ rpcUrl, networkPassphrase, contractIds, startLedger, decode: 'native' });
```

Non-string topic segments are JSON-encoded so `topic` stays `string[]`.

## Resuming after a restart (`cursorStore`)

By default the polling cursor lives in memory only, so a restarted listener
starts again from `startLedger` — replaying events, or failing outright once
that ledger has fallen out of the RPC node's retention window. Pass a
`cursorStore` to persist progress and resume where you left off:

```ts
import { FileCursorStore, HorizonListener } from 'horizon-listener';

const listener = new HorizonListener({
  eventSource,
  onEvent: async (event) => { await webhook.send(event); },
  cursorStore: new FileCursorStore('/var/lib/horizon-listener/cursor'),
});
```

A cursor store is any object implementing:

```ts
interface CursorStore {
  load(): Promise<string | null | undefined> | string | null | undefined;
  save(cursor: string): Promise<void> | void;
}
```

- On `start()`, the listener calls `load()`. If it returns a cursor, polling
  resumes from it and `startLedger` is ignored; otherwise the first query is
  cursor-less and starts at `startLedger`.
- After each fully processed page, the listener calls `save(cursor)` with the
  new cursor. The next page is not fetched until `save()` resolves.
- `FileCursorStore` writes the cursor to the given file path atomically
  (temp file + rename) so a crash mid-write cannot corrupt it. The directory
  must already exist and be writable.

### Delivery semantics: at-least-once

With a cursor store the listener is **at-least-once**, not exactly-once. The
cursor is saved only after a page has been processed, so a crash or restart
between processing a page and saving its cursor causes that page to be
delivered again. Consumers must therefore be idempotent — for example by
deduplicating on the event id (the same value sent in the webhook
`Idempotency-Key` header). A cursor store does not remove duplicates; it
prevents the much larger replay (or retention-window failure) that comes from
restarting at `startLedger`.

## Polling mode vs stream mode

`HorizonListener` supports two polling modes via the `mode` option:

- **`poll`** (default) — fixed-interval polling. The listener always waits
  `pollIntervalMs` between each `getEvents` call, regardless of whether events
  were returned. Suitable for most use cases.

- **`stream`** — backoff-only "stream-like" mode. The listener polls again
  immediately after processing a full page of events, and only sleeps
  `pollIntervalMs` when a poll returns no new events. This reduces latency for
  high-activity contracts without hammering the RPC during quiet periods.

```ts
const listener = new HorizonListener({
  eventSource,
  onEvent: async (event) => { /* ... */ },
  mode: 'stream',      // or 'poll' (default)
  pollIntervalMs: 5000, // sleep duration during quiet periods
});
```

`pollIntervalMs` is not hard-limited, but values below 250ms log a warning at
construction time: polling a remote RPC that aggressively is usually a typo
(e.g. `50` instead of `5000`) and risks being throttled by the provider. Very
low intervals remain allowed for local low-latency testing.

## Backfill mode (`startLedger`)

Two different `startLedger` options exist:

- `RpcEventSourceOptions.startLedger` tells Soroban RPC where the very first
  cursor-less `getEvents` query begins. It is **required**: real RPC nodes only
  retain events for a limited recent window (commonly ~24h / 17,280 ledgers),
  so there is no safe default. If it is omitted, the first cursor-less call
  throws a descriptive `horizon-listener` error instead of sending ledger `0`.
- `HorizonListenerOptions.startLedger` switches the listener into **backfill
  mode** on startup, for catching up after downtime.

In backfill mode the listener pages through historical events as fast as the
RPC returns them:

1. Each page is processed (every event goes through `onEvent`) and the cursor
   advances.
2. If the page contained events, the next page is fetched **immediately** �
   the listener does **not** sleep `pollIntervalMs` between backfill pages.
3. The first page that returns **zero events** ends backfill. The listener logs
   `backfill complete, switching to live polling` and from then on behaves
   according to `mode`.

`getStatus().backfilling` reports whether the listener is still catching up.

Interaction with `mode`:

- **`poll`** � after backfill, the listener sleeps `pollIntervalMs` after
  every poll, as usual.
- **`stream`** � during backfill the behaviour is identical (page immediately
  while events are returned). After backfill, `stream` keeps fetching
  immediately whenever a poll returns events and only sleeps during quiet
  periods, so the transition is effectively seamless.

During catch-up, expect a burst of back-to-back RPC calls proportional to the
number of historical pages; size `startLedger` (and your RPC provider's rate
limits) accordingly. Poll failures during backfill use the same exponential
backoff and `maxRetries` handling described below.

## Webhook signature verification

When `HttpWebhookSender` is constructed with a `signingSecret`, every outbound
request carries an `X-Timestamp` header and an `X-Signature` header of the
form:

```
X-Timestamp: <unix seconds at send time>
X-Signature: sha256=<hex-encoded HMAC-SHA256 of "<X-Timestamp>.<raw request body>", keyed by signingSecret>
```

The timestamp is folded into the signed material specifically so that a
receiver can detect replayed requests: because contract event payloads are
deterministic, a captured request with a valid signature could otherwise be
replayed indefinitely. The HMAC is computed over
`` `${timestamp}.${body}` `` where `body` is the exact JSON string sent as
the request body (before any parsing), so a receiver must verify against the
raw bytes, not a re-serialized version of the parsed body — re-serializing
can change key order or whitespace and produce a different digest.

A receiver must do two things to validate a request: recompute the HMAC over
`<X-Timestamp>.<raw body>` and compare it to `X-Signature` using a
constant-time comparison (to avoid leaking the secret through timing
differences), **and** reject requests whose `X-Timestamp` falls outside a
freshness window — a receiver should reject the request if they don't match,
if either header is missing, or if the timestamp is stale:

```ts
import { createHmac, timingSafeEqual } from 'node:crypto';
import express from 'express';

const WEBHOOK_SIGNING_SECRET = process.env.WEBHOOK_SIGNING_SECRET!;
// Reasonable default: tolerates delivery latency and retry backoff while
// still bounding how long a captured request stays replayable.
const MAX_TIMESTAMP_SKEW_SECONDS = 5 * 60;

const app = express();

// Capture the raw body bytes for HMAC verification before JSON parsing.
app.use(express.json({ verify: (req, _res, buf) => {
  (req as express.Request & { rawBody?: Buffer }).rawBody = buf;
} }));

function isFreshTimestamp(timestampHeader: string | undefined): boolean {
  if (!timestampHeader || !/^\d+$/.test(timestampHeader)) return false;

  const timestamp = Number(timestampHeader);
  const skewSeconds = Math.abs(Date.now() / 1000 - timestamp);
  return skewSeconds <= MAX_TIMESTAMP_SKEW_SECONDS;
}

function isValidSignature(
  rawBody: Buffer,
  timestampHeader: string | undefined,
  signatureHeader: string | undefined,
): boolean {
  if (!timestampHeader || !signatureHeader) return false;

  const signedMaterial = Buffer.concat([Buffer.from(`${timestampHeader}.`), rawBody]);
  const expected = createHmac('sha256', WEBHOOK_SIGNING_SECRET).update(signedMaterial).digest('hex');
  const expectedHeader = `sha256=${expected}`;

  const a = Buffer.from(signatureHeader);
  const b = Buffer.from(expectedHeader);
  return a.length === b.length && timingSafeEqual(a, b);
}

app.post('/webhook', (req, res) => {
  const rawBody = (req as express.Request & { rawBody?: Buffer }).rawBody ?? Buffer.alloc(0);
  const timestampHeader = req.header('X-Timestamp');

  if (
    !isFreshTimestamp(timestampHeader) ||
    !isValidSignature(rawBody, timestampHeader, req.header('X-Signature'))
  ) {
    return res.sendStatus(401);
  }

  console.log('received event', req.body);
  res.sendStatus(200);
});
app.listen(4000);
```

If `signingSecret` is omitted, `HttpWebhookSender` sends requests without
`X-Timestamp` or `X-Signature` headers, exactly as before this feature was
added. An empty (or whitespace-only) `signingSecret` — including an empty entry
in a rotation array — throws at construction: it almost always means
`WEBHOOK_SIGNING_SECRET` was never set, and silently sending unsigned requests
would only surface once receivers start enforcing signatures.
`verifyWebhookSignature` likewise rejects empty secrets instead of accepting
signatures computed with the empty key.

### Secret rotation runbook

`signingSecret` also accepts an array. Every entry signs the request, and the
signatures are sent comma-separated (`X-Signature: sha256=<new>,sha256=<old>`).
Receivers can use the exported `verifyWebhookSignature(rawBody, timestamp,
signatureHeader, secrets)` helper, which accepts a list of secrets.

1. Receiver: accept both secrets, e.g. `verifyWebhookSignature(body, ts, sig, [NEW, OLD])`.
2. Sender: switch to `signingSecret: [NEW, OLD]` (new is primary).
3. Once all receivers trust `NEW`, set `signingSecret: NEW` on the sender.
4. Receiver: drop `OLD` from its list.

No delivery fails at any step, because there is always a signature the
receiver accepts.

## Webhook payload schema

Every HTTP delivery body carries a `schemaVersion` field alongside the payload
itself — `{ "schemaVersion": 1, "event": ... }` for single-event deliveries and
`{ "schemaVersion": 1, "events": [...] }` for batches — matching the
`X-Compliance-Schema-Version` header and the JSON Schema committed at
[`schemas/v1.json`](./schemas/v1.json). Receivers that validate deliveries
against that schema can branch on the version before parsing the payload, and
the field keeps the HTTP transport aligned with the Kafka envelope, which has
always carried `schemaVersion`.

## Idempotency-Key header

Every delivery carries `Idempotency-Key: <event.id>`. The value is the same on
every retry of one event, so receivers can deduplicate on it. Batched
deliveries use a stable SHA-256-derived key over the batch's event ids.

## Credential-safe error reporting

Webhook providers commonly put the credential in the URL itself, either as a
query parameter (`https://x.test/h?token=SECRET`) or as userinfo
(`https://user:pass@x.test/h`). Delivery errors and the `webhook.url` span
attribute therefore report only the origin and path
(`https://x.test/h`), so credentials never reach logs, traces or dead-letter
entries. The full URL is still used for the request itself.

## Batched deliveries

Batching is opt-in:

```ts
const sender = new HttpWebhookSender({ url, batchSize: 50, batchMaxWaitMs: 500 });
```

With `batchSize > 1`, events are buffered and POSTed as
`{ "schemaVersion": 1, "events": [...] }`
when the buffer reaches `batchSize` or `batchMaxWaitMs` elapses. The signature
covers the whole body and the batch is retried as a unit; each `send()`
promise settles with its batch. Call `await sender.stop()` (or `flush()`) on
shutdown to deliver any partial batch.

## Reconnect / backoff behavior

If `eventSource.getEvents(...)` throws (RPC unreachable, rate-limited, cursor
expired, etc.), `HorizonListener` does not crash: it logs a warning, waits an
exponentially increasing backoff delay (see `computeBackoffDelayMs` in the
[`@compliance-adapters/backoff`](../backoff/src/index.ts) package, re-exported
from this package's entry point, capped at 30s by default with jitter), and
retries. The retry counter resets to zero after any subsequent successful poll.
If `maxRetries` consecutive failures are exceeded (default 10), `start()`
rejects so the caller knows the listener gave up — in a real deployment a
process manager would be responsible for restarting the process.

Individual `onEvent` handler errors are caught and logged without stopping
the polling loop, so one bad event doesn't take down the whole listener.

If `onEvent` throws and the `onEventFailure` handler **also** throws (for
example because the dead-letter disk is full), the event has been neither
delivered nor stored. By default the listener does **not** advance the cursor
past that page: it keeps the current cursor, backs off, and retries the page,
so the event is not silently lost. Each such occurrence is counted in the
metrics as an `event_relay` failure with outcome `failure` (and logged at
`error` level).

If you would rather keep moving and accept the loss (for example when the
failure handler is best-effort), opt in with:

```ts
new HorizonListener({
  eventSource,
  onEvent,
  onEventFailure,
  continueOnFailureHandlerError: true, // default: false
});
```

With `continueOnFailureHandlerError: true` the listener logs the error, counts
it in the metrics, and advances the cursor as before.

## RPC request timeout

`RpcEventSource` applies a timeout to every `getEvents` call so a node that
accepts the connection but never answers cannot hang the listener. The default
is **30 seconds** (`timeoutMs: 30_000`). When the timeout fires the call
rejects, which is handled like any other poll failure (logged, backed off,
retried up to `maxRetries`).

`stop()` also interrupts a pending `getEvents` call: the in-flight request is
raced against the stop signal, so `listener.stop()` returns promptly even if
the RPC node is unresponsive.

To disable the timeout entirely, pass `timeoutMs: 0` (or `Infinity`):

```ts
new RpcEventSource({
  rpcUrl,
  networkPassphrase,
  contractIds,
  startLedger,
  timeoutMs: 0, // no timeout; not recommended for remote RPC nodes
});
```

Disabling the timeout is only advisable against a local or otherwise trusted
RPC endpoint; `stop()` still interrupts a pending call.

## Graceful shutdown

For clean shutdown in a long-running Node process, call `HorizonListener.stop()`
from a signal handler:

```ts
process.on('SIGINT', () => {
  console.log('Shutting down gracefully...');
  listener.stop();
});

process.on('SIGTERM', () => {
  console.log('Shutting down gracefully...');
  listener.stop();
});

listener.start().catch((err) => {
  console.error('horizon-listener gave up after repeated failures', err);
  process.exit(1);
});
```

See `examples/graceful-shutdown.ts` for a complete example using the webhook
forwarder factory.

## Logging

All logging is routed through an injectable `Logger` interface with a default
console-backed implementation. Log levels are used semantically:

- **debug** — Cursor advancement and other low-level operational details
- **info** — Successful event reception (one log per event received)
- **warn** — Recoverable poll failures with automatic retry (e.g., RPC unreachable, rate-limited)
- **error** — Handler errors and critical listener failures

Pass a custom `Logger` instance to `HorizonListener` options to customize
output (e.g., to route to a production logging service).

## Metrics

`horizon-listener` exposes a Prometheus-compatible metrics registry that can be
attached to the listener and delivery sinks. This is useful when a long-lived
process needs visibility into poll health, relay latency, and per-transport
delivery outcomes without instrumenting each call site by hand.

### Enabling metrics

```ts
import {
  HorizonListener,
  HttpWebhookSender,
  MetricsRegistry,
} from 'horizon-listener';

const metrics = new MetricsRegistry();

const webhook = new HttpWebhookSender({
  url: 'http://localhost:4000/webhook',
  metrics,
});

const listener = new HorizonListener({
  eventSource,
  onEvent: async (event) => {
    await webhook.send(event);
  },
  metrics,
});
```

Both `HorizonListenerOptions.metrics` and `HttpWebhookSenderOptions.metrics`
accept a `MetricsRegistry` instance (or `NoopMetricsRegistry` for zero-overhead
behavior when metrics are disabled). If you omit the `metrics` option,
`horizon-listener` falls back to a no-op registry and records nothing.

### Tracked phases and outcomes

The registry records per-phase counters and duration histograms for these
phases:

- `rpc_poll` — each polling call to `eventSource.getEvents()`
- `event_relay` — each call to the `onEvent` callback
- `webhook` — each outbound `HttpWebhookSender.send()` attempt
- `forward` — Kafka and SQS forwarding operations

Each phase carries a low-cardinality `outcome` label:

- `success` — the phase completed successfully
- `failure` — the phase returned an error or failed a request
- `cancelled` — a poll was abandoned because the listener hit `maxRetries`

The exported metric names are prefixed with the value from `prefix` (default:
`horizon_listener`):

- `${prefix}_requests_total{phase="...",outcome="..."}`
- `${prefix}_duration_ms_bucket{phase="...",le="..."}`
- `${prefix}_duration_ms_sum{phase="..."}`
- `${prefix}_duration_ms_count{phase="..."}`
- `listener_lag_ledgers` — gauge: `latestLedger` from the latest `getEvents`
  response minus the ledger of the last processed event (0 when caught up).
  Updated on every successful poll; the main SLO signal for pipeline freshness.
  The name is unprefixed so alerting rules can reference it regardless of
  `prefix`; it is also exported as the `LISTENER_LAG_LEDGERS_METRIC` constant.
- `${prefix}_ledger_lag` — deprecated alias of `listener_lag_ledgers`, kept for
  backwards compatibility. Prefer `listener_lag_ledgers` in new dashboards and
  alerts.

### Alerting example

A stale listener keeps serving old state while reporting itself healthy, so
alert on the lag gauge rather than on process uptime. A ready-to-adapt
Prometheus rule:

```yaml
# prometheus/rules/horizon-listener.yml
groups:
  - name: horizon-listener
    rules:
      - alert: HorizonListenerLagging
        # One ledger is roughly 5 seconds on Stellar mainnet, so 60 ledgers is
        # about 5 minutes behind the chain head.
        expr: listener_lag_ledgers > 60
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: Horizon listener is {{ $value }} ledgers behind the chain head
          description: >-
            The listener has not caught up for 5 minutes. Check the Soroban RPC
            endpoint, the onEvent handler latency, and the listener logs before
            restarting it.

      - alert: HorizonListenerStalled
        expr: listener_lag_ledgers > 600
        for: 10m
        labels:
          severity: critical
        annotations:
          summary: Horizon listener is severely behind ({{ $value }} ledgers)
          description: >-
            Compliance events are no longer processed in a timely manner. Escalate
            and verify that the cursor is not stuck and that `rpc_poll` failures
            are not exhausting `maxRetries`.
```

Scrape the registry from your `/metrics` endpoint and keep the rules next to
your other service alerts; the gauge is 0 immediately after startup until the
first successful poll reports a head ledger.

### Scraping example

```ts
const metrics = new MetricsRegistry({ prefix: 'horizon_listener' });
console.log(metrics.expose());
```

Example output:

```text
# HELP horizon_listener_requests_total Total requests by phase and outcome
# TYPE horizon_listener_requests_total counter
horizon_listener_requests_total{phase="rpc_poll",outcome="success"} 42
horizon_listener_requests_total{phase="rpc_poll",outcome="failure"} 3
horizon_listener_requests_total{phase="event_relay",outcome="success"} 37
horizon_listener_requests_total{phase="event_relay",outcome="failure"} 2
horizon_listener_requests_total{phase="webhook",outcome="success"} 32
horizon_listener_requests_total{phase="webhook",outcome="failure"} 5
horizon_listener_requests_total{phase="webhook",outcome="cancelled"} 0
horizon_listener_requests_total{phase="forward",outcome="success"} 24
horizon_listener_requests_total{phase="forward",outcome="failure"} 1

# HELP horizon_listener_duration_ms_bucket Histogram of phase durations in milliseconds
# TYPE horizon_listener_duration_ms histogram
horizon_listener_duration_ms_bucket{phase="rpc_poll",le="5"} 10
horizon_listener_duration_ms_bucket{phase="rpc_poll",le="25"} 25
horizon_listener_duration_ms_bucket{phase="rpc_poll",le="100"} 39
horizon_listener_duration_ms_bucket{phase="rpc_poll",le="+Inf"} 42
horizon_listener_duration_ms_sum{phase="rpc_poll"} 1245
horizon_listener_duration_ms_count{phase="rpc_poll"} 42
```

This output is intentionally Prometheus-compatible, so it can be scraped by a
standard `/metrics` endpoint or by a sidecar collector in a long-running
operator environment.

## Distributed tracing

`horizon-listener` ships an OpenTelemetry-compatible tracer (`DefaultTracer`,
re-exported from `@compliance-adapters/tracing`). Tracing is **off by default**:
when no `tracer` option is passed, a `NoopTracer` is used with zero overhead.

### Enabling tracing

Pass a `DefaultTracer` via the `tracer` option on `HorizonListener` (and
`HttpWebhookSender`):

```ts
import { DefaultTracer, HorizonListener, HttpWebhookSender } from 'horizon-listener';

const tracer = new DefaultTracer({
  serviceName: 'horizon-listener',
  exporter: async (span) => { await otlpExporter.export(span); },
  sampler: (name) => name !== 'rpc_poll', // optional; default samples everything
  // redactPayload: true (default)
});

const listener = new HorizonListener({ eventSource, onEvent, tracer });
const sender = new HttpWebhookSender({ url, signingSecret, tracer });
```

### Span hierarchy

| Span          | Created around                         | Parent        |
| ------------- | -------------------------------------- | ------------- |
| `rpc_poll`    | each `eventSource.getEvents()` call    | root          |
| `event_relay` | each `onEvent` handler invocation      | `rpc_poll`    |
| `webhook`     | each `WebhookSender.send()` call       | `event_relay` (the context passed to `onEvent`/`send`), or `parentContext` when no per-call context is given |

`HorizonListener` passes the `event_relay` span's tracing context to `onEvent`
as its second argument, so a webhook sender driven by the listener nests its
`webhook` span under the relay span:

```ts
new HorizonListener({
  eventSource,
  onEvent: (event, context) => webhookSender.send(event, context),
  tracer,
});
```

`createWebhookForwarder` wires this through automatically. Outbound webhook
requests carry a W3C `traceparent` header so downstream services can continue
the same trace.

### Options

| Option          | Default        | Description |
| --------------- | -------------- | ----------- |
| `exporter`      | none           | Called with each completed `SpanData`; forward to any OTLP/Jaeger/Zipkin exporter. Without it spans are discarded. |
| `sampler`       | `() => true`   | Predicate on span name; return `true` to record the span. |
| `redactPayload` | `true`         | Event/payload data is **not** attached to spans unless explicitly set to `false`. |
| `onExportError` | none           | Called when the exporter throws; errors never propagate into the listener. |
| `serviceName`   | none           | Added as the `service.name` attribute on every span. |

Call `await tracer.shutdown()` during graceful shutdown to flush pending exports.

### Bridging to an OTLP exporter

`DefaultTracer` has no hard dependency on the OpenTelemetry SDK. Bridge to a real
pipeline by supplying an `exporter` callback that converts each `SpanData` and
forwards it to your SDK exporter (e.g. `@opentelemetry/exporter-trace-otlp-http`).
See `@compliance-adapters/tracing` for the full `SpanData` shape.

## Links

- [Production operations runbook](../docs/runbooks/horizon-listener.md)
- [Root README](../README.md)
- [`compliance-primitives`](https://github.com/stellar-compliance-kit/compliance-primitives) —
  the on-chain `denylist-gate` and `allowlist-token` Soroban contracts this
  package listens to events from.

## Concurrent event processing

```ts
new HorizonListener({ eventSource, onEvent, concurrency: 8, orderingKey: 'contract' });
```

Events from different contracts run in parallel (up to `concurrency`); events from the same contract stay in order. The cursor advances only after the whole page is processed, and the next page isn't fetched until then (backpressure). Use `orderingKey: 'none'` to drop ordering entirely.

## Webhook custom headers, mTLS and error bodies

```ts
import { readFileSync } from 'node:fs';

new HttpWebhookSender({
  url: 'https://receiver.example.com/hook',
  headers: { 'X-Api-Key': process.env.API_KEY!, 'X-Tenant-Id': 'acme' },
  tls: {
    cert: readFileSync('client.crt'),
    key: readFileSync('client.key'),
    ca: readFileSync('ca.crt'),
  },
});
```

- `headers` are merged under the reserved `Content-Type`, `X-Signature`, `X-Timestamp` and `traceparent` headers, which can't be overridden.
- `tls` requires the `undici` package (`npm i undici`); alternatively pass your own `dispatcher`.
- Non-2xx response bodies are included in `WebhookHttpError` messages, capped at 2 KB with control characters stripped and a `…[truncated N chars]` marker.
