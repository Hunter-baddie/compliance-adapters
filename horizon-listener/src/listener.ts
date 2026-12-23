/**
 * Copyright (c) 2026 stellar-compliance-kit
 * SPDX-License-Identifier: MIT
 */

import {
  CursorOutOfRangeError,
  StartLedgerInFutureError,
  type EventSource,
  type RawContractEvent,
} from './eventSource';
import { computeBackoffDelayMs, type BackoffOptions } from '@compliance-adapters/backoff';
import { type AnyMetricsRegistry, NoopMetricsRegistry } from './metrics';
import { type AnyTracer, NoopTracer, type TracingContext } from './tracing';
import { type Logger, consoleLogger } from '@compliance-adapters/logger';

// Re-export so existing consumers that imported Logger from this module
// continue to compile without changes.
export type { Logger };

interface FinalFailureLifecycle {
  finalizeFailure(): Promise<void>;
  completeFailure(): void;
}

function hasFinalFailureLifecycle(error: unknown): error is FinalFailureLifecycle {
  return (
    typeof error === 'object' &&
    error !== null &&
    'finalizeFailure' in error &&
    typeof error.finalizeFailure === 'function' &&
    'completeFailure' in error &&
    typeof error.completeFailure === 'function'
  );
}

/**
 * Persists the polling cursor so a listener can resume where it left off after
 * a restart. `load()` is called once when the listener starts; `save(cursor)`
 * is called after each successfully processed page.
 *
 * Delivery is **at-least-once**: the cursor is only saved after a page has been
 * fully processed, so a crash between processing a page and saving the cursor
 * (or a failed `save`) causes that page to be re-delivered on the next start.
 * Consumers must therefore make `onEvent` idempotent.
 */
export interface CursorStore {
  load(): Promise<string | undefined> | string | undefined;
  save(cursor: string): Promise<void> | void;
}

export interface HorizonListenerOptions {
  eventSource: EventSource;
  /**
   * Invoked once per event. The second argument is the tracing context of the
   * `event_relay` span covering this invocation, so sinks such as
   * `HttpWebhookSender` can nest their delivery spans under it:
   * `send(event, context)`. Handlers that ignore it keep working unchanged.
   */
  onEvent: (event: RawContractEvent, context?: TracingContext) => Promise<void> | void;
  onEventFailure?: (event: RawContractEvent, error: unknown) => void | Promise<void>;
  /** Retry failed event handlers. `maxRetries` is the maximum number of attempts. */
  eventRetry?: { maxRetries?: number; jitter?: boolean; baseMs?: number; maxMs?: number };
  pollIntervalMs?: number;
  /**
   * Maximum number of consecutive polling failures before giving up.
   * When a poll fails, a counter increments; it resets to 0 on success.
   * Once `attempts >= maxRetries`, the listener throws with an error.
   *
   * @default 10
   *
   * **Important:** `maxRetries: 0` means "fail immediately on the first error"
   * (since 1 >= 0), not "disable the retry limit" or "retry infinitely".
   * To disable the retry ceiling entirely, use `maxRetries: Infinity`.
   *
   * Example: with `maxRetries: 3`, the listener allows up to 3 consecutive
   * failed polls (attempts 1, 2, 3) before throwing; the error message
   * will say "giving up after 3 consecutive failed polls".
   */
  maxRetries?: number;
  logger?: Logger;
  // Injectable so tests can drive time with Jest fake timers instead of waiting
  // on the real wall clock.
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  // Injectable so tests can force deterministic (or jitter-free) backoff delays
  // instead of depending on Math.random.
  backoffOptions?: BackoffOptions;
  // When set, the listener pages through all historical events from this ledger
  // before entering normal live polling. Each page is consumed immediately
  // (without sleeping pollIntervalMs between pages); the listener only switches
  // to interval-based polling once the returned cursor has reached
  // `latestLedger` (an empty page alone does not mean backfill is complete).
  startLedger?: number;
  // 'poll' (default): fixed-interval polling, always sleeps pollIntervalMs
  // between each call regardless of whether events were returned.
  // 'stream': polls again immediately when events were returned, reducing
  // latency for high-activity contracts; falls back to pollIntervalMs when
  // a poll returns empty (quiet period).
  mode?: 'poll' | 'stream';
  /**
   * Optional metrics registry.  Pass a `MetricsRegistry` instance to record
   * per-phase counters and latency histograms.  When omitted (or when a
   * `NoopMetricsRegistry` is passed) all instrumentation is zero-overhead.
   */
  metrics?: AnyMetricsRegistry;
  /**
   * Optional tracer for OpenTelemetry-compatible distributed tracing.
   * When omitted, a no-op tracer is used — zero overhead and no exports.
   *
   * To enable tracing, pass a `DefaultTracer` configured with an exporter:
   * ```ts
   * import { DefaultTracer } from 'horizon-listener';
   * const tracer = new DefaultTracer({
   *   serviceName: 'horizon-listener',
   *   exporter: async (span) => { await otlpExporter.export(span); },
   * });
   * ```
   */
  tracer?: AnyTracer;
  /**
   * Maximum number of events processed in parallel within a page. Defaults
   * to 1 (strictly sequential). Events sharing an ordering key are always
   * processed in order; the cursor only advances once the whole page is done,
   * so no unprocessed event is ever skipped and no new page is fetched while
   * handlers are still in flight (backpressure).
   */
  concurrency?: number;
  /**
   * How events are grouped for ordering when `concurrency > 1`.
   * 'contract' (default): events from the same contract run in order.
   * 'none': no ordering guarantee between any events.
   */
  orderingKey?: 'contract' | 'none';
  /**
   * What to do when the cursor/startLedger falls outside the RPC retention
   * window ({@link CursorOutOfRangeError}).
   * - `'fail'` (default): stop and reject `start()` with the typed error.
   * - `'skipToOldest'`: log the gap size and resume from the oldest available
   *   ledger (requires an event source implementing `resetToLedger`).
   *
   * This option only applies to pruned history (a cursor below the oldest
   * available ledger). A `startLedger` ahead of the network
   * ({@link StartLedgerInFutureError}) always fails, regardless of this setting.
   */
  onGap?: 'fail' | 'skipToOldest';
  /**
   * Optional cursor store used to resume after a restart. When `load()` returns
   * a cursor it takes precedence over `startLedger`; `save(cursor)` is called
   * after each successfully processed page.
   *
   * Delivery is at-least-once: a crash between processing a page and saving the
   * cursor re-delivers that page, so `onEvent` should be idempotent.
   */
  cursorStore?: CursorStore;
  /**
   * When `onEvent` fails and `onEventFailure` also throws (e.g. the dead-letter
   * sink is full), the default is to keep the cursor on the current page and
   * retry the page with backoff so the event is not lost. Set this to `true` to
   * log the failure and advance the cursor anyway (the event is then dropped).
   *
   * @default false
   */
  continueOnFailureHandlerError?: boolean;
}

export interface StartOptions {
  /** Aborting the signal triggers the same path as `stop()`. */
  signal?: AbortSignal;
}

// Below this, polling a remote Soroban RPC is almost certainly a misconfiguration
// (e.g. `50` typed instead of `5000`) and risks provider rate-limiting.
export const MIN_RECOMMENDED_POLL_INTERVAL_MS = 250;

// Soroban RPC cursors are typically "<ledger>-<index>" (or a bare ledger
// number). Returns the ledger position encoded in the cursor, or undefined
// when the cursor is opaque.
function parseCursorLedger(cursor: string | undefined): number | undefined {
  if (!cursor) return undefined;
  const match = /^(\d+)(?:-|$)/.exec(cursor.trim());
  if (!match) return undefined;
  const ledger = Number(match[1]);
  return Number.isFinite(ledger) ? ledger : undefined;
}

const defaultSleep = (ms: number, signal?: AbortSignal): Promise<void> =>
  new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new Error('Sleep aborted'));
      return;
    }
    const timeoutId = setTimeout(resolve, ms);
    signal?.addEventListener(
      'abort',
      () => {
        clearTimeout(timeoutId);
        reject(signal.reason ?? new Error('Sleep aborted'));
      },
      { once: true },
    );
  });

/**
 * Polls a Soroban RPC `EventSource` for contract events and dispatches each one
 * to `onEvent`, with configurable retry, backoff, backfill, concurrency and
 * observability.
 *
 * @example
 * ```ts
 * import { HorizonListener } from 'horizon-listener';
 *
 * const listener = new HorizonListener({
 *   eventSource,
 *   onEvent: async (event) => {
 *     console.log('event', event.id, 'from', event.contractId);
 *   },
 *   pollIntervalMs: 5000,
 * });
 *
 * await listener.start();
 * ```
 */
export class HorizonListener {
  private readonly eventSource: EventSource;
  private readonly onEvent: (
    event: RawContractEvent,
    context?: TracingContext,
  ) => Promise<void> | void;
  private readonly onEventFailure?: (
    event: RawContractEvent,
    error: unknown,
  ) => void | Promise<void>;
  private readonly eventRetry?: HorizonListenerOptions['eventRetry'];
  private readonly pollIntervalMs: number;
  private readonly maxRetries: number;
  private readonly logger: Logger;
  private readonly sleep: (ms: number, signal?: AbortSignal) => Promise<void>;
  private readonly backoffOptions: BackoffOptions;
  private readonly mode: 'poll' | 'stream';
  private readonly metrics: AnyMetricsRegistry;
  private readonly tracer: AnyTracer;
  private readonly concurrency: number;
  private readonly orderingKey: 'contract' | 'none';
  private readonly onGap: 'fail' | 'skipToOldest';
  private handler: (event: RawContractEvent, context?: TracingContext) => Promise<void> | void;

  private cursor: string | undefined;
  private running = false;
  private runPromise: Promise<void> | undefined;
  private attempt = 0;
  private backfilling = false;
  private sleepAbortController: AbortController | undefined;

  constructor(options: HorizonListenerOptions) {
    this.eventSource = options.eventSource;
    this.onEvent = options.onEvent;
    this.onEventFailure = options.onEventFailure;
    this.eventRetry = options.eventRetry;
    this.pollIntervalMs = options.pollIntervalMs ?? 5000;
    this.maxRetries = options.maxRetries ?? 10;
    this.logger = options.logger ?? consoleLogger;
    if (this.pollIntervalMs < MIN_RECOMMENDED_POLL_INTERVAL_MS) {
      this.logger.warn(
        `horizon-listener: pollIntervalMs is ${this.pollIntervalMs}ms, below the recommended ` +
          `minimum of ${MIN_RECOMMENDED_POLL_INTERVAL_MS}ms; this may hammer the Soroban RPC ` +
          'endpoint and get throttled. Ignore this warning for local low-latency testing.',
      );
    }
    this.sleep = options.sleep ?? defaultSleep;
    this.backoffOptions = options.backoffOptions ?? {};
    this.backfilling = options.startLedger != null;
    this.mode = options.mode ?? 'poll';
    this.metrics = options.metrics ?? new NoopMetricsRegistry();
    this.tracer = options.tracer ?? new NoopTracer();
    this.concurrency = Math.max(1, Math.floor(options.concurrency ?? 1));
    this.orderingKey = options.orderingKey ?? 'contract';
    this.onGap = options.onGap ?? 'fail';
    this.cursorStore = options.cursorStore;
    this.continueOnFailureHandlerError = options.continueOnFailureHandlerError ?? false;
    this.handler = this.onEvent;
  }

  // Soroban RPC's getEvents is a polling/cursor API, not a persistent stream, so
  // "reconnecting" here just means: pause, then poll again with backoff.
  /**
   * Starts the event listener loop.
   * @throws {Error} When max retries are exceeded for consecutive polling failures.
   * This is an unrecoverable error that indicates the listener cannot continue.
   * @throws {CursorOutOfRangeError} When the cursor points at pruned history and `onGap` is `'fail'`.
   * @throws {StartLedgerInFutureError} When `startLedger` is ahead of the network's latest ledger.
   *
   * Pass `{ signal }` to stop the listener via an AbortController; the returned
   * promise resolves once the loop has wound down. An already-aborted signal
   * makes this a no-op.
   *
   * Calling `start()` while the listener is already running does not start a
   * second polling loop: it returns the promise of the in-flight run. If
   * `stop()` was called, a subsequent `start()` waits for the previous loop to
   * wind down before starting a new one.
   *
   * @example
   * ```ts
   * const controller = new AbortController();
   * const done = listener.start({ signal: controller.signal });
   *
   * // Later, to shut down gracefully:
   * controller.abort();
   * await done;
   * ```
   */
  async start(options: StartOptions = {}): Promise<void> {
    const { signal } = options;
    if (signal?.aborted) return;
    if (this.runPromise) {
      // Already running (or winding down): never start a second polling loop.
      return this.runPromise;
    }
    const onAbort = (): void => this.stop();
    signal?.addEventListener('abort', onAbort, { once: true });
    const runPromise = this.run();
    this.runPromise = runPromise;
    try {
      await runPromise;
    } finally {
      signal?.removeEventListener('abort', onAbort);
      if (this.runPromise === runPromise) {
        this.runPromise = undefined;
      }
    }
  }

  /**
   * Consume events with `for await`. The listener only moves on to the next
   * event (and only advances its cursor past a page) once the consumer pulls
   * the next item, so a slow consumer applies backpressure to polling.
   * Breaking out of the loop or aborting `signal` stops the listener.
   *
   * @example
   * ```ts
   * for await (const event of listener.events()) {
   *   await handleEvent(event);
   *   if (shouldStop) break; // stops the listener
   * }
   * ```
   */
  async *events(options: StartOptions = {}): AsyncGenerator<RawContractEvent, void, undefined> {
    const { signal } = options;
    const queue: Array<{ event: RawContractEvent; ack: () => void }> = [];
    let wake: (() => void) | undefined;
    let done = false;
    let closed = false;
    let failure: unknown;
    const notify = (): void => {
      const w = wake;
      wake = undefined;
      w?.();
    };

    this.handler = (event) =>
      closed || signal?.aborted
        ? undefined
        : new Promise<void>((ack) => {
            queue.push({ event, ack });
            notify();
          });
    const loop = this.start({ signal }).then(
      () => {
        done = true;
        notify();
      },
      (err) => {
        failure = err;
        done = true;
        notify();
      },
    );

    let ack: (() => void) | undefined;
    try {
      while (true) {
        ack?.();
        ack = undefined;
        while (queue.length === 0 && !done) {
          await new Promise<void>((resolve) => (wake = resolve));
        }
        const item = queue.shift();
        if (!item) {
          if (failure !== undefined) throw failure;
          return;
        }
        ack = item.ack;
        yield item.event;
      }
    } finally {
      closed = true;
      this.stop();
      ack?.();
      for (const pending of queue.splice(0)) pending.ack();
      await loop;
      this.handler = this.onEvent;
    }
  }

  private async run(): Promise<void> {
    this.running = true;
    this.attempt = 0;

    if (this.cursorStore) {
      const stored = await this.cursorStore.load();
      if (stored != null) {
        this.cursor = stored;
        this.backfilling = false;
        this.logger.info('horizon-listener: resumed from stored cursor', stored);
      }
    }

    while (this.running) {
      // ── rpc_poll span ────────────────────────────────────────────────────
      const pollSpan = this.tracer.startSpan('rpc_poll');
      pollSpan.setAttribute('poll.attempt', this.attempt);

      let response: { events: RawContractEvent[]; nextCursor: string; latestLedger?: number };
      const pollStart = Date.now();
      try {
        response = await this.eventSource.getEvents(this.cursor);
      } catch (err) {
        const pollDuration = Date.now() - pollStart;
        this.metrics.counter.inc('rpc_poll', 'failure');
        this.metrics.histogram.observe('rpc_poll', pollDuration);

        this.attempt += 1;
        pollSpan.setAttribute('poll.attempt', this.attempt);
        pollSpan.end('error', err instanceof Error ? err : new Error(String(err)));

        if (err instanceof StartLedgerInFutureError) {
          this.running = false;
          this.logger.error(
            `horizon-listener: startLedger ${err.requested} is ahead of the network's latest ` +
              `ledger ${err.latestLedger}; refusing to replay history`,
            err,
          );
          throw err;
        }

        if (err instanceof CursorOutOfRangeError) {
          if (
            this.onGap === 'skipToOldest' &&
            err.oldestAvailable != null &&
            this.eventSource.resetToLedger
          ) {
            const requested = Number(err.requested);
            const gap = Number.isFinite(requested) ? err.oldestAvailable - requested : 'unknown';
            this.logger.warn(
              `horizon-listener: requested history was pruned; skipping to oldest available ledger ` +
                `${err.oldestAvailable} (gap: ${gap} ledgers)`,
              err,
            );
            this.eventSource.resetToLedger(err.oldestAvailable);
            this.cursor = undefined;
            this.attempt = 0;
            continue;
          }
          this.running = false;
          this.logger.error(
            'horizon-listener: cursor is outside the RPC retention window, stopping',
            err,
          );
          throw err;
        }

        this.logger.warn(
          `horizon-listener: poll failed (attempt ${this.attempt}/${this.maxRetries}), backing off`,
          err,
        );

        if (this.attempt >= this.maxRetries) {
          this.running = false;
          this.metrics.counter.inc('rpc_poll', 'cancelled');
          // Mark the final poll as cancelled (we gave up, not a transient error)
          this.tracer.startSpan('rpc_poll').end('cancelled');
          throw new Error(
            `horizon-listener: giving up after ${this.attempt} consecutive failed polls`,
          );
        }

        // `attempt` is one-based for retry limits, while backoff uses a zero-based exponent.
        const delayMs = computeBackoffDelayMs(this.attempt - 1, this.backoffOptions);
        this.sleepAbortController = new AbortController();
        try {
          await this.sleep(delayMs, this.sleepAbortController.signal);
        } catch (sleepErr) {
          if (this.sleepAbortController.signal.aborted) {
            break;
          }
          throw sleepErr;
        } finally {
          this.sleepAbortController = undefined;
        }
        continue;
      }

      const pollDuration = Date.now() - pollStart;
      this.metrics.counter.inc('rpc_poll', 'success');
      this.metrics.histogram.observe('rpc_poll', pollDuration);
      this.metrics.gauge.set('rpc_poll', response.events.length);
      pollSpan.setAttribute('poll.event_count', response.events.length);
      pollSpan.end('ok');

      this.attempt = 0;

      const relayContext = { traceId: pollSpan.traceId, spanId: pollSpan.spanId };
      const pageOutcome = await this.processPage(response.events, relayContext);

      if (pageOutcome === 'retry') {
        // A failure handler threw and the caller wants to retry rather than
        // drop the event: keep the cursor on the current page and back off.
        this.attempt += 1;
        this.metrics.counter.inc('event_relay', 'failure_handler_error');
        this.logger.warn(
          `horizon-listener: onEventFailure threw; retrying page (attempt ${this.attempt}/${this.maxRetries})`,
        );
        if (this.attempt >= this.maxRetries) {
          this.running = false;
          throw new Error(
            `horizon-listener: giving up after ${this.attempt} consecutive failed polls`,
          );
        }
        const delayMs = computeBackoffDelayMs(this.attempt - 1, this.backoffOptions);
        this.sleepAbortController = new AbortController();
        try {
          await this.sleep(delayMs, this.sleepAbortController.signal);
        } catch (sleepErr) {
          if (this.sleepAbortController.signal.aborted) {
            break;
          }
          throw sleepErr;
        } finally {
          this.sleepAbortController = undefined;
        }
        continue;
      }

      this.cursor = response.nextCursor;
      if (this.cursorStore) {
        await this.cursorStore.save(this.cursor);
      }

      // Position of the returned cursor, used both for the lag metric and to
      // decide whether backfill has actually reached the chain head. An empty
      // page can still carry an advanced cursor while more ledgers remain, so
      // page emptiness alone must not end backfill.
      const cursorLedger = this.resolveCursorLedger(response);
      const caughtUp =
        response.latestLedger == null ||
        cursorLedger == null ||
        cursorLedger >= response.latestLedger;

      if (response.latestLedger != null && cursorLedger != null) {
        this.metrics.setLedgerLag(Math.max(0, response.latestLedger - cursorLedger));
      }
      this.logger.debug('horizon-listener: cursor advanced', this.cursor);

      if (this.backfilling) {
        if (caughtUp) {
          this.backfilling = false;
          this.logger.info('horizon-listener: backfill complete, switching to live polling');
        } else {
          this.logger.debug(
            `horizon-listener: backfill page consumed (${response.events.length} events), fetching next page`,
          );
          if (!this.running) {
            break;
          }
          continue;
        }
      }

      if (!this.running) {
        break;
      }

      // In stream mode, skip sleeping when events were returned so the next
      // page is fetched immediately; only sleep during quiet periods.
      if (this.mode === 'stream' && response.events.length > 0) {
        continue;
      }

      this.sleepAbortController = new AbortController();
      try {
        await this.sleep(this.pollIntervalMs, this.sleepAbortController.signal);
      } catch (sleepErr) {
        if (this.sleepAbortController.signal.aborted) {
          break;
        }
        throw sleepErr;
      } finally {
        this.sleepAbortController = undefined;
      }
    }
  }

  // Determines the ledger position represented by a getEvents response.
  // Prefers the ledger encoded in the returned cursor (which advances even on
  // empty pages), falling back to the last event's ledger when the cursor is
  // opaque.
  private resolveCursorLedger(response: {
    events: RawContractEvent[];
    nextCursor: string;
  }): number | undefined {
    const fromCursor = parseCursorLedger(response.nextCursor);
    if (fromCursor != null) return fromCursor;
    const lastEvent = response.events[response.events.length - 1];
    return lastEvent?.ledger;
  }

  // Processes a page of events. Events with the same ordering key run in
  // sequence; distinct keys run in parallel up to `concurrency`. Resolves only
  // once every event has been handled, so the caller can safely advance the cursor.
  private async processPage(
    events: RawContractEvent[],
    relayContext: TracingContext,
  ): Promise<'ok' | 'retry'> {
    if (this.concurrency <= 1) {
      for (const event of events) {
        if ((await this.processEvent(event, relayContext)) === 'retry') {
          return 'retry';
        }
      }
      return 'ok';
    }

    const lanes = new Map<string, RawContractEvent[]>();
    events.forEach((event, i) => {
      const key = this.orderingKey === 'contract' ? event.contractId : String(i);
      const lane = lanes.get(key);
      if (lane) lane.push(event);
      else lanes.set(key, [event]);
    });

    const queue = [...lanes.values()];
    let retry = false;
    const worker = async (): Promise<void> => {
      for (let lane = queue.shift(); lane; lane = queue.shift()) {
        for (const event of lane) {
          if (retry) return;
          if ((await this.processEvent(event, relayContext)) === 'retry') {
            retry = true;
            return;
          }
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(this.concurrency, queue.length) }, worker));
    return retry ? 'retry' : 'ok';
  }

  private async processEvent(
    event: RawContractEvent,
    relayContext: TracingContext,
  ): Promise<'ok' | 'retry'> {
    const relayStart = Date.now();
    // ── event_relay span ───────────────────────────────────────────────
    // Parent is the poll span so spans form a coherent tree:
    // rpc_poll → event_relay (one child per event)
    const relaySpan = this.tracer.startSpan('event_relay', relayContext);
    // Low-cardinality attributes only — event ID and contract ID are stable
    // identifiers, not user-data payloads. The event value is redacted by
    // the tracer (redactPayload: true by default).
    relaySpan.setAttribute('event.id', event.id);
    relaySpan.setAttribute('event.contract_id', event.contractId);
    relaySpan.setAttribute('event.ledger', event.ledger);
    // Hand the relay span's context to the handler so downstream senders nest
    // their spans (rpc_poll → event_relay → webhook) instead of starting a
    // fresh root trace per delivery.
    const handlerContext: TracingContext = { traceId: relaySpan.traceId, spanId: relaySpan.spanId };

    this.logger.info('horizon-listener: received contract event', event);
    const maxEventAttempts = this.eventRetry ? Math.max(1, this.eventRetry.maxRetries ?? 3) : 1;
    let eventError: unknown;
    let eventSucceeded = false;

    for (let eventAttempt = 1; eventAttempt <= maxEventAttempts; eventAttempt += 1) {
      try {
        await this.handler(event, handlerContext);
        eventSucceeded = true;
        break;
      } catch (err) {
        eventError = err;
        if (eventAttempt >= maxEventAttempts) {
          break;
        }

        const delayMs = computeBackoffDelayMs(eventAttempt, this.eventRetry);
        this.logger.warn(
          `horizon-listener: onEvent failed (attempt ${eventAttempt}/${maxEventAttempts}), retrying in ${delayMs}ms`,
          err,
        );
        await this.sleep(delayMs);
      }
    }

    if (eventSucceeded) {
      const relayDuration = Date.now() - relayStart;
      this.metrics.counter.inc('event_relay', 'success');
      this.metrics.histogram.observe('event_relay', relayDuration);
      relaySpan.end('ok');
    } else {
      const relayDuration = Date.now() - relayStart;
      this.logger.error('horizon-listener: onEvent handler threw', eventError);
      this.metrics.counter.inc('event_relay', 'failure');
      this.metrics.histogram.observe('event_relay', relayDuration);
      relaySpan.end(
        'error',
        eventError instanceof Error ? eventError : new Error(String(eventError)),
      );
      const failureLifecycle = hasFinalFailureLifecycle(eventError) ? eventError : undefined;
      if (failureLifecycle) {
        try {
          await failureLifecycle.finalizeFailure();
        } catch (failureErr) {
          this.logger.error('horizon-listener: final event failure handling threw', failureErr);
          return 'retry';
        }
      }
      if (this.onEventFailure) {
        try {
          await this.onEventFailure(event, eventError);
        } catch (failureErr) {
          this.logger.error('horizon-listener: onEventFailure handler threw', failureErr);
          if (!this.continueOnFailureHandlerError) {
            // Do not advance the cursor: the event was neither delivered nor
            // stored. The caller retries the page with backoff.
            return 'retry';
          }
          this.metrics.counter.inc('event_relay', 'failure_handler_error');
        }
      }
      failureLifecycle?.completeFailure();
    }
    return 'ok';
  }

  /**
   * Stops the listener loop and cancels any in-flight backoff sleep.
   *
   * @example
   * ```ts
   * process.on('SIGTERM', () => listener.stop());
   * ```
   */
  stop(): void {
    this.running = false;
    this.sleepAbortController?.abort();
  }

  /**
   * Stops the listener and waits for the in-flight loop to wind down. A
   * subsequent `start()` also waits for the previous loop to finish.
   */
  async stopAndWait(): Promise<void> {
    this.stop();
    await this.runPromise;
  }

  /**
   * Returns a snapshot of the listener's current health/progress state, for
   * use in liveness/readiness probes or status dashboards.
   *
   * @example
   * ```ts
   * app.get('/health', (_req, res) => {
   *   const status = listener.getStatus();
   *   res.status(status.running ? 200 : 503).json(status);
   * });
   * ```
   */
  getStatus(): {
    running: boolean;
    cursor: string | undefined;
    consecutiveFailures: number;
    backfilling: boolean;
  } {
    return {
      running: this.running,
      cursor: this.cursor,
      consecutiveFailures: this.attempt,
      backfilling: this.backfilling,
    };
  }
}
