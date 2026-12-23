/**
 * Copyright (c) 2026 stellar-compliance-kit
 * SPDX-License-Identifier: MIT
 */

/**
 * horizon-listener's phase-specific binding of the generic
 * `@compliance-adapters/metrics` registry (shared with sanctions-oracle).
 *
 * Phases tracked
 * ──────────────
 * rpc_poll    — each call to `eventSource.getEvents()`
 * event_relay — each call to the `onEvent` handler (one per received event)
 * webhook     — each call to an HTTP `WebhookSender.send()` (tracked at call site)
 * forward     — each Kafka or SQS forwarding operation
 *
 * Gauges
 * ──────
 * listener_lag_ledgers — latest ledger reported by RPC minus the last processed
 *                        ledger (stable name, independent of the prefix)
 * <prefix>_ledger_lag  — deprecated alias of `listener_lag_ledgers`
 */

import {
  MetricsRegistry as GenericMetricsRegistry,
  NoopMetricsRegistry as GenericNoopMetricsRegistry,
  type Counter,
  type Gauge,
  type Histogram,
  type Outcome,
  type PhaseMetricsRegistryOptions,
} from '@compliance-adapters/metrics';

export {
  DEFAULT_HISTOGRAM_BUCKETS,
  metricsHandler,
  OtlpMetricsExporter,
} from '@compliance-adapters/metrics';
export type { Counter, Gauge, Histogram, Outcome };

export type Phase = 'rpc_poll' | 'event_relay' | 'webhook' | 'forward' | 'rpc_failover';

const PHASES: Phase[] = ['rpc_poll', 'event_relay', 'webhook', 'forward', 'rpc_failover'];

/**
 * Canonical name of the lag gauge: how many ledgers the listener is behind the
 * chain head. Kept unprefixed so operator alerting rules written against the
 * documented name keep working regardless of `prefix`.
 */
export const LISTENER_LAG_LEDGERS_METRIC = 'listener_lag_ledgers';

/** `prefix` defaults to `horizon_listener`. */
export type MetricsRegistryOptions = PhaseMetricsRegistryOptions<Phase>;

/**
 * Holds a counter and a histogram for horizon-listener phases.
 *
 * Pass an instance to `HorizonListenerOptions.metrics` (or
 * `HttpWebhookSenderOptions.metrics`) to enable recording.  Omit it entirely
 * to use the built-in no-op registry — there is zero overhead.
 *
 * @example
 * ```ts
 * import { MetricsRegistry } from 'horizon-listener';
 *
 * const metrics = new MetricsRegistry({ prefix: 'my_listener' });
 * metrics.setLedgerLag(3);
 * console.log(metrics.expose()); // Prometheus text exposition
 * ```
 */
export class MetricsRegistry extends GenericMetricsRegistry<Phase> {
  private readonly gaugePrefix: string;
  private ledgerLag = 0;
  private dlqSize = 0;
  private failureHandlerErrors = 0;

  constructor(options: MetricsRegistryOptions = {}) {
    const prefix = options.prefix ?? 'horizon_listener';
    super({ ...options, prefix, phases: PHASES });
    this.gaugePrefix = prefix;
  }

  /**
   * Increments the `<prefix>_failure_handler_errors_total` counter.
   *
   * Recorded when `onEvent` fails and the `onEventFailure` handler throws as
   * well, so the event was neither delivered nor dead-lettered.
   *
   * @example
   * ```ts
   * const metrics = new MetricsRegistry();
   * metrics.incFailureHandlerErrors();
   * metrics.getFailureHandlerErrors(); // 1
   * ```
   */
  incFailureHandlerErrors(): void {
    this.failureHandlerErrors += 1;
  }

  /** Returns the number of failure-handler errors recorded so far. */
  getFailureHandlerErrors(): number {
    return this.failureHandlerErrors;
  }

  /**
   * Sets the `<prefix>_ledger_lag` gauge (latest ledger − processed ledger).
   *
   * @example
   * ```ts
   * const metrics = new MetricsRegistry();
   * metrics.setLedgerLag(5);
   * metrics.getLedgerLag(); // 5
   * ```
   */
  setLedgerLag(lag: number): void {
    this.ledgerLag = lag;
  }

  /**
   * Returns the most recently recorded ledger lag.
   *
   * @example
   * ```ts
   * const metrics = new MetricsRegistry();
   * metrics.setLedgerLag(2);
   * metrics.getLedgerLag(); // 2
   * ```
   */
  getLedgerLag(): number {
    return this.ledgerLag;
  }

  /** Sets the `<prefix>_dlq_size` gauge (current dead-letter queue depth). */
  setDlqSize(size: number): void {
    this.dlqSize = size;
  }

  getDlqSize(): number {
    return this.dlqSize;
  }

  /**
   * Renders all metrics in Prometheus text exposition format, including the
   * `ledger_lag` gauge.
   *
   * @example
   * ```ts
   * const metrics = new MetricsRegistry({ prefix: 'demo' });
   * metrics.setLedgerLag(1);
   * const text = metrics.expose();
   * // contains: demo_ledger_lag 1
   * ```
   */
  override expose(): string {
    const legacyName = `${this.gaugePrefix}_ledger_lag`;
    const name = LISTENER_LAG_LEDGERS_METRIC;
    const dlqName = `${this.gaugePrefix}_dlq_size`;
    const failureHandlerErrorsName = `${this.gaugePrefix}_failure_handler_errors_total`;
    return (
      super.expose() +
      `# HELP ${name} Number of ledgers the listener is behind the chain head\n` +
      `# TYPE ${name} gauge\n${name} ${this.ledgerLag}\n` +
      `# HELP ${legacyName} Deprecated alias of ${name}\n` +
      `# TYPE ${legacyName} gauge\n${legacyName} ${this.ledgerLag}\n` +
      `# HELP ${dlqName} Current number of dead-lettered events\n` +
      `# TYPE ${dlqName} gauge\n${dlqName} ${this.dlqSize}\n` +
      `# HELP ${failureHandlerErrorsName} Number of events whose failure handler threw\n` +
      `# TYPE ${failureHandlerErrorsName} counter\n${failureHandlerErrorsName} ${this.failureHandlerErrors}\n`
    );
  }
}

/**
 * A no-op registry that discards all observations.
 * Used as the default so callers that don't provide a registry pay no cost.
 *
 * @example
 * ```ts
 * import { NoopMetricsRegistry } from 'horizon-listener';
 *
 * const metrics = new NoopMetricsRegistry();
 * metrics.setLedgerLag(10);   // discarded
 * metrics.getLedgerLag();     // 0
 * ```
 */
export class NoopMetricsRegistry extends GenericNoopMetricsRegistry<Phase> {
  /**
   * Discards the provided ledger lag.
   *
   * @example
   * ```ts
   * new NoopMetricsRegistry().setLedgerLag(42); // no-op
   * ```
   */
  setLedgerLag(_lag: number): void {}

  /**
   * Always returns `0`.
   *
   * @example
   * ```ts
   * new NoopMetricsRegistry().getLedgerLag(); // 0
   * ```
   */
  getLedgerLag(): number {
    return 0;
  }

  setDlqSize(_size: number): void {}

  getDlqSize(): number {
    return 0;
  }

  incFailureHandlerErrors(): void {}

  getFailureHandlerErrors(): number {
    return 0;
  }
}

export type AnyMetricsRegistry = MetricsRegistry | NoopMetricsRegistry;
