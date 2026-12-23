/**
 * Copyright (c) 2026 stellar-compliance-kit
 * SPDX-License-Identifier: MIT
 */

/**
 * Lightweight, zero-dependency metrics shared across compliance-adapters
 * packages.
 *
 * Design goals
 * ─────────────
 * • Low-cardinality: labels are `phase` and `outcome` only. Consuming
 *   packages supply their own bounded `Phase` union (e.g. horizon-listener's
 *   `'rpc_poll' | 'event_relay' | 'webhook' | 'forward'`) — never ledger IDs, contract
 *   addresses, transaction hashes, or cursor values.
 * • Prometheus-compatible: `MetricsRegistry.expose()` returns a Prometheus
 *   text-format string suitable for scraping from a `/metrics` endpoint.
 * • Optional: `NoopMetricsRegistry` is a zero-overhead default. Operators who
 *   want visibility pass their own `MetricsRegistry` instance; code paths
 *   that receive no registry stay completely side-effect-free.
 */

export type Outcome = 'success' | 'failure' | 'cancelled';

/**
 * Escape a label value per the Prometheus exposition format:
 * `\` → `\\`, `"` → `\"`, newline → `\n`.
 *
 * @example
 * ```ts
 * escapeLabelValue('rpc"poll'); // => 'rpc\\"poll'
 * escapeLabelValue('a\nb');     // => 'a\\nb'
 * ```
 */
export function escapeLabelValue(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/\n/g, '\\n').replace(/"/g, '\\"');
}

/**
 * Escape HELP text per the Prometheus exposition format:
 * `\` → `\\`, newline → `\n`.
 *
 * @example
 * ```ts
 * escapeHelp('Total requests\nby phase'); // => 'Total requests\\nby phase'
 * ```
 */
export function escapeHelp(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/\n/g, '\\n');
}

/** A single counter: monotonically increasing integer keyed by phase+outcome. */
export interface Counter<Phase extends string> {
  inc(phase: Phase, outcome: Outcome): void;
  get(phase: Phase, outcome: Outcome): number;
}

/**
 * A histogram that tracks duration samples in configurable buckets (ms).
 * Exposes `count`, `sum`, and per-bucket cumulative counts for Prometheus.
 */
export interface Histogram<Phase extends string> {
  observe(phase: Phase, durationMs: number): void;
  /**
   * Returns `{ count, sum, buckets }` for a given phase.
   * `buckets` maps upper-bound (ms) → cumulative count of observations ≤ that
   * bound. An `+Inf` bucket is appended automatically.
   */
  snapshot(phase: Phase): { count: number; sum: number; buckets: Map<number | '+Inf', number> };
}

/** Snapshot of a summary's observations for one phase. */
export interface SummarySnapshot {
  count: number;
  sum: number;
  /** Configured quantile → observed value (linear interpolation). */
  quantiles: Map<number, number>;
}

/**
 * A summary tracks the distribution of arbitrary observed values and exposes
 * configurable quantiles (e.g. p50/p90/p99) alongside count and sum.
 */
export interface Summary<Phase extends string> {
  observe(phase: Phase, value: number): void;
  snapshot(phase: Phase): SummarySnapshot;
}

/**
 * A gauge holding a current value (e.g. queue depth, ledger lag, cache size)
 * that can go up and down, keyed by phase.
 */
export interface Gauge<Phase extends string> {
  set(phase: Phase, value: number): void;
  inc(phase: Phase, amount?: number): void;
  dec(phase: Phase, amount?: number): void;
  get(phase: Phase): number;
}

/**
 * Default cap for distinct label series per metric before overflow folding.
 *
 * @example
 * ```ts
 * new MetricsRegistry({ phases: ['rpc_poll'], prefix: 'x', maxSeries: DEFAULT_MAX_SERIES });
 * ```
 */
export const DEFAULT_MAX_SERIES = 1000;

/**
 * Label value used for the folded overflow series.
 *
 * @example
 * ```ts
 * registry.counter.get(OVERFLOW_LABEL as Phase, 'success');
 * ```
 */
export const OVERFLOW_LABEL = '__overflow__';

/** Warns at most once per registry when the series cap is first exceeded. */
function makeWarnOnce(onWarn?: () => void): () => void {
  let warned = false;
  return () => {
    if (warned) return;
    warned = true;
    if (onWarn) onWarn();
    else console.warn('metrics: maxSeries exceeded, folding new label sets into __overflow__');
  };
}

// ── Counter implementation ────────────────────────────────────────────────────

class DefaultCounter<Phase extends string> implements Counter<Phase> {
  private readonly data = new Map<string, number>();
  private overflowTotal = 0;
  private readonly maxSeries: number;
  private readonly warnOnce: () => void;

  constructor(maxSeries: number = DEFAULT_MAX_SERIES, warnOnce: () => void = () => undefined) {
    this.maxSeries = maxSeries;
    this.warnOnce = warnOnce;
  }

  private key(phase: Phase, outcome: Outcome): string {
    return `${phase}:${outcome}`;
  }

  inc(phase: Phase, outcome: Outcome): void {
    const k = this.key(phase, outcome);
    if (this.data.has(k)) {
      this.data.set(k, this.data.get(k)! + 1);
      return;
    }
    if (this.data.size >= this.maxSeries) {
      this.overflowTotal += 1;
      this.warnOnce();
      return;
    }
    this.data.set(k, 1);
  }

  get(phase: Phase, outcome: Outcome): number {
    if ((phase as string) === OVERFLOW_LABEL) return this.overflowTotal;
    return this.data.get(this.key(phase, outcome)) ?? 0;
  }

  /** Total increments folded into the overflow series. */
  getOverflowTotal(): number {
    return this.overflowTotal;
  }
}

// ── Histogram implementation ──────────────────────────────────────────────────

/**
 * Default bucket upper-bounds (ms).  They cover sub-millisecond fast paths all
 * the way through 10 s network timeouts typical for RPC calls.
 *
 * @example
 * ```ts
 * new MetricsRegistry({
 *   phases: ['rpc_poll'],
 *   prefix: 'horizon_listener',
 *   histogramBuckets: DEFAULT_HISTOGRAM_BUCKETS,
 * });
 * ```
 */
export const DEFAULT_HISTOGRAM_BUCKETS = [5, 25, 100, 250, 500, 1000, 2500, 5000, 10000];

class DefaultHistogram<Phase extends string> implements Histogram<Phase> {
  private readonly buckets: number[];
  // phase → raw observation list
  private readonly observations = new Map<Phase, number[]>();
  private readonly maxSeries: number;
  private readonly warnOnce: () => void;

  constructor(
    buckets: number[] = DEFAULT_HISTOGRAM_BUCKETS,
    maxSeries: number = DEFAULT_MAX_SERIES,
    warnOnce: () => void = () => undefined,
  ) {
    this.buckets = [...buckets].sort((a, b) => a - b);
    this.maxSeries = maxSeries;
    this.warnOnce = warnOnce;
  }

  observe(phase: Phase, durationMs: number): void {
    let target = phase;
    if (!this.observations.has(target) && (target as string) !== OVERFLOW_LABEL) {
      const realSize = this.observations.has(OVERFLOW_LABEL as Phase)
        ? this.observations.size - 1
        : this.observations.size;
      if (realSize >= this.maxSeries) {
        target = OVERFLOW_LABEL as Phase;
        this.warnOnce();
      }
    }
    if (!this.observations.has(target)) {
      this.observations.set(target, []);
    }
    this.observations.get(target)!.push(durationMs);
  }

  snapshot(phase: Phase): { count: number; sum: number; buckets: Map<number | '+Inf', number> } {
    const obs = this.observations.get(phase) ?? [];
    const count = obs.length;
    const sum = obs.reduce((acc, v) => acc + v, 0);

    const bucketMap = new Map<number | '+Inf', number>();
    for (const bound of this.buckets) {
      const cumulative = obs.filter((v) => v <= bound).length;
      bucketMap.set(bound, cumulative);
    }
    // +Inf bucket always equals total count (all observations are ≤ infinity)
    bucketMap.set('+Inf', count);

    return { count, sum, buckets: bucketMap };
  }
}

// ── Summary implementation ────────────────────────────────────────────────────

/** Quantiles exposed by default when a summary is enabled. */
export const DEFAULT_SUMMARY_QUANTILES = [0.5, 0.9, 0.99];

class DefaultSummary<Phase extends string> implements Summary<Phase> {
  private readonly quantiles: number[];
  private readonly observations = new Map<Phase, number[]>();
  private readonly maxSeries: number;
  private readonly warnOnce: () => void;

  constructor(
    quantiles: number[] = DEFAULT_SUMMARY_QUANTILES,
    maxSeries: number = DEFAULT_MAX_SERIES,
    warnOnce: () => void = () => undefined,
  ) {
    this.quantiles = [...quantiles].sort((a, b) => a - b);
    this.maxSeries = maxSeries;
    this.warnOnce = warnOnce;
  }

  observe(phase: Phase, value: number): void {
    let target = phase;
    if (!this.observations.has(target) && (target as string) !== OVERFLOW_LABEL) {
      const realSize = this.observations.has(OVERFLOW_LABEL as Phase)
        ? this.observations.size - 1
        : this.observations.size;
      if (realSize >= this.maxSeries) {
        target = OVERFLOW_LABEL as Phase;
        this.warnOnce();
      }
    }
    if (!this.observations.has(target)) this.observations.set(target, []);
    this.observations.get(target)!.push(value);
  }

  snapshot(phase: Phase): SummarySnapshot {
    const values = [...(this.observations.get(phase) ?? [])].sort((a, b) => a - b);
    const count = values.length;
    const sum = values.reduce((acc, v) => acc + v, 0);
    const quantiles = new Map<number, number>();
    for (const q of this.quantiles) {
      if (count === 0) {
        quantiles.set(q, 0);
        continue;
      }
      // Linear interpolation between the two closest ranks (R-7).
      const position = (count - 1) * q;
      const lower = Math.floor(position);
      const upper = Math.ceil(position);
      const value =
        lower === upper
          ? values[lower]
          : values[lower] + (values[upper] - values[lower]) * (position - lower);
      quantiles.set(q, value);
    }
    return { count, sum, quantiles };
  }
}

// ── Gauge implementation ──────────────────────────────────────────────────────

class DefaultGauge<Phase extends string> implements Gauge<Phase> {
  private readonly values = new Map<Phase, number>();
  private readonly maxSeries: number;
  private readonly warnOnce: () => void;

  constructor(maxSeries: number = DEFAULT_MAX_SERIES, warnOnce: () => void = () => undefined) {
    this.maxSeries = maxSeries;
    this.warnOnce = warnOnce;
  }

  private resolve(phase: Phase): Phase {
    if (this.values.has(phase) || (phase as string) === OVERFLOW_LABEL) return phase;
    const realSize = this.values.has(OVERFLOW_LABEL as Phase)
      ? this.values.size - 1
      : this.values.size;
    if (realSize >= this.maxSeries) {
      this.warnOnce();
      return OVERFLOW_LABEL as Phase;
    }
    return phase;
  }

  set(phase: Phase, value: number): void {
    this.values.set(this.resolve(phase), value);
  }

  inc(phase: Phase, amount = 1): void {
    const target = this.resolve(phase);
    this.values.set(target, (this.values.get(target) ?? 0) + amount);
  }

  dec(phase: Phase, amount = 1): void {
    const target = this.resolve(phase);
    this.values.set(target, (this.values.get(target) ?? 0) - amount);
  }

  get(phase: Phase): number {
    return this.values.get(phase) ?? 0;
  }
}

// ── No-op implementations (disabled metrics) ─────────────────────────────────

class NoopCounter<Phase extends string> implements Counter<Phase> {
  inc(_phase: Phase, _outcome: Outcome): void {}
  get(_phase: Phase, _outcome: Outcome): number {
    return 0;
  }
}

class NoopHistogram<Phase extends string> implements Histogram<Phase> {
  observe(_phase: Phase, _durationMs: number): void {}
  snapshot(_phase: Phase): { count: number; sum: number; buckets: Map<number | '+Inf', number> } {
    return { count: 0, sum: 0, buckets: new Map() };
  }
}

class NoopSummary<Phase extends string> implements Summary<Phase> {
  observe(_phase: Phase, _value: number): void {}
  snapshot(_phase: Phase): SummarySnapshot {
    return { count: 0, sum: 0, quantiles: new Map() };
  }
}

class NoopGauge<Phase extends string> implements Gauge<Phase> {
  set(_phase: Phase, _value: number): void {}
  inc(_phase: Phase, _amount?: number): void {}
  dec(_phase: Phase, _amount?: number): void {}
  get(_phase: Phase): number {
    return 0;
  }
}

// ── Registry ──────────────────────────────────────────────────────────────────

export interface MetricsRegistryOptions<Phase extends string> {
  /** All phase values the registry should expose in `expose()`. */
  phases: Phase[];
  /** Prefix prepended to every metric name. */
  prefix: string;
  /** Custom histogram bucket boundaries in milliseconds. */
  histogramBuckets?: number[];
  /**
   * Quantiles exposed by the optional summary metric, in [0, 1]. Omit to
   * disable summaries entirely. Use `DEFAULT_SUMMARY_QUANTILES` for defaults.
   */
  summaryQuantiles?: number[];
  /** Enable a summary with the default quantiles. */
  summary?: boolean;
  /**
   * Maximum distinct series per metric (default 1000). Beyond it, new label
   * sets are folded into an `__overflow__` series and a warning is logged
   * once. Guards against unbounded cardinality (e.g. address/URL labels).
   */
  maxSeries?: number;
  /** Called at most once when the series cap is first exceeded. */
  onMaxSeriesExceeded?: () => void;
}

/**
 * Holds a counter and a histogram for a package's phases.
 *
 * Pass an instance to a package's options to enable recording. Omit it
 * entirely to use the built-in no-op registry — there is zero overhead.
 *
 * @example
 * ```ts
 * type Phase = 'rpc_poll' | 'event_relay';
 * const registry = new MetricsRegistry<Phase>({
 *   phases: ['rpc_poll', 'event_relay'],
 *   prefix: 'horizon_listener',
 * });
 *
 * registry.counter.inc('rpc_poll', 'success');
 * registry.histogram.observe('rpc_poll', 42);
 * registry.gauge.set('event_relay', 3);
 *
 * const body = registry.expose(); // Prometheus text format
 * ```
 */
export class MetricsRegistry<Phase extends string> {
  readonly counter: Counter<Phase>;
  readonly histogram: Histogram<Phase>;
  readonly prefix: string;
  readonly phases: readonly Phase[];
  readonly summary: Summary<Phase>;
  readonly gauge: Gauge<Phase>;
  private readonly summaryQuantiles: number[] | undefined;

  constructor(options: MetricsRegistryOptions<Phase>) {
    this.prefix = options.prefix;
    this.phases = options.phases;
    this.summaryQuantiles = options.summaryQuantiles
      ? [...options.summaryQuantiles].sort((a, b) => a - b)
      : options.summary
        ? [...DEFAULT_SUMMARY_QUANTILES]
        : undefined;
    if (this.summaryQuantiles?.some((q) => q < 0 || q > 1 || Number.isNaN(q))) {
      throw new Error(`metrics: summary quantiles must be in [0, 1]`);
    }
    const maxSeries = options.maxSeries ?? DEFAULT_MAX_SERIES;
    const warnOnce = makeWarnOnce(options.onMaxSeriesExceeded);
    this.counter = new DefaultCounter<Phase>(maxSeries, warnOnce);
    this.histogram = new DefaultHistogram<Phase>(options.histogramBuckets, maxSeries, warnOnce);
    this.summary = new DefaultSummary<Phase>(this.summaryQuantiles ?? [], maxSeries, warnOnce);
    this.gauge = new DefaultGauge<Phase>(maxSeries, warnOnce);
  }

  /**
   * Emit a Prometheus text-format exposition for all tracked metrics.
   *
   * Example output:
   * ```
   * # HELP horizon_listener_requests_total Total requests by phase and outcome
   * # TYPE horizon_listener_requests_total counter
   * horizon_listener_requests_total{phase="rpc_poll",outcome="success"} 42
   * ...
   * # HELP horizon_listener_duration_ms_bucket Histogram of phase durations (ms)
   * # TYPE horizon_listener_duration_ms histogram
   * horizon_listener_duration_ms_bucket{phase="rpc_poll",le="5"} 3
   * ...
   * ```
   */
  expose(): string {
    const lines: string[] = [];

    // ── Counter ──────────────────────────────────────────────────────────────
    const counterName = `${this.prefix}_requests_total`;
    lines.push(`# HELP ${counterName} ${escapeHelp('Total requests by phase and outcome')}`);
    lines.push(`# TYPE ${counterName} counter`);

    const outcomes: Outcome[] = ['success', 'failure', 'cancelled'];

    for (const phase of this.phases) {
      for (const outcome of outcomes) {
        const v = this.counter.get(phase, outcome);
        lines.push(
          `${counterName}{phase="${escapeLabelValue(phase)}",outcome="${escapeLabelValue(outcome)}"} ${v}`,
        );
      }
    }
    const overflowTotal =
      this.counter instanceof DefaultCounter ? this.counter.getOverflowTotal() : 0;
    if (overflowTotal > 0) {
      lines.push(`${counterName}{phase="${OVERFLOW_LABEL}",outcome="success"} ${overflowTotal}`);
    }

    // ── Histogram ────────────────────────────────────────────────────────────
    const histName = `${this.prefix}_duration_ms`;
    lines.push(
      `# HELP ${histName}_bucket ${escapeHelp('Histogram of phase durations in milliseconds')}`,
    );
    lines.push(`# TYPE ${histName} histogram`);

    for (const phase of this.phases) {
      const { count, sum, buckets } = this.histogram.snapshot(phase);
      for (const [le, cumCount] of buckets) {
        lines.push(
          `${histName}_bucket{phase="${escapeLabelValue(phase)}",le="${escapeLabelValue(String(le))}"} ${cumCount}`,
        );
      }
      lines.push(`${histName}_sum{phase="${escapeLabelValue(phase)}"} ${sum}`);
      lines.push(`${histName}_count{phase="${escapeLabelValue(phase)}"} ${count}`);
    }

    // ── Summary (opt-in) ─────────────────────────────────────────────────────
    if (this.summaryQuantiles && this.summaryQuantiles.length > 0) {
      const summaryName = `${this.prefix}_summary`;
      lines.push(`# HELP ${summaryName} Summary of observed values by phase`);
      lines.push(`# TYPE ${summaryName} summary`);
      for (const phase of this.phases) {
        const { count, sum, quantiles } = this.summary.snapshot(phase);
        for (const [q, value] of quantiles) {
          lines.push(`${summaryName}{phase="${escapeLabelValue(phase)}",quantile="${q}"} ${value}`);
        }
        lines.push(`${summaryName}_sum{phase="${escapeLabelValue(phase)}"} ${sum}`);
        lines.push(`${summaryName}_count{phase="${escapeLabelValue(phase)}"} ${count}`);
      }
    }

    // ── Gauge ────────────────────────────────────────────────────────────────
    const gaugeName = `${this.prefix}_gauge`;
    lines.push(`# HELP ${gaugeName} Current gauge value by phase`);
    lines.push(`# TYPE ${gaugeName} gauge`);
    for (const phase of this.phases) {
      lines.push(`${gaugeName}{phase="${phase}"} ${this.gauge.get(phase)}`);
    }

    return lines.join('\n') + '\n';
  }
}

// ── Shared no-op singleton ────────────────────────────────────────────────────

/**
 * A no-op registry that discards all observations.
 * Used as the default so callers that don't provide a registry pay no cost.
 *
 * @example
 * ```ts
 * type Phase = 'rpc_poll';
 * const registry: AnyMetricsRegistry<Phase> = new NoopMetricsRegistry<Phase>();
 *
 * registry.counter.inc('rpc_poll', 'success'); // no-op
 * registry.expose();                           // => ''
 * ```
 */
export class NoopMetricsRegistry<Phase extends string> {
  readonly counter: Counter<Phase> = new NoopCounter<Phase>();
  readonly histogram: Histogram<Phase> = new NoopHistogram<Phase>();
  readonly summary: Summary<Phase> = new NoopSummary<Phase>();
  readonly gauge: Gauge<Phase> = new NoopGauge<Phase>();

  expose(): string {
    return '';
  }
}

/**
 * Options accepted by a package's phase-bound registry: everything from
 * `MetricsRegistryOptions` except `phases`, with an optional `prefix` that
 * falls back to the package default.
 */
export type PhaseMetricsRegistryOptions<Phase extends string> = Omit<
  MetricsRegistryOptions<Phase>,
  'phases' | 'prefix'
> & {
  prefix?: string;
};

export type AnyMetricsRegistry<Phase extends string> =
  MetricsRegistry<Phase> | NoopMetricsRegistry<Phase>;

export { metricsHandler, PROMETHEUS_CONTENT_TYPE } from './handler';
export {
  OtlpMetricsExporter,
  toOtlpMetrics,
  type OtlpMetricsExporterOptions,
  type OtlpExportRequest,
} from './otlp';
