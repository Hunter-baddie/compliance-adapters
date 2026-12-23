/**
 * Copyright (c) 2026 stellar-compliance-kit
 * SPDX-License-Identifier: MIT
 */

import type { RawContractEvent } from './eventSource';
import { type AnyMetricsRegistry, NoopMetricsRegistry } from './metrics';
import type { TracingContext } from './tracing';

/** Matches MESSAGE_SCHEMA_VERSION; kept local so a bus sink has no HTTP dependency. */
const MESSAGE_SCHEMA_VERSION = 1;

/**
 * A sink for decoded contract events. `WebhookSender` already satisfies this
 * interface, so the listener can forward to webhooks, a message bus, or any
 * custom destination without changing `HorizonListener`.
 *
 * `send` optionally receives the relay tracing context from the listener's
 * `onEvent` handler so HTTP sinks can nest their delivery spans under the
 * `event_relay` span; sinks that don't trace simply ignore it.
 */
export interface EventForwarder {
  send(event: RawContractEvent, context?: TracingContext): Promise<void>;
  /** Flush buffered events / release resources. Optional for simple sinks. */
  stop?(): Promise<void>;
}

/** Structural subset of a kafkajs producer (`producer.send`), so no new dependency is required. */
export interface KafkaProducer {
  send(record: {
    topic: string;
    messages: Array<{
      key?: string | null;
      value: string;
      headers?: Record<string, string>;
    }>;
  }): Promise<unknown>;
  disconnect?(): Promise<void>;
}

export interface KafkaForwarderOptions {
  /** Kafka topic to publish events to. */
  topic: string;
  /** A kafkajs-compatible producer (or an adapter for another client). */
  producer: KafkaProducer;
  /** Message key. Defaults to the stable event id, which preserves per-event deduplication. */
  keyFromEvent?: (event: RawContractEvent) => string;
  /** Additional headers merged with the standard compliance headers. */
  headers?: (event: RawContractEvent) => Record<string, string>;
  /** Records success/failure counters and latency for the `forward` phase. */
  metrics?: AnyMetricsRegistry;
}

/**
 * Forwards contract events to Kafka. The message value is a decoded JSON
 * envelope with the same schema version used by webhook deliveries; the
 * `Idempotency-Key` header is the stable event id so consumers can dedupe.
 */
export class KafkaForwarder implements EventForwarder {
  private readonly topic: string;
  private readonly producer: KafkaProducer;
  private readonly keyFromEvent: (event: RawContractEvent) => string;
  private readonly extraHeaders: (event: RawContractEvent) => Record<string, string>;
  private readonly metrics: AnyMetricsRegistry;

  constructor(options: KafkaForwarderOptions) {
    if (!options.topic) throw new Error('horizon-listener: KafkaForwarder requires a `topic`');
    if (!options.producer || typeof options.producer.send !== 'function') {
      throw new Error(
        'horizon-listener: KafkaForwarder requires a `producer` with a send() method',
      );
    }
    this.topic = options.topic;
    this.producer = options.producer;
    this.keyFromEvent = options.keyFromEvent ?? ((event) => event.id);
    this.extraHeaders = options.headers ?? (() => ({}));
    this.metrics = options.metrics ?? new NoopMetricsRegistry();
  }

  async send(event: RawContractEvent, _context?: TracingContext): Promise<void> {
    // `_context` (the relay tracing context) is accepted for interface
    // compatibility with HTTP sinks; Kafka messages carry no spans of their
    // own, so it is intentionally unused here.
    const start = Date.now();
    try {
      await this.producer.send({
        topic: this.topic,
        messages: [
          {
            key: this.keyFromEvent(event),
            value: JSON.stringify({
              schemaVersion: MESSAGE_SCHEMA_VERSION,
              event,
            }),
            headers: {
              'Content-Type': 'application/json',
              'X-Compliance-Schema-Version': String(MESSAGE_SCHEMA_VERSION),
              'Idempotency-Key': event.id,
              ...this.extraHeaders(event),
            },
          },
        ],
      });
      this.metrics.counter.inc('forward', 'success');
      this.metrics.histogram.observe('forward', Date.now() - start);
    } catch (error) {
      this.metrics.counter.inc('forward', 'failure');
      this.metrics.histogram.observe('forward', Date.now() - start);
      throw error instanceof Error ? error : new Error(String(error));
    }
  }

  /** Disconnect the producer, if it supports it. Safe to call on shutdown. */
  async stop(): Promise<void> {
    await this.producer.disconnect?.();
  }
}

/** Structural subset of an SQS client (`client.sendMessageBatch`), so no AWS SDK dependency is required. */
export interface SqsClient {
  sendMessageBatch(params: {
    QueueUrl: string;
    Entries: Array<{
      Id: string;
      MessageBody: string;
      MessageAttributes?: Record<
        string,
        { DataType: string; StringValue?: string; BinaryValue?: Uint8Array }
      >;
    }>;
  }): Promise<{
    Successful?: Array<{ Id: string }>;
    Failed?: Array<{ Id: string; Code?: string; Message?: string; SenderFault?: boolean }>;
  }>;
}

export interface SqsForwarderOptions {
  /** SQS queue URL to publish events to. */
  queueUrl: string;
  /** An SQS-compatible client (or an adapter for another client). */
  client: SqsClient;
  /** Maximum messages per SendMessageBatch call. Defaults to 10 and is clamped to 10. */
  maxBatchSize?: number;
  /** How long to buffer events before flushing. Defaults to 0 (flush on next tick). */
  flushIntervalMs?: number;
  /** Records success/failure counters and latency for the `forward` phase. */
  metrics?: AnyMetricsRegistry;
}

interface PendingSqsEvent {
  event: RawContractEvent;
  resolve: () => void;
  reject: (error: Error) => void;
}

/** SQS SendMessageBatch accepts at most 10 entries per call. */
const SQS_MAX_BATCH_SIZE = 10;

/**
 * Forwards contract events to an AWS SQS queue. Events are buffered and sent
 * in batches of at most 10 via SendMessageBatch; the message body is the same
 * decoded JSON envelope used by webhook and Kafka deliveries, and the stable
 * event id is carried as a message attribute so consumers can dedupe.
 */
export class SqsForwarder implements EventForwarder {
  private readonly queueUrl: string;
  private readonly client: SqsClient;
  private readonly maxBatchSize: number;
  private readonly flushIntervalMs: number;
  private readonly metrics: AnyMetricsRegistry;
  private buffer: PendingSqsEvent[] = [];
  private timer: ReturnType<typeof setTimeout> | undefined;
  private flushing: Promise<void> | undefined;
  private stopped = false;

  constructor(options: SqsForwarderOptions) {
    if (!options.queueUrl) {
      throw new Error('horizon-listener: SqsForwarder requires a `queueUrl`');
    }
    if (!options.client || typeof options.client.sendMessageBatch !== 'function') {
      throw new Error(
        'horizon-listener: SqsForwarder requires a `client` with a sendMessageBatch() method',
      );
    }
    const requested = options.maxBatchSize ?? SQS_MAX_BATCH_SIZE;
    if (!Number.isFinite(requested) || requested < 1) {
      throw new Error('horizon-listener: SqsForwarder `maxBatchSize` must be a positive number');
    }
    this.queueUrl = options.queueUrl;
    this.client = options.client;
    this.maxBatchSize = Math.min(Math.floor(requested), SQS_MAX_BATCH_SIZE);
    this.flushIntervalMs = Math.max(0, options.flushIntervalMs ?? 0);
    this.metrics = options.metrics ?? new NoopMetricsRegistry();
  }

  send(event: RawContractEvent): Promise<void> {
    if (this.stopped) {
      return Promise.reject(new Error('horizon-listener: SqsForwarder has been stopped'));
    }
    return new Promise<void>((resolve, reject) => {
      this.buffer.push({ event, resolve, reject });
      if (this.buffer.length >= this.maxBatchSize) {
        void this.flush();
      } else if (this.flushIntervalMs === 0) {
        this.scheduleFlush();
      } else if (this.timer === undefined) {
        this.timer = setTimeout(() => {
          this.timer = undefined;
          void this.flush();
        }, this.flushIntervalMs);
      }
    });
  }

  private scheduleFlush(): void {
    if (this.timer !== undefined) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      void this.flush();
    }, 0);
  }

  private clearTimer(): void {
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
  }

  /** Flush all buffered events in batches of at most `maxBatchSize`. */
  private flush(): Promise<void> {
    if (this.flushing) {
      return this.flushing.then(() => this.flush());
    }
    this.clearTimer();
    if (this.buffer.length === 0) return Promise.resolve();

    const run = async (): Promise<void> => {
      while (this.buffer.length > 0) {
        const batch = this.buffer.splice(0, this.maxBatchSize);
        await this.sendBatch(batch);
      }
    };

    this.flushing = run().finally(() => {
      this.flushing = undefined;
    });
    return this.flushing;
  }

  private async sendBatch(batch: PendingSqsEvent[]): Promise<void> {
    const start = Date.now();
    const byId = new Map<string, PendingSqsEvent>();
    const entries = batch.map((pending, index) => {
      const id = String(index);
      byId.set(id, pending);
      return {
        Id: id,
        MessageBody: JSON.stringify({
          schemaVersion: MESSAGE_SCHEMA_VERSION,
          event: pending.event,
        }),
        MessageAttributes: {
          'Content-Type': { DataType: 'String', StringValue: 'application/json' },
          'X-Compliance-Schema-Version': {
            DataType: 'Number',
            StringValue: String(MESSAGE_SCHEMA_VERSION),
          },
          'Idempotency-Key': { DataType: 'String', StringValue: pending.event.id },
        },
      };
    });

    try {
      const result = await this.client.sendMessageBatch({
        QueueUrl: this.queueUrl,
        Entries: entries,
      });
      const failed = new Map<string, { Code?: string; Message?: string }>();
      for (const failure of result?.Failed ?? []) {
        failed.set(failure.Id, failure);
      }
      for (const [id, pending] of byId) {
        const failure = failed.get(id);
        if (failure) {
          pending.reject(
            new Error(
              `horizon-listener: SQS SendMessageBatch failed for event ${pending.event.id}: ${
                failure.Code ?? 'UnknownError'
              }${failure.Message ? ` (${failure.Message})` : ''}`,
            ),
          );
        } else {
          pending.resolve();
        }
      }
      if (failed.size > 0) {
        this.metrics.counter.inc('forward', 'failure');
      } else {
        this.metrics.counter.inc('forward', 'success');
      }
      this.metrics.histogram.observe('forward', Date.now() - start);
    } catch (error) {
      const err = error instanceof Error ? error : new Error(String(error));
      for (const pending of batch) pending.reject(err);
      this.metrics.counter.inc('forward', 'failure');
      this.metrics.histogram.observe('forward', Date.now() - start);
    }
  }

  /** Flush any buffered events and release resources. Safe to call on shutdown. */
  async stop(): Promise<void> {
    this.stopped = true;
    this.clearTimer();
    if (this.flushing) {
      await this.flushing;
    }
    await this.flush();
  }
}
