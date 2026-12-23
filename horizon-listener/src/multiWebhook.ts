/**
 * Copyright (c) 2026 stellar-compliance-kit
 * SPDX-License-Identifier: MIT
 */

import type { DeadLetterQueue } from './deadLetterQueue';
import type { RawContractEvent } from './eventSource';
import type { TracingContext } from './tracing';
import type { WebhookSender } from './webhook';

/**
 * A single fan-out destination for {@link MultiWebhookSender}.
 *
 * @example
 * ```ts
 * const target: WebhookTarget = {
 *   name: 'siem',
 *   sender: new HttpWebhookSender({ url: 'https://siem.example.com/events' }),
 *   required: true,
 * };
 * ```
 */
export interface WebhookTarget {
  /** Human-readable name used in error messages (e.g. `"siem"`). */
  name: string;
  /**
   * The sender for this target. Retry/backoff is owned by the sender itself
   * (e.g. `HttpWebhookSender` with its own `maxRetries`), so each target
   * retries independently of the others.
   */
  sender: WebhookSender;
  /**
   * Required targets must confirm delivery for the event to be acknowledged.
   * Optional targets never block acknowledgement. Defaults to `true`.
   */
  required?: boolean;
  /** Per-target dead-letter queue; receives the event when this target fails. */
  deadLetterQueue?: DeadLetterQueue;
}

/**
 * Options accepted by the {@link MultiWebhookSender} constructor.
 *
 * @example
 * ```ts
 * const options: MultiWebhookSenderOptions = {
 *   targets: [
 *     { name: 'siem', sender: siemSender },
 *     { name: 'audit', sender: auditSender, required: false },
 *   ],
 * };
 * ```
 */
export interface MultiWebhookSenderOptions {
  targets: WebhookTarget[];
}

/**
 * Thrown by {@link MultiWebhookSender.send} when one or more required targets
 * failed. `failures` lists every failed target (required and optional).
 *
 * @example
 * ```ts
 * try {
 *   await sender.send(event);
 * } catch (err) {
 *   if (err instanceof MultiWebhookDeliveryError) {
 *     for (const failure of err.failures) {
 *       console.error(failure.target, failure.required, failure.error.message);
 *     }
 *   }
 * }
 * ```
 */
export class MultiWebhookDeliveryError extends Error {
  constructor(
    message: string,
    public readonly failures: { target: string; required: boolean; error: Error }[],
    private readonly finalizeCallback: () => Promise<void> = async () => {},
    private readonly completeCallback: () => void = () => {},
  ) {
    super(message);
    this.name = 'MultiWebhookDeliveryError';
  }

  /**
   * Writes per-target dead letters after event retries are exhausted.
   * `HorizonListener` invokes this automatically; direct callers should invoke
   * it after they have finished retrying this error.
   */
  finalizeFailure(): Promise<void> {
    return this.finalizeCallback();
  }

  /**
   * Releases retry state after the terminal failure has been handled.
   * `HorizonListener` invokes this automatically after its failure handler.
   */
  completeFailure(): void {
    this.completeCallback();
  }
}

interface TargetDeliveryState {
  succeeded: boolean;
  deadLettered: boolean;
  error?: Error;
}

interface EventDeliveryState {
  targets: Map<string, TargetDeliveryState>;
}

/**
 * Fans each event out to N targets concurrently. Targets fail independently:
 * a slow or failing target never blocks delivery to the others.
 *
 * - `send` resolves once every **required** target has confirmed delivery.
 * - Targets that have already accepted an event are skipped during event
 *   retries.
 * - A failed **optional** target is dead-lettered (if it has a DLQ) and
 *   otherwise ignored; the event is still acknowledged.
 * - A failed **required** target rejects with {@link MultiWebhookDeliveryError}.
 *   Its DLQ entries are written after the listener exhausts its event retries.
 *
 * @example
 * ```ts
 * const sender = new MultiWebhookSender({
 *   targets: [
 *     { name: 'siem', sender: siemSender },
 *     { name: 'audit', sender: auditSender, required: false, deadLetterQueue: auditDlq },
 *   ],
 * });
 *
 * await sender.send(event);
 * ```
 */
export class MultiWebhookSender implements WebhookSender {
  private readonly targets: WebhookTarget[];
  private readonly eventStates = new Map<string, EventDeliveryState>();

  /**
   * @example
   * ```ts
   * const sender = new MultiWebhookSender({
   *   targets: [{ name: 'siem', sender: new HttpWebhookSender({ url }) }],
   * });
   * ```
   */
  constructor(options: MultiWebhookSenderOptions) {
    if (!options.targets || options.targets.length === 0) {
      throw new Error('horizon-listener: MultiWebhookSender requires at least one target');
    }
    const names = new Set<string>();
    for (const target of options.targets) {
      if (names.has(target.name)) {
        throw new Error(
          `horizon-listener: MultiWebhookSender duplicate target name "${target.name}"`,
        );
      }
      names.add(target.name);
    }
    this.targets = options.targets;
  }

  /**
   * Deliver `event` to every target concurrently, nesting each target's
   * delivery span under the supplied relay `context` when the target's sender
   * supports it.
   *
   * @example
   * ```ts
   * await sender.send({
   *   contractId: 'C...',
   *   ledger: 12345,
   *   topics: ['transfer'],
   *   value: { amount: '100' },
   * });
   * ```
   */
  async send(event: RawContractEvent, context?: TracingContext): Promise<void> {
    let state = this.eventStates.get(event.id);
    if (!state) {
      state = {
        targets: new Map(
          this.targets.map((target) => [
            target.name,
            { succeeded: false, deadLettered: false } satisfies TargetDeliveryState,
          ]),
        ),
      };
      this.eventStates.set(event.id, state);
    }

    const pendingTargets = this.targets.filter(
      (target) => !state!.targets.get(target.name)!.succeeded,
    );
    const results = await Promise.allSettled(
      pendingTargets.map((target) => target.sender.send(event, context)),
    );

    const failures: { target: string; required: boolean; error: Error }[] = [];
    await Promise.all(
      results.map(async (result, i) => {
        const target = pendingTargets[i];
        const targetState = state!.targets.get(target.name)!;
        if (result.status === 'fulfilled') {
          targetState.succeeded = true;
          targetState.error = undefined;
          return;
        }
        const error =
          result.reason instanceof Error ? result.reason : new Error(String(result.reason));
        targetState.error = error;
        failures.push({ target: target.name, required: target.required ?? true, error });
      }),
    );

    const requiredFailures = failures.filter((failure) => failure.required);
    if (requiredFailures.length > 0) {
      throw new MultiWebhookDeliveryError(
        `horizon-listener: required webhook target(s) failed: ${requiredFailures
          .map((failure) => `${failure.target} (${failure.error.message})`)
          .join(', ')}`,
        failures,
        () => this.deadLetterFailedTargets(event, state!),
        () => this.eventStates.delete(event.id),
      );
    }

    // Keep successful-target state if DLQ persistence fails so a listener
    // retry only redelivers targets that have not accepted this event yet.
    await this.deadLetterFailedTargets(event, state);
    this.eventStates.delete(event.id);
  }

  private async deadLetterFailedTargets(
    event: RawContractEvent,
    state: EventDeliveryState,
  ): Promise<void> {
    const results = await Promise.allSettled(
      this.targets.map(async (target) => {
        const targetState = state.targets.get(target.name)!;
        if (targetState.succeeded || targetState.deadLettered || !target.deadLetterQueue) return;
        if (targetState.error === undefined) return;
        await target.deadLetterQueue.enqueue(event, targetState.error);
        targetState.deadLettered = true;
      }),
    );
    const failure = results.find((result) => result.status === 'rejected');
    if (failure?.status === 'rejected') {
      throw failure.reason;
    }
  }
}
