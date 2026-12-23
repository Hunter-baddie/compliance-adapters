/**
 * Copyright (c) 2026 stellar-compliance-kit
 * SPDX-License-Identifier: MIT
 */

jest.mock('../src/eventSource', () => ({
  CursorOutOfRangeError: class CursorOutOfRangeError extends Error {},
  StartLedgerInFutureError: class StartLedgerInFutureError extends Error {},
}));

import { InMemoryDeadLetterQueue } from '../src/deadLetterQueue';
import type { EventSource, RawContractEvent } from '../src/eventSource';
import { HorizonListener } from '../src/listener';
import { MultiWebhookDeliveryError, MultiWebhookSender } from '../src/multiWebhook';

const event: RawContractEvent = {
  id: 'evt-multi-webhook',
  contractId: 'C',
  ledger: 1,
  topic: ['transfer'],
  value: {},
};

function makeListener(
  sender: MultiWebhookSender,
  sleep: (ms: number, signal?: AbortSignal) => Promise<void>,
  onEventFailure?: (event: RawContractEvent, error: unknown) => void,
): HorizonListener {
  const eventSource: EventSource = {
    getEvents: jest
      .fn()
      .mockResolvedValueOnce({ events: [event], nextCursor: 'cursor-1' })
      .mockResolvedValue({ events: [], nextCursor: 'cursor-2' }),
  };
  return new HorizonListener({
    eventSource,
    onEvent: (e, context) => sender.send(e, context),
    onEventFailure,
    eventRetry: { maxRetries: 3, jitter: false },
    logger: {
      debug: jest.fn(),
      info: jest.fn(),
      warn: jest.fn(),
      error: jest.fn(),
    },
    pollIntervalMs: 250,
    sleep,
  });
}

describe('MultiWebhookSender retry behavior', () => {
  it('skips successful targets and dead-letters failed targets once after retries', async () => {
    const healthySend = jest.fn().mockResolvedValue(undefined);
    const failingSend = jest.fn().mockRejectedValue(new Error('receiver unavailable'));
    const dlq = new InMemoryDeadLetterQueue();
    const sender = new MultiWebhookSender({
      targets: [
        { name: 'healthy', sender: { send: healthySend } },
        { name: 'unavailable', sender: { send: failingSend }, deadLetterQueue: dlq },
      ],
    });
    const onEventFailure = jest.fn((_failedEvent: RawContractEvent, _error: unknown) =>
      listener.stop(),
    );
    const sleep = jest.fn(async () => {
      expect(dlq.size()).toBe(0);
    });
    const listener = makeListener(sender, sleep, onEventFailure);

    await listener.start();

    expect(healthySend).toHaveBeenCalledTimes(1);
    expect(failingSend).toHaveBeenCalledTimes(3);
    expect(dlq.size()).toBe(1);
    expect(dlq.getAll()[0].event.id).toBe(event.id);
    expect(onEventFailure).toHaveBeenCalledTimes(1);
    expect(onEventFailure.mock.calls[0][1]).toBeInstanceOf(MultiWebhookDeliveryError);
  });

  it('does not dead-letter a target that succeeds on a later retry', async () => {
    const healthySend = jest.fn().mockResolvedValue(undefined);
    const recoveredSend = jest
      .fn()
      .mockRejectedValueOnce(new Error('temporary receiver failure'))
      .mockResolvedValue(undefined);
    const dlq = new InMemoryDeadLetterQueue();
    const sender = new MultiWebhookSender({
      targets: [
        { name: 'healthy', sender: { send: healthySend } },
        { name: 'recovers', sender: { send: recoveredSend }, deadLetterQueue: dlq },
      ],
    });
    let sleepCalls = 0;
    const listener = makeListener(sender, async () => {
      sleepCalls += 1;
      if (sleepCalls === 2) listener.stop();
    });

    await listener.start();

    expect(healthySend).toHaveBeenCalledTimes(1);
    expect(recoveredSend).toHaveBeenCalledTimes(2);
    expect(dlq.size()).toBe(0);
  });
});
