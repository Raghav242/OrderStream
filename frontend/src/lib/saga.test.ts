import { describe, expect, it } from 'vitest';
import type { EventEntry } from './api';
import { buildSaga, sagaDuration } from './saga';

const entry = (e: Partial<EventEntry>): EventEntry => ({
  direction: 'PUBLISHED',
  eventId: 'e1',
  eventType: 'OrderCreatedEvent',
  orderId: 'ORD-1',
  topic: 'orders.created',
  partition: 1,
  offset: 10,
  at: '2026-01-01T00:00:00.000Z',
  ...e,
});

describe('buildSaga', () => {
  it('joins producer and consumer histories into one step per event, in time order', () => {
    const steps = buildSaga({
      order: [
        entry({}),
        entry({ direction: 'CONSUMED', eventId: 'e2', eventType: 'PaymentCompletedEvent', topic: 'payments.completed', partition: 1, offset: 4, at: '2026-01-01T00:00:00.300Z' }),
      ],
      inventory: [
        entry({ direction: 'CONSUMED', at: '2026-01-01T00:00:00.100Z' }),
      ],
      payment: [
        entry({ eventId: 'e2', eventType: 'PaymentCompletedEvent', topic: 'payments.completed', offset: 4, at: '2026-01-01T00:00:00.200Z' }),
      ],
    });

    expect(steps.map((s) => s.eventType)).toEqual(['OrderCreatedEvent', 'PaymentCompletedEvent']);
    expect(steps[0]).toMatchObject({ producer: 'order', state: 'PUBLISHED', partition: 1, offset: 10, key: 'ORD-1' });
    expect(steps[0].consumers.map((c) => c.service)).toEqual(['inventory']);
    expect(steps[1]).toMatchObject({ producer: 'payment', offset: 4 });
    expect(steps[1].consumers.map((c) => c.service)).toEqual(['order']);
    expect(sagaDuration(steps)).toBe(300);
  });

  it('marks outbox events that are not yet published as pending', () => {
    const [step] = buildSaga({ order: [entry({ direction: 'PENDING', partition: null, offset: null })] });
    expect(step.state).toBe('PENDING');
    expect(step.offset).toBeNull();
  });

  it('uses the consumer-side record position when the producer history is unavailable', () => {
    const [step] = buildSaga({ inventory: [entry({ direction: 'CONSUMED', partition: 2, offset: 7 })] });
    expect(step).toMatchObject({ producer: 'order', state: 'UNKNOWN', partition: 2, offset: 7 });
  });
});
