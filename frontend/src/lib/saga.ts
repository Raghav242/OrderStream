import type { EventEntry, ServiceName } from './api';

/** The service that publishes each event type in the choreography. */
export const PRODUCER: Record<string, ServiceName> = {
  OrderCreatedEvent: 'order',
  OrderConfirmedEvent: 'order',
  OrderCancelledEvent: 'order',
  InventoryReservedEvent: 'inventory',
  InventoryRejectedEvent: 'inventory',
  InventoryReleasedEvent: 'inventory',
  PaymentCompletedEvent: 'payment',
  PaymentFailedEvent: 'payment',
};

export type Outcome = 'success' | 'failure' | 'compensation' | 'neutral';

export const OUTCOME: Record<string, Outcome> = {
  OrderCreatedEvent: 'neutral',
  InventoryReservedEvent: 'success',
  PaymentCompletedEvent: 'success',
  OrderConfirmedEvent: 'success',
  InventoryRejectedEvent: 'failure',
  PaymentFailedEvent: 'failure',
  OrderCancelledEvent: 'failure',
  InventoryReleasedEvent: 'compensation',
};

export interface Consumption {
  service: ServiceName;
  at: string;
  partition: number | null;
  offset: number | null;
}

export interface SagaStep {
  eventId: string;
  eventType: string;
  topic: string;
  key: string;
  producer: ServiceName;
  /** PUBLISHED, or PENDING while the event waits in the producer's outbox. */
  state: 'PUBLISHED' | 'PENDING' | 'UNKNOWN';
  partition: number | null;
  offset: number | null;
  publishedAt: string | null;
  consumers: Consumption[];
}

/**
 * Joins the event history of every service into one step per event: who published it,
 * where it landed (partition, offset) and which services consumed it.
 */
export function buildSaga(histories: Partial<Record<ServiceName, EventEntry[]>>): SagaStep[] {
  const steps = new Map<string, SagaStep>();
  const step = (entry: EventEntry, fallback: ServiceName): SagaStep => {
    let s = steps.get(entry.eventId);
    if (!s) {
      s = {
        eventId: entry.eventId,
        eventType: entry.eventType,
        topic: entry.topic,
        key: entry.orderId,
        producer: PRODUCER[entry.eventType] ?? fallback,
        state: 'UNKNOWN',
        partition: null,
        offset: null,
        publishedAt: null,
        consumers: [],
      };
      steps.set(entry.eventId, s);
    }
    return s;
  };

  for (const [service, entries] of Object.entries(histories) as [ServiceName, EventEntry[]][]) {
    for (const entry of entries ?? []) {
      const s = step(entry, service);
      if (entry.direction === 'CONSUMED') {
        s.consumers.push({ service, at: entry.at, partition: entry.partition, offset: entry.offset });
        // A consumer saw where the record landed even if the producer's history is unavailable.
        s.partition ??= entry.partition;
        s.offset ??= entry.offset;
      } else {
        s.producer = service;
        s.state = entry.direction;
        s.publishedAt = entry.at;
        if (entry.partition != null) {
          s.partition = entry.partition;
          s.offset = entry.offset;
        }
      }
    }
  }

  const time = (s: SagaStep) =>
    new Date(s.publishedAt ?? s.consumers.map((c) => c.at).sort()[0] ?? 0).getTime();
  const result = [...steps.values()];
  result.forEach((s) => s.consumers.sort((a, b) => a.at.localeCompare(b.at)));
  return result.sort((a, b) => time(a) - time(b));
}

/** End-to-end time from the first event to the last consumption. */
export function sagaDuration(steps: SagaStep[]): number | null {
  const times = steps.flatMap((s) => [s.publishedAt, ...s.consumers.map((c) => c.at)]).filter(Boolean) as string[];
  if (times.length < 2) return null;
  const ms = times.map((t) => new Date(t).getTime());
  return Math.max(...ms) - Math.min(...ms);
}
