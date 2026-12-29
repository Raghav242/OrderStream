import { api, SERVICES, type EventEntry, type ServiceName } from './api';
import { buildSaga, type SagaStep } from './saga';
import { usePoll } from './usePoll';

export interface SagaData {
  steps: SagaStep[];
  /** Services whose event history could not be read; the saga may be incomplete. */
  missing: ServiceName[];
}

export async function loadSaga(orderId: string): Promise<SagaData> {
  const results = await Promise.allSettled(SERVICES.map((s) => api.events(s, orderId, 200)));
  const histories: Partial<Record<ServiceName, EventEntry[]>> = {};
  const missing: ServiceName[] = [];
  results.forEach((r, i) => {
    if (r.status === 'fulfilled') histories[SERVICES[i]] = r.value;
    else missing.push(SERVICES[i]);
  });
  if (missing.length === SERVICES.length) throw (results[0] as PromiseRejectedResult).reason;
  return { steps: buildSaga(histories), missing };
}

export function useSaga(orderId: string | null, intervalMs = 2000) {
  return usePoll(() => (orderId ? loadSaga(orderId) : Promise.resolve({ steps: [], missing: [] })), intervalMs, [orderId]);
}
