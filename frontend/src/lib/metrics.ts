import { api, SERVICES, type PromSeries, type ServiceName } from './api';

export type ServiceRow = { t: number } & Partial<Record<ServiceName, number>>;

/** Turns a Prometheus range result labelled by `application` into chart rows, one per timestamp. */
export function toServiceRows(series: PromSeries[]): ServiceRow[] {
  const rows = new Map<number, ServiceRow>();
  for (const s of series) {
    const service = s.metric.application?.replace(/-service$/, '') as ServiceName;
    if (!SERVICES.includes(service)) continue;
    for (const [t, v] of s.values ?? []) {
      const row = rows.get(t) ?? { t: t * 1000 };
      row[service] = Number(v);
      rows.set(t, row);
    }
  }
  return [...rows.values()].sort((a, b) => a.t - b.t);
}

/** Instant query result by service, e.g. counters since start. */
export async function byService(query: string): Promise<Partial<Record<ServiceName, number>>> {
  const result = await api.promQuery(query);
  const out: Partial<Record<ServiceName, number>> = {};
  for (const s of result) {
    const service = s.metric.application?.replace(/-service$/, '') as ServiceName;
    if (SERVICES.includes(service) && s.value) out[service] = (out[service] ?? 0) + Number(s.value[1]);
  }
  return out;
}

export const THROUGHPUT_QUERY = 'sum by (application) (rate(orderstream_events_processed_total[1m]))';
