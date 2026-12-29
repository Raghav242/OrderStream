// Typed client for the OrderStream services, reached through the same-origin /api proxy.

export type ServiceName = 'order' | 'inventory' | 'payment' | 'notification';
export const SERVICES: ServiceName[] = ['order', 'inventory', 'payment', 'notification'];

export type OrderStatus = 'PENDING' | 'CONFIRMED' | 'CANCELLED';

export interface Order {
  orderId: string;
  product: string;
  quantity: number;
  amount: number;
  status: OrderStatus;
  reason: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface EventEntry {
  direction: 'CONSUMED' | 'PUBLISHED' | 'PENDING';
  eventId: string;
  eventType: string;
  orderId: string;
  topic: string;
  partition: number | null;
  offset: number | null;
  at: string;
}

export interface Reservation {
  orderId: string;
  product: string;
  quantity: number;
  status: 'RESERVED' | 'RELEASED';
  reservedAt: string;
  releasedAt: string | null;
}

export interface InventorySnapshot {
  stock: Record<string, number>;
  reservations: Reservation[];
}

export interface Payment {
  paymentId: string;
  orderId: string;
  amount: number;
  status: 'COMPLETED' | 'FAILED';
  reason: string | null;
  createdAt: string;
}

export interface DltSummary {
  sourceTopic: string;
  dltTopic: string;
  total: number;
  pending: number;
}

export interface DeadLetter {
  dltTopic: string;
  partition: number;
  offset: number;
  key: string | null;
  originalTopic: string | null;
  originalPartition: number | null;
  originalOffset: number | null;
  consumerGroup: string | null;
  exception: string | null;
  exceptionMessage: string | null;
  failedInstance: string | null;
  deadLetteredAt: string | null;
  payload: string | null;
  replayed: boolean;
}

export interface ReplayResult {
  dltTopic: string;
  dltPartition: number;
  dltOffset: number;
  key: string | null;
  status: 'REPLAYED' | 'ALREADY_REPLAYED' | 'FAILED';
  targetTopic: string | null;
  targetPartition: number | null;
  targetOffset: number | null;
  error: string | null;
}

export type FailureMode = 'TRANSIENT' | 'PERMANENT';

export interface FailureRules {
  service: string;
  rules: Record<string, { mode: FailureMode; failures: number }>;
  attempts: Record<string, number>;
}

export interface Redelivery {
  eventId: string;
  eventType: string;
  topic: string;
  key: string;
  partition: number;
  offset: number;
}

export interface Broker {
  id: number;
  host: string | null;
  port: number | null;
  rack: string | null;
  online: boolean;
  leaderPartitions: number;
  replicaPartitions: number;
}

export interface TopicPartition {
  partition: number;
  leader: number | null;
  replicas: number[];
  isr: number[];
  startOffset: number | null;
  endOffset: number | null;
}

export interface Topic {
  name: string;
  replicationFactor: number;
  minInsyncReplicas: number | null;
  partitions: TopicPartition[];
}

export interface GroupPartition {
  topic: string;
  partition: number;
  committedOffset: number | null;
  endOffset: number | null;
  lag: number | null;
  clientId: string | null;
  host: string | null;
}

export interface ConsumerGroup {
  groupId: string;
  state: string;
  members: number;
  lag: number | null;
  partitions: GroupPartition[];
}

export interface Cluster {
  clusterId: string;
  controllerId: number | null;
  brokers: Broker[];
  topics: Topic[];
  groups: ConsumerGroup[];
}

export interface PromSeries {
  metric: Record<string, string>;
  values?: [number, string][];
  value?: [number, string];
}

export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number | null,
  ) {
    super(message);
  }

  /** The service or proxy could not be reached (as opposed to a rejected request). */
  get unavailable(): boolean {
    return this.status === null || this.status === 502 || this.status === 503 || this.status === 504;
  }
}

/** Requests slower than this count as unavailable, so one stopped service cannot stall a view. */
const TIMEOUT_MS = 10_000;

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  let response: Response;
  try {
    response = await fetch(path, {
      signal: AbortSignal.timeout(TIMEOUT_MS),
      ...init,
      headers: init?.body ? { 'Content-Type': 'application/json', ...init.headers } : init?.headers,
    });
  } catch (e) {
    throw new ApiError(e instanceof DOMException && e.name === 'TimeoutError' ? 'Timed out' : 'Network error', null);
  }
  if (!response.ok) {
    const text = await response.text().catch(() => '');
    const message = text && text.length < 300 && !text.trimStart().startsWith('<') ? text : response.statusText;
    throw new ApiError(message || `HTTP ${response.status}`, response.status);
  }
  if (response.status === 204) return undefined as T;
  const type = response.headers.get('content-type') ?? '';
  return (type.includes('json') ? response.json() : response.text()) as Promise<T>;
}

const enc = encodeURIComponent;
const svc = (name: ServiceName, path: string) => `/api/${name}${path}`;
const json = (method: string, body?: unknown): RequestInit => ({
  method,
  body: body === undefined ? undefined : JSON.stringify(body),
});

export const api = {
  orders: (status?: OrderStatus) => request<Order[]>(svc('order', `/orders${status ? `?status=${status}` : ''}`)),
  order: (id: string) => request<Order>(svc('order', `/orders/${enc(id)}`)),
  orderStats: () => request<Record<OrderStatus, number>>(svc('order', '/orders/stats')),
  createOrder: (order: { orderId: string; product: string; quantity: number; amount: number }) =>
    request<Order>(svc('order', '/orders'), json('POST', order)),

  inventory: () => request<InventorySnapshot>(svc('inventory', '/inventory')),
  reservations: (status?: Reservation['status']) =>
    request<Reservation[]>(svc('inventory', `/inventory/reservations${status ? `?status=${status}` : ''}`)),
  reservation: (orderId: string) => request<Reservation>(svc('inventory', `/inventory/reservations/${enc(orderId)}`)),
  setStock: (product: string, available: number) =>
    request<InventorySnapshot>(svc('inventory', `/inventory/${enc(product)}`), json('PUT', { available })),

  payments: () => request<Payment[]>(svc('payment', '/payments')),
  payment: (orderId: string) => request<Payment>(svc('payment', `/payments/${enc(orderId)}`)),

  events: (service: ServiceName, orderId?: string, limit = 100) =>
    request<EventEntry[]>(svc(service, `/events?limit=${limit}${orderId ? `&orderId=${enc(orderId)}` : ''}`)),

  /** Actuator answers 503 with a JSON body when DOWN; that is a status, not an unreachable service. */
  health: async (service: ServiceName) => {
    try {
      return await request<{ status: string }>(svc(service, '/actuator/health'), { signal: AbortSignal.timeout(4000) });
    } catch (error) {
      if (error instanceof ApiError && error.status === 503) {
        try {
          return JSON.parse(error.message) as { status: string };
        } catch {
          /* not an actuator body */
        }
      }
      throw error;
    }
  },

  dltSummary: (service: ServiceName) => request<DltSummary[]>(svc(service, '/dlt')),
  deadLetters: (service: ServiceName, topic: string) => request<DeadLetter[]>(svc(service, `/dlt/${enc(topic)}`)),
  replay: (service: ServiceName, topic: string, at?: { partition: number; offset: number }) =>
    request<ReplayResult[]>(
      svc(service, `/dlt/${enc(topic)}/replay${at ? `?partition=${at.partition}&offset=${at.offset}` : ''}`),
      json('POST'),
    ),

  failures: (service: ServiceName) => request<FailureRules>(svc(service, '/simulations/failures')),
  setFailure: (service: ServiceName, orderId: string, mode: FailureMode, failures?: number) =>
    request(svc(service, `/simulations/failures/${enc(orderId)}`), json('PUT', { mode, failures })),
  clearFailure: (service: ServiceName, orderId: string) =>
    request<void>(svc(service, `/simulations/failures/${enc(orderId)}`), json('DELETE')),
  redeliver: (service: ServiceName, orderId: string) =>
    request<Redelivery[]>(svc(service, `/simulations/redeliver/${enc(orderId)}`), json('POST')),

  cluster: () => request<Cluster>(svc('order', '/kafka/cluster')),

  promQuery: async (query: string) =>
    (await request<{ data: { result: PromSeries[] } }>(`/api/prometheus/query?query=${enc(query)}`)).data.result,
  promRange: async (query: string, minutes: number, stepSeconds: number) => {
    const end = Math.floor(Date.now() / 1000);
    const start = end - minutes * 60;
    return (
      await request<{ data: { result: PromSeries[] } }>(
        `/api/prometheus/query_range?query=${enc(query)}&start=${start}&end=${end}&step=${stepSeconds}`,
      )
    ).data.result;
  },
};
