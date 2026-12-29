import { api, ApiError, type Order, type OrderStatus } from './api';
import { randomId, shortClass } from './format';

/** One step of a guided experiment. Returns a short result detail; throws to fail the experiment. */
export interface Step {
  label: string;
  run: () => Promise<string | void>;
}

export interface Experiment {
  id: string;
  name: string;
  description: string;
  expected: string;
  prefix: string;
  steps: (orderId: string) => Step[];
  /** Undo any failure rules the experiment set, even when it fails midway. */
  cleanup?: (orderId: string) => Promise<void>;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Polls `check` until it returns a value other than undefined/false, or throws after the timeout. */
export async function waitFor<T>(what: string, check: () => Promise<T | undefined | false>, timeoutMs = 30000, everyMs = 600): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  let lastError: unknown;
  while (Date.now() < deadline) {
    try {
      const result = await check();
      if (result !== undefined && result !== false) return result;
    } catch (e) {
      lastError = e;
    }
    await sleep(everyMs);
  }
  throw new Error(`Timed out waiting for ${what}${lastError instanceof Error ? ` (${lastError.message})` : ''}`);
}

const notFound = async <T,>(p: Promise<T>): Promise<T | null> => {
  try {
    return await p;
  } catch (e) {
    if (e instanceof ApiError && e.status === 404) return null;
    throw e;
  }
};

async function waitForStatus(orderId: string, status: OrderStatus, timeoutMs = 30000): Promise<Order> {
  const order = await waitFor(
    `a final status`,
    async () => {
      const o = await api.order(orderId);
      return o.status !== 'PENDING' ? o : undefined;
    },
    timeoutMs,
  );
  if (order.status !== status) throw new Error(`Order is ${order.status}${order.reason ? `: ${order.reason}` : ''}, expected ${status}`);
  return order;
}

async function bestProduct(): Promise<[string, number]> {
  const { stock } = await api.inventory();
  const entries = Object.entries(stock).sort((a, b) => b[1] - a[1]);
  if (!entries.length || entries[0][1] < 1) throw new Error('No product has stock; add stock on the Inventory page');
  return entries[0];
}

async function duplicatesTotal(): Promise<number> {
  const result = await api.promQuery('sum(orderstream_events_duplicates_total)');
  return result.length ? Number(result[0].value![1]) : 0;
}

const consumedCount = async (orderId: string) =>
  (await api.events('inventory', orderId, 200)).filter((e) => e.direction === 'CONSUMED').length +
  (await api.events('payment', orderId, 200)).filter((e) => e.direction === 'CONSUMED').length;

export const EXPERIMENTS: Experiment[] = [
  {
    id: 'success',
    name: 'Successful order',
    description: 'Places an order that has stock and an amount within the payment limit.',
    expected: 'Confirmed: stock reserved, payment completed',
    prefix: 'LAB-OK',
    steps: (orderId) => {
      let product = '';
      return [
        {
          label: 'Pick a product with stock',
          run: async () => {
            const [p, n] = await bestProduct();
            product = p;
            return `${p} (${n} available)`;
          },
        },
        { label: 'Create order', run: async () => void (await api.createOrder({ orderId, product, quantity: 1, amount: 499 })) },
        { label: 'Wait for CONFIRMED', run: async () => void (await waitForStatus(orderId, 'CONFIRMED')) },
        {
          label: 'Check payment and reservation',
          run: async () => {
            const [payment, reservation] = await Promise.all([api.payment(orderId), api.reservation(orderId)]);
            if (payment.status !== 'COMPLETED') throw new Error(`Payment ${payment.status}`);
            if (reservation.status !== 'RESERVED') throw new Error(`Reservation ${reservation.status}`);
            return `payment ${payment.status.toLowerCase()}, ${reservation.quantity} × ${reservation.product} reserved`;
          },
        },
      ];
    },
  },
  {
    id: 'inventory-rejection',
    name: 'Inventory rejection',
    description: 'Orders more units than are in stock. Inventory publishes InventoryRejected, a normal saga event (not a dead letter).',
    expected: 'Cancelled: no reservation, no payment',
    prefix: 'LAB-REJ',
    steps: (orderId) => {
      let product = '';
      let quantity = 0;
      return [
        {
          label: 'Pick a product',
          run: async () => {
            const [p, n] = await bestProduct();
            product = p;
            quantity = n + 1000;
            return `${p}: request ${quantity}, ${n} available`;
          },
        },
        { label: 'Create order', run: async () => void (await api.createOrder({ orderId, product, quantity, amount: 100 })) },
        { label: 'Wait for CANCELLED', run: async () => (await waitForStatus(orderId, 'CANCELLED')).reason ?? '' },
        {
          label: 'Check nothing was reserved or charged',
          run: async () => {
            const [reservation, payment] = await Promise.all([notFound(api.reservation(orderId)), notFound(api.payment(orderId))]);
            if (reservation) throw new Error('A reservation exists');
            if (payment) throw new Error('A payment exists');
            return 'no reservation, no payment';
          },
        },
      ];
    },
  },
  {
    id: 'payment-failure',
    name: 'Payment failure and compensation',
    description: 'Places an order above the payment limit. PaymentFailed cancels the order and inventory releases the reserved stock (InventoryReleased).',
    expected: 'Cancelled: payment failed, stock released',
    prefix: 'LAB-PAY',
    steps: (orderId) => {
      let product = '';
      return [
        {
          label: 'Pick a product with stock',
          run: async () => {
            const [p, n] = await bestProduct();
            product = p;
            return `${p} (${n} available)`;
          },
        },
        { label: 'Create order for 99,999.00', run: async () => void (await api.createOrder({ orderId, product, quantity: 1, amount: 99999 })) },
        { label: 'Wait for CANCELLED', run: async () => (await waitForStatus(orderId, 'CANCELLED')).reason ?? '' },
        {
          label: 'Wait for compensation',
          run: async () => {
            const r = await waitFor('the reservation to be released', async () => {
              const res = await api.reservation(orderId);
              return res.status === 'RELEASED' ? res : undefined;
            });
            return `${r.quantity} × ${r.product} returned to stock`;
          },
        },
      ];
    },
  },
  {
    id: 'duplicate',
    name: 'Duplicate delivery',
    description: "Completes an order, then re-sends the order service's published events to Kafka unchanged. Consumers find each eventId in processed_events and skip it.",
    expected: 'No second reservation, payment or state change',
    prefix: 'LAB-DUP',
    steps: (orderId) => {
      let product = '';
      let consumedBefore = 0;
      let paymentId = '';
      let duplicatesBefore: number | null = null;
      let redelivered = 0;
      return [
        {
          label: 'Create order and wait for CONFIRMED',
          run: async () => {
            [product] = await bestProduct();
            await api.createOrder({ orderId, product, quantity: 1, amount: 250 });
            await waitForStatus(orderId, 'CONFIRMED');
          },
        },
        {
          label: 'Record state',
          run: async () => {
            consumedBefore = await consumedCount(orderId);
            paymentId = (await api.payment(orderId)).paymentId;
            duplicatesBefore = await duplicatesTotal().catch(() => null);
            return `${consumedBefore} events consumed by inventory and payment`;
          },
        },
        {
          label: 'Redeliver published events',
          run: async () => {
            const sent = await api.redeliver('order', orderId);
            redelivered = sent.length;
            return sent.map((r) => `${r.topic} p${r.partition}@${r.offset}`).join(', ');
          },
        },
        {
          label: 'Verify duplicates were skipped',
          run: async () => {
            let increase: number | null = null;
            if (duplicatesBefore != null) {
              // Each redelivered event is consumed by one group here; the counter is scraped every
              // few seconds, so wait until it accounts for all of them (or report what it shows).
              await waitFor('the duplicates counter', async () => (await duplicatesTotal()) - duplicatesBefore! >= redelivered, 20000, 1000).catch(() => null);
              increase = await duplicatesTotal().then((now) => now - duplicatesBefore!).catch(() => null);
            } else {
              await sleep(4000);
            }
            const [consumedAfter, payment, order] = await Promise.all([consumedCount(orderId), api.payment(orderId), api.order(orderId)]);
            if (consumedAfter !== consumedBefore) throw new Error(`Consumed events changed: ${consumedBefore} → ${consumedAfter}`);
            if (payment.paymentId !== paymentId) throw new Error('Payment changed');
            if (order.status !== 'CONFIRMED') throw new Error(`Order is ${order.status}`);
            return `state unchanged${increase != null ? `; duplicates counter +${increase}` : ''}`;
          },
        },
      ];
    },
  },
  {
    id: 'transient',
    name: 'Transient failure and retries',
    description: 'Sets a rule on the payment service that fails the first two attempts. The error handler retries with exponential backoff (1s, 2s, 4s) and the third attempt succeeds.',
    expected: 'Confirmed after 3 attempts, charged once',
    prefix: 'LAB-RETRY',
    cleanup: async (orderId) => void (await api.clearFailure('payment', orderId).catch(() => undefined)),
    steps: (orderId) => [
      { label: 'Set rule: payment fails 2 attempts', run: async () => void (await api.setFailure('payment', orderId, 'TRANSIENT', 2)) },
      {
        label: 'Create order',
        run: async () => {
          const [product] = await bestProduct();
          await api.createOrder({ orderId, product, quantity: 1, amount: 120 });
        },
      },
      { label: 'Wait for CONFIRMED', run: async () => void (await waitForStatus(orderId, 'CONFIRMED', 45000)) },
      {
        label: 'Read attempts',
        run: async () => {
          const attempts = (await api.failures('payment')).attempts[orderId] ?? 0;
          if (attempts < 3) throw new Error(`Only ${attempts} attempt(s) recorded`);
          return `${attempts} attempts: ${attempts - 1} failed, 1 succeeded`;
        },
      },
      { label: 'Remove rule', run: async () => void (await api.clearFailure('payment', orderId)) },
    ],
  },
  {
    id: 'recovery',
    name: 'Dead letter and recovery',
    description: 'Sets a permanent failure on the payment service. The record goes to inventory.reserved.DLT and the order stays PENDING. The rule is removed and the dead letter replayed.',
    expected: 'PENDING → dead-lettered → replayed → Confirmed',
    prefix: 'LAB-DLT',
    cleanup: async (orderId) => void (await api.clearFailure('payment', orderId).catch(() => undefined)),
    steps: (orderId) => {
      let letter: { partition: number; offset: number; exception: string | null } | null = null;
      return [
        { label: 'Set rule: payment always fails', run: async () => void (await api.setFailure('payment', orderId, 'PERMANENT')) },
        {
          label: 'Create order',
          run: async () => {
            const [product] = await bestProduct();
            await api.createOrder({ orderId, product, quantity: 1, amount: 80 });
          },
        },
        {
          label: 'Wait for the dead letter',
          run: async () => {
            letter = await waitFor('inventory.reserved.DLT', async () =>
              (await api.deadLetters('payment', 'inventory.reserved')).find((l) => l.key === orderId && !l.replayed),
              45000,
              1000,
            );
            return `inventory.reserved.DLT p${letter.partition}@${letter.offset}, ${shortClass(letter.exception)}`;
          },
        },
        {
          label: 'Check order is stuck in PENDING',
          run: async () => {
            const o = await api.order(orderId);
            if (o.status !== 'PENDING') throw new Error(`Order is ${o.status}`);
            return 'PENDING';
          },
        },
        { label: 'Fix the cause: remove rule', run: async () => void (await api.clearFailure('payment', orderId)) },
        {
          label: 'Replay the dead letter',
          run: async () => {
            const [result] = await api.replay('payment', 'inventory.reserved', letter!);
            if (result?.status !== 'REPLAYED') throw new Error(`Replay ${result?.status ?? 'returned nothing'}${result?.error ? `: ${result.error}` : ''}`);
            return `→ ${result.targetTopic} p${result.targetPartition}@${result.targetOffset}`;
          },
        },
        { label: 'Wait for CONFIRMED', run: async () => void (await waitForStatus(orderId, 'CONFIRMED')) },
      ];
    },
  },
];

export const newExperimentOrderId = (e: Experiment) => randomId(e.prefix);
