import { useEffect, useMemo, useState } from 'react';
import { Meter } from '../components/charts';
import { Icon } from '../components/Icon';
import { SagaDiagram } from '../components/SagaDiagram';
import {
  Button,
  CopyButton,
  DataState,
  Disclosure,
  Drawer,
  Field,
  Modal,
  Mono,
  PageHeader,
  Panel,
  Segmented,
  StatusText,
  Table,
  Tabs,
  Updated,
  errorMessage,
  inputClass,
  td,
  th,
  useToast,
} from '../components/ui';
import { api, type Order, type OrderStatus } from '../lib/api';
import { fmtDateTime, fmtDuration, fmtMoney, fmtNumber, fmtTime, randomId, shortType } from '../lib/format';
import { useQueryParam } from '../lib/router';
import { usePoll } from '../lib/usePoll';
import { useSaga } from '../lib/useSaga';

type Filter = 'ALL' | OrderStatus;

export function Orders() {
  const [statusParam, setStatus] = useQueryParam('status');
  const [selected, setSelected] = useQueryParam('order');
  const [search, setSearch] = useState('');
  const [creating, setCreating] = useState(false);
  const status = (['PENDING', 'CONFIRMED', 'CANCELLED'].includes(statusParam ?? '') ? statusParam : 'ALL') as Filter;

  const orders = usePoll(() => api.orders(status === 'ALL' ? undefined : status), 3000, [status]);
  const stats = usePoll(api.orderStats, 3000);

  const visible = useMemo(() => {
    const q = search.trim().toLowerCase();
    return (orders.data ?? []).filter(
      (o) => !q || o.orderId.toLowerCase().includes(q) || o.product.toLowerCase().includes(q) || o.reason?.toLowerCase().includes(q),
    );
  }, [orders.data, search]);

  const count = (s: Filter) =>
    stats.data ? (s === 'ALL' ? stats.data.PENDING + stats.data.CONFIRMED + stats.data.CANCELLED : stats.data[s]) : undefined;
  const label = (s: Filter, text: string) => (
    <>
      {text} <span className="ml-0.5 text-ink-3 tabular">{fmtNumber(count(s))}</span>
    </>
  );

  return (
    <>
      <PageHeader title="Orders">
        <Updated at={orders.updatedAt} error={orders.error} />
        <Button variant="primary" icon="plus" onClick={() => setCreating(true)}>
          New order
        </Button>
      </PageHeader>

      <div className="mb-3 flex flex-wrap items-center gap-2">
        <Segmented<Filter>
          label="Status"
          value={status}
          onChange={(v) => setStatus(v === 'ALL' ? null : v)}
          options={[
            { value: 'ALL', label: label('ALL', 'All') },
            { value: 'PENDING', label: label('PENDING', 'Pending') },
            { value: 'CONFIRMED', label: label('CONFIRMED', 'Confirmed') },
            { value: 'CANCELLED', label: label('CANCELLED', 'Cancelled') },
          ]}
        />
        <div className="relative ml-auto">
          <Icon name="search" size={13} className="absolute top-2 left-2 text-ink-3" />
          <input
            className={`${inputClass} w-56 pl-7`}
            placeholder="Filter by ID, product, reason"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            aria-label="Filter orders"
          />
        </div>
      </div>

      <Panel bodyClass="">
        <DataState
          poll={orders}
          isEmpty={() => visible.length === 0}
          empty={search ? 'No orders match the filter' : 'No orders yet. Create one to start a saga.'}
        >
          {(list) => (
            <>
              <Table>
                <thead>
                  <tr>
                    <th className={th}>Order</th>
                    <th className={th}>Product</th>
                    <th className={`${th} text-right`}>Qty</th>
                    <th className={`${th} text-right`}>Amount</th>
                    <th className={th}>Status</th>
                    <th className={th}>Reason</th>
                    <th className={th}>Created</th>
                    <th className={`${th} text-right`}>Saga time</th>
                  </tr>
                </thead>
                <tbody>
                  {visible.map((o) => (
                    <tr
                      key={o.orderId}
                      onClick={() => setSelected(o.orderId)}
                      className="cursor-pointer hover:bg-surface-2"
                      aria-selected={selected === o.orderId}
                    >
                      <td className={td}>
                        <Mono>{o.orderId}</Mono>
                      </td>
                      <td className={td}>{o.product}</td>
                      <td className={`${td} text-right tabular`}>{o.quantity}</td>
                      <td className={`${td} text-right tabular`}>{fmtMoney(o.amount)}</td>
                      <td className={td}>
                        <StatusText status={o.status} />
                      </td>
                      <td className={`${td} max-w-72 truncate text-ink-2`} title={o.reason ?? undefined}>
                        {o.reason ?? ''}
                      </td>
                      <td className={`${td} text-ink-2 tabular`}>{fmtDateTime(o.createdAt)}</td>
                      <td className={`${td} text-right text-ink-2 tabular`}>
                        {o.status === 'PENDING' ? '' : fmtDuration(new Date(o.updatedAt).getTime() - new Date(o.createdAt).getTime())}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </Table>
              {list.length >= 500 && (
                <div className="border-t border-line px-3 py-2 text-[11.5px] text-ink-3">Showing the latest 500 orders</div>
              )}
            </>
          )}
        </DataState>
      </Panel>

      <OrderDrawer orderId={selected} onClose={() => setSelected(null)} />
      <NewOrderModal
        open={creating}
        onClose={() => setCreating(false)}
        onCreated={(id) => {
          orders.reload();
          stats.reload();
          if (id) setSelected(id);
        }}
      />
    </>
  );
}

function OrderDrawer({ orderId, onClose }: { orderId: string | null; onClose: () => void }) {
  const order = usePoll(() => (orderId ? api.order(orderId) : Promise.resolve(undefined)), 2000, [orderId]);
  const saga = useSaga(orderId, order.data?.status === 'PENDING' ? 1500 : 5000);
  const [tab, setTab] = useState<'flow' | 'records'>('flow');
  const o = order.data;

  return (
    <Drawer
      open={!!orderId}
      onClose={onClose}
      width="max-w-4xl"
      title={
        <span className="flex items-center gap-2">
          <Mono>{orderId}</Mono>
          {orderId && <CopyButton text={orderId} />}
          {o && <StatusText status={o.status} />}
        </span>
      }
    >
      <DataState poll={order}>
        {(o: Order | undefined) =>
          o && (
            <div className="space-y-4">
              <dl className="grid grid-cols-2 gap-x-6 gap-y-2 text-[12.5px] sm:grid-cols-4">
                {[
                  ['Product', o.product],
                  ['Quantity', o.quantity],
                  ['Amount', fmtMoney(o.amount)],
                  ['Created', fmtTime(o.createdAt)],
                ].map(([k, v]) => (
                  <div key={k as string}>
                    <dt className="text-[11.5px] text-ink-2">{k}</dt>
                    <dd className="tabular">{v}</dd>
                  </div>
                ))}
              </dl>
              {o.reason && (
                <div className="rounded-md border border-line bg-surface-2 px-3 py-2 text-[12.5px]">
                  <span className="text-ink-2">Reason </span>
                  {o.reason}
                </div>
              )}
              <Tabs
                value={tab}
                onChange={setTab}
                tabs={[
                  { value: 'flow', label: 'Saga flow' },
                  { value: 'records', label: 'Records' },
                ]}
              />
              <DataState poll={saga}>
                {(data) =>
                  tab === 'flow' ? (
                    <SagaDiagram steps={data.steps} missing={data.missing} />
                  ) : (
                    <Table className="rounded-md border border-line">
                      <thead>
                        <tr>
                          <th className={th}>Event</th>
                          <th className={th}>Topic</th>
                          <th className={`${th} text-right`}>Partition</th>
                          <th className={`${th} text-right`}>Offset</th>
                          <th className={th}>Published</th>
                          <th className={th}>Consumed by</th>
                        </tr>
                      </thead>
                      <tbody>
                        {data.steps.map((s) => (
                          <tr key={s.eventId}>
                            <td className={td}>{shortType(s.eventType)}</td>
                            <td className={td}>
                              <Mono>{s.topic}</Mono>
                            </td>
                            <td className={`${td} text-right tabular`}>{s.partition ?? '—'}</td>
                            <td className={`${td} text-right tabular`}>{s.offset ?? '—'}</td>
                            <td className={`${td} tabular`}>{s.state === 'PENDING' ? 'in outbox' : fmtTime(s.publishedAt)}</td>
                            <td className={`${td} text-ink-2`}>{s.consumers.map((c) => c.service).join(', ') || '—'}</td>
                          </tr>
                        ))}
                      </tbody>
                    </Table>
                  )
                }
              </DataState>
            </div>
          )
        }
      </DataState>
    </Drawer>
  );
}

const ORDER_ID = /^[A-Za-z0-9._-]{1,64}$/;

function NewOrderModal({ open, onClose, onCreated }: { open: boolean; onClose: () => void; onCreated: (id?: string) => void }) {
  const [mode, setMode] = useState<'single' | 'bulk'>('single');
  const inventory = usePoll(() => (open ? api.inventory() : Promise.resolve(undefined)), 0, [open]);
  const products = Object.keys(inventory.data?.stock ?? {});
  const toast = useToast();

  const [orderId, setOrderId] = useState(() => randomId('ORD'));
  const [product, setProduct] = useState('Laptop');
  const [quantity, setQuantity] = useState(1);
  const [amount, setAmount] = useState(999);
  const [count, setCount] = useState(20);
  const [prefix, setPrefix] = useState('BULK');
  const [mixed, setMixed] = useState(false);
  const [busy, setBusy] = useState(false);
  const [progress, setProgress] = useState<{ done: number; failed: number; total: number; errors: string[] } | null>(null);

  // Default to the best-stocked product once stock levels load.
  const stock = inventory.data?.stock;
  useEffect(() => {
    if (stock && !stock[product]) {
      const best = Object.entries(stock).sort((x, y) => y[1] - x[1])[0];
      if (best) setProduct(best[0]);
    }
  }, [stock, product]);

  const valid = mode === 'single' ? ORDER_ID.test(orderId) && quantity > 0 && amount >= 0 : count >= 1 && count <= 500 && /^[A-Za-z0-9_-]{1,20}$/.test(prefix) && quantity > 0 && amount >= 0;

  const close = () => {
    if (busy) return;
    setProgress(null);
    onClose();
  };

  const submitSingle = async () => {
    setBusy(true);
    try {
      await api.createOrder({ orderId, product, quantity, amount });
      toast('good', `Order ${orderId} created`);
      onCreated(orderId);
      setOrderId(randomId('ORD'));
      onClose();
    } catch (e) {
      toast('critical', errorMessage(e));
    } finally {
      setBusy(false);
    }
  };

  const submitBulk = async () => {
    setBusy(true);
    const run = Math.random().toString(36).slice(2, 6).toUpperCase();
    const state = { done: 0, failed: 0, total: count, errors: [] as string[] };
    setProgress({ ...state });
    let next = 0;
    const worker = async () => {
      while (next < count) {
        const i = next++;
        const p = mixed && products.length ? products[i % products.length] : product;
        try {
          await api.createOrder({ orderId: `${prefix}-${run}-${String(i + 1).padStart(3, '0')}`, product: p, quantity, amount });
          state.done++;
        } catch (e) {
          state.failed++;
          if (state.errors.length < 3) state.errors.push(errorMessage(e));
        }
        setProgress({ ...state, errors: [...state.errors] });
      }
    };
    await Promise.all(Array.from({ length: Math.min(8, count) }, worker));
    setBusy(false);
    toast(state.failed ? 'serious' : 'good', `${state.done} orders created${state.failed ? `, ${state.failed} failed` : ''}`);
    onCreated();
  };

  const productField = (
    <Field label="Product">
      {products.length ? (
        <select className={inputClass} value={product} onChange={(e) => setProduct(e.target.value)} disabled={mixed && mode === 'bulk'}>
          {products.map((p) => (
            <option key={p} value={p}>
              {p} ({inventory.data!.stock[p]} in stock)
            </option>
          ))}
        </select>
      ) : (
        <input className={inputClass} value={product} onChange={(e) => setProduct(e.target.value)} />
      )}
    </Field>
  );

  return (
    <Modal
      open={open}
      onClose={close}
      title="New order"
      width="max-w-lg"
      footer={
        <>
          <Button onClick={close} disabled={busy}>
            {progress && !busy ? 'Close' : 'Cancel'}
          </Button>
          <Button variant="primary" busy={busy} disabled={!valid} onClick={mode === 'single' ? submitSingle : submitBulk}>
            {mode === 'single' ? 'Create order' : `Create ${count} orders`}
          </Button>
        </>
      }
    >
      <div className="space-y-4">
        <Segmented
          label="Mode"
          value={mode}
          onChange={(m) => {
            setMode(m);
            setProgress(null);
          }}
          options={[
            { value: 'single', label: 'Single' },
            { value: 'bulk', label: 'Bulk' },
          ]}
        />
        {mode === 'single' ? (
          <div className="grid grid-cols-2 gap-3">
            <div className="col-span-2">
              <Field label="Order ID" hint="Also the Kafka record key: all of an order's events land on the same partition. IDs like FAIL-PAYMENT-TRANSIENT-2-x trigger simulated failures.">
                <input className={`${inputClass} font-mono`} value={orderId} onChange={(e) => setOrderId(e.target.value.trim())} aria-invalid={!ORDER_ID.test(orderId)} />
              </Field>
            </div>
            {productField}
            <Field label="Quantity">
              <input type="number" min={1} className={inputClass} value={quantity} onChange={(e) => setQuantity(Number(e.target.value))} />
            </Field>
            <Field label="Amount" hint="Payments above the payment service's maximum amount (5000 by default) fail and trigger compensation.">
              <input type="number" min={0} step="0.01" className={inputClass} value={amount} onChange={(e) => setAmount(Number(e.target.value))} />
            </Field>
          </div>
        ) : (
          <div className="grid grid-cols-2 gap-3">
            <Field label="Count">
              <input type="number" min={1} max={500} className={inputClass} value={count} onChange={(e) => setCount(Number(e.target.value))} />
            </Field>
            {productField}
            <Field label="Quantity each">
              <input type="number" min={1} className={inputClass} value={quantity} onChange={(e) => setQuantity(Number(e.target.value))} />
            </Field>
            <Field label="Amount each">
              <input type="number" min={0} step="0.01" className={inputClass} value={amount} onChange={(e) => setAmount(Number(e.target.value))} />
            </Field>
            <div className="col-span-2">
              <Disclosure summary="Advanced">
                <div className="grid grid-cols-2 gap-3">
                  <Field label="ID prefix">
                    <input className={`${inputClass} font-mono`} value={prefix} onChange={(e) => setPrefix(e.target.value.trim())} />
                  </Field>
                  <label className="mt-5 flex items-center gap-2 text-[12.5px]">
                    <input type="checkbox" checked={mixed} onChange={(e) => setMixed(e.target.checked)} />
                    Rotate through all products
                  </label>
                </div>
              </Disclosure>
            </div>
            {progress && (
              <div className="col-span-2 space-y-1.5" aria-live="polite">
                <Meter value={progress.done + progress.failed} max={progress.total} />
                <div className="flex justify-between text-[12px] text-ink-2 tabular">
                  <span>
                    {progress.done} created{progress.failed ? `, ${progress.failed} failed` : ''}
                  </span>
                  <span>
                    {progress.done + progress.failed}/{progress.total}
                  </span>
                </div>
                {progress.errors.map((e, i) => (
                  <div key={i} className="text-[12px] text-critical-ink">
                    {e}
                  </div>
                ))}
              </div>
            )}
          </div>
        )}
      </div>
    </Modal>
  );
}
