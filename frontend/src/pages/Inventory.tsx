import { useState } from 'react';
import { Bar, BarChart, CartesianGrid, LabelList, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { axisProps, ChartTooltip } from '../components/charts';
import { OrderLink } from '../components/Link';
import {
  Button,
  DataState,
  Field,
  Modal,
  PageHeader,
  Panel,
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
import { api, type Reservation } from '../lib/api';
import { fmtDateTime, fmtDuration, fmtNumber } from '../lib/format';
import { usePoll } from '../lib/usePoll';

type ReservationTab = 'RESERVED' | 'RELEASED' | 'ALL';

export function Inventory() {
  const inventory = usePoll(api.inventory, 3000);
  const [tab, setTab] = useState<ReservationTab>('RESERVED');
  const reservations = usePoll(() => api.reservations(tab === 'ALL' ? undefined : tab), 3000, [tab]);
  const released = usePoll(() => api.reservations('RELEASED'), 5000);
  const [editing, setEditing] = useState<{ product: string; available: number; isNew: boolean } | null>(null);

  const rows = Object.entries(inventory.data?.stock ?? {}).map(([product, available]) => ({
    product,
    available,
    reserved: (inventory.data?.reservations ?? []).filter((r) => r.product === product).reduce((n, r) => n + r.quantity, 0),
  }));

  return (
    <>
      <PageHeader title="Inventory">
        <Updated at={inventory.updatedAt} error={inventory.error} />
        <Button variant="primary" icon="plus" onClick={() => setEditing({ product: '', available: 10, isNew: true })}>
          Add product
        </Button>
      </PageHeader>

      <div className="grid gap-4 lg:grid-cols-5">
        <Panel title="Stock" className="lg:col-span-3" hint="Available units per product, and units reserved by orders (pending or confirmed). Released reservations return to available.">
          <DataState poll={inventory} isEmpty={(d) => Object.keys(d.stock).length === 0} empty="No products">
            {() => (
              <div style={{ height: Math.max(120, rows.length * 44 + 24) }}>
                <ResponsiveContainer>
                  <BarChart data={rows} layout="vertical" margin={{ top: 0, right: 48, bottom: 0, left: 0 }} barCategoryGap={10}>
                    <CartesianGrid stroke="var(--line)" horizontal={false} />
                    <XAxis type="number" {...axisProps} allowDecimals={false} />
                    <YAxis type="category" dataKey="product" {...axisProps} width={96} />
                    <Tooltip content={<ChartTooltip valueFormat={fmtNumber} />} cursor={{ fill: 'var(--surface-2)' }} />
                    <Bar dataKey="available" name="Available" stackId="s" fill="var(--s1)" radius={[0, 0, 0, 0]} isAnimationActive={false} maxBarSize={22} />
                    <Bar dataKey="reserved" name="Reserved" stackId="s" fill="var(--s2)" radius={[0, 4, 4, 0]} isAnimationActive={false} maxBarSize={22}>
                      <LabelList
                        position="right"
                        valueAccessor={(entry: { payload: { available: number } }) => entry.payload.available}
                        style={{ fill: 'var(--ink)', fontSize: 11.5 }}
                      />
                    </Bar>
                  </BarChart>
                </ResponsiveContainer>
              </div>
            )}
          </DataState>
          <div className="mt-2 flex gap-4 text-[11.5px] text-ink-2">
            <span className="flex items-center gap-1.5">
              <span className="size-2.5 rounded-sm bg-[var(--s1)]" /> Available
            </span>
            <span className="flex items-center gap-1.5">
              <span className="size-2.5 rounded-sm bg-[var(--s2)]" /> Reserved
            </span>
          </div>
        </Panel>

        <Panel title="Products" className="lg:col-span-2" bodyClass="">
          <DataState poll={inventory} isEmpty={(d) => Object.keys(d.stock).length === 0} empty="No products" compact>
            {() => (
              <Table>
                <thead>
                  <tr>
                    <th className={th}>Product</th>
                    <th className={`${th} text-right`}>Available</th>
                    <th className={`${th} text-right`}>Reserved</th>
                    <th className={th} />
                  </tr>
                </thead>
                <tbody>
                  {rows.map((r) => (
                    <tr key={r.product}>
                      <td className={td}>{r.product}</td>
                      <td className={`${td} text-right tabular`}>
                        {r.available === 0 ? <span className="text-critical-ink">0</span> : fmtNumber(r.available)}
                      </td>
                      <td className={`${td} text-right text-ink-2 tabular`}>{fmtNumber(r.reserved)}</td>
                      <td className={`${td} w-0 text-right`}>
                        <Button variant="ghost" icon="edit" aria-label={`Edit ${r.product} stock`} onClick={() => setEditing({ product: r.product, available: r.available, isNew: false })} />
                      </td>
                    </tr>
                  ))}
                </tbody>
              </Table>
            )}
          </DataState>
        </Panel>
      </div>

      <Panel
        className="mt-4"
        bodyClass=""
        title={
          <Tabs
            value={tab}
            onChange={setTab}
            tabs={[
              { value: 'RESERVED', label: 'Reserved' },
              {
                value: 'RELEASED',
                label: (
                  <>
                    Released <span className="text-ink-3 tabular">{released.data ? fmtNumber(released.data.length) : ''}</span>
                  </>
                ),
              },
              { value: 'ALL', label: 'All' },
            ]}
          />
        }
        hint="A reservation stays RESERVED once its order is confirmed. RELEASED reservations were compensated: the payment failed and the stock was returned (InventoryReleased)."
      >
        <DataState
          poll={reservations}
          isEmpty={(d) => d.length === 0}
          empty={tab === 'RELEASED' ? 'No compensations yet' : tab === 'RESERVED' ? 'No reserved stock' : 'No reservations'}
          compact
        >
          {(list) => <ReservationTable list={list} />}
        </DataState>
      </Panel>

      <StockModal editing={editing} onClose={() => setEditing(null)} onSaved={inventory.reload} />
    </>
  );
}

function ReservationTable({ list }: { list: Reservation[] }) {
  return (
    <Table>
      <thead>
        <tr>
          <th className={th}>Order</th>
          <th className={th}>Product</th>
          <th className={`${th} text-right`}>Qty</th>
          <th className={th}>Status</th>
          <th className={th}>Reserved</th>
          <th className={th}>Released</th>
          <th className={`${th} text-right`}>Held for</th>
        </tr>
      </thead>
      <tbody>
        {list.map((r) => (
          <tr key={r.orderId}>
            <td className={td}>
              <OrderLink id={r.orderId} />
            </td>
            <td className={td}>{r.product}</td>
            <td className={`${td} text-right tabular`}>{r.quantity}</td>
            <td className={td}>
              <StatusText status={r.status} />
            </td>
            <td className={`${td} text-ink-2 tabular`}>{fmtDateTime(r.reservedAt)}</td>
            <td className={`${td} text-ink-2 tabular`}>{fmtDateTime(r.releasedAt)}</td>
            <td className={`${td} text-right text-ink-2 tabular`}>
              {r.releasedAt ? fmtDuration(new Date(r.releasedAt).getTime() - new Date(r.reservedAt).getTime()) : ''}
            </td>
          </tr>
        ))}
      </tbody>
    </Table>
  );
}

function StockModal({
  editing,
  onClose,
  onSaved,
}: {
  editing: { product: string; available: number; isNew: boolean } | null;
  onClose: () => void;
  onSaved: () => void;
}) {
  const [product, setProduct] = useState('');
  const [available, setAvailable] = useState(0);
  const [busy, setBusy] = useState(false);
  const [key, setKey] = useState<typeof editing>(null);
  const toast = useToast();
  if (editing !== key) {
    setKey(editing);
    if (editing) {
      setProduct(editing.product);
      setAvailable(editing.available);
    }
  }
  const valid = /^[A-Za-z0-9 _-]{1,40}$/.test(product) && Number.isInteger(available) && available >= 0;

  return (
    <Modal
      open={!!editing}
      onClose={onClose}
      title={editing?.isNew ? 'Add product' : `Set stock: ${editing?.product}`}
      footer={
        <>
          <Button onClick={onClose}>Cancel</Button>
          <Button
            variant="primary"
            busy={busy}
            disabled={!valid}
            onClick={async () => {
              setBusy(true);
              try {
                await api.setStock(product.trim(), available);
                toast('good', `${product} stock set to ${available}`);
                onSaved();
                onClose();
              } catch (e) {
                toast('critical', errorMessage(e));
              } finally {
                setBusy(false);
              }
            }}
          >
            Save
          </Button>
        </>
      }
    >
      <div className="grid grid-cols-2 gap-3">
        {editing?.isNew && (
          <Field label="Product">
            <input className={inputClass} value={product} onChange={(e) => setProduct(e.target.value)} autoFocus />
          </Field>
        )}
        <Field label="Available units" hint="Replaces the available count. Units held by active reservations are not affected.">
          <input
            type="number"
            min={0}
            className={inputClass}
            value={available}
            onChange={(e) => setAvailable(Number(e.target.value))}
            autoFocus={!editing?.isNew}
          />
        </Field>
      </div>
    </Modal>
  );
}
