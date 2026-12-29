import { Fragment, useMemo, useState } from 'react';
import { Bar, BarChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { axisProps, ChartTooltip, gridProps } from '../components/charts';
import { Icon } from '../components/Icon';
import { OrderLink } from '../components/Link';
import { DataState, Metric, Mono, PageHeader, Panel, Segmented, StatusText, Table, Updated, td, th } from '../components/ui';
import { api, type Payment } from '../lib/api';
import { fmtDateTime, fmtMoney, fmtNumber } from '../lib/format';
import { usePoll } from '../lib/usePoll';

type Filter = 'ALL' | Payment['status'];
const BUCKETS = 30;

/** Payment outcomes per minute over the last 30 minutes. */
function perMinute(payments: Payment[]) {
  const now = Math.floor(Date.now() / 60000) * 60000;
  const rows = Array.from({ length: BUCKETS }, (_, i) => ({ t: now - (BUCKETS - 1 - i) * 60000, completed: 0, failed: 0 }));
  for (const p of payments) {
    const bucket = Math.floor(new Date(p.createdAt).getTime() / 60000) * 60000;
    const row = rows.find((r) => r.t === bucket);
    if (row) row[p.status === 'COMPLETED' ? 'completed' : 'failed']++;
  }
  return rows;
}

const minute = (t: number) => new Date(t).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', hour12: false });

export function Payments() {
  const payments = usePoll(api.payments, 3000);
  const [filter, setFilter] = useState<Filter>('ALL');
  const [expanded, setExpanded] = useState<string | null>(null);

  const all = payments.data ?? [];
  const completed = all.filter((p) => p.status === 'COMPLETED');
  const failed = all.filter((p) => p.status === 'FAILED');
  const visible = filter === 'ALL' ? all : all.filter((p) => p.status === filter);
  const timeline = useMemo(() => perMinute(all), [all]);

  return (
    <>
      <PageHeader title="Payments">
        <Updated at={payments.updatedAt} error={payments.error} />
      </PageHeader>

      <div className="mb-4 grid gap-4 lg:grid-cols-3">
        <div className="grid grid-cols-3 divide-x divide-line rounded-lg border border-line bg-surface lg:grid-cols-1 lg:divide-x-0 lg:divide-y">
          <Metric label="Completed" value={payments.data ? fmtNumber(completed.length) : '—'} sub={payments.data ? fmtMoney(completed.reduce((s, p) => s + p.amount, 0)) + ' captured' : undefined} />
          <Metric
            label="Failed"
            value={payments.data ? fmtNumber(failed.length) : '—'}
            sub={all.length ? `${((failed.length / all.length) * 100).toFixed(1)}% of payments` : undefined}
            hint="Failed payments publish PaymentFailed, which cancels the order and releases its reserved stock."
          />
          <Metric label="Recorded" value={payments.data ? fmtNumber(all.length) : '—'} sub={payments.data ? 'latest 500' : undefined} />
        </div>
        <Panel
          title="Outcomes per minute"
          className="lg:col-span-2"
          hint="Last 30 minutes, from the payments table."
          actions={
            <div className="flex gap-3 text-[11.5px] text-ink-2">
              <span className="flex items-center gap-1.5">
                <span className="size-2.5 rounded-sm bg-[var(--s1)]" /> Completed
              </span>
              <span className="flex items-center gap-1.5">
                <span className="size-2.5 rounded-sm bg-[var(--s2)]" /> Failed
              </span>
            </div>
          }
        >
          <DataState poll={payments}>
            {() => (
              <div className="h-48">
                <ResponsiveContainer>
                  <BarChart data={timeline} margin={{ top: 4, right: 4, bottom: 0, left: -20 }} barCategoryGap={2}>
                    <CartesianGrid {...gridProps} />
                    <XAxis dataKey="t" tickFormatter={minute} {...axisProps} minTickGap={32} />
                    <YAxis allowDecimals={false} {...axisProps} width={44} />
                    <Tooltip content={<ChartTooltip labelFormat={(l) => minute(Number(l))} />} cursor={{ fill: 'var(--surface-2)' }} />
                    <Bar dataKey="completed" name="Completed" stackId="a" fill="var(--s1)" isAnimationActive={false} />
                    <Bar dataKey="failed" name="Failed" stackId="a" fill="var(--s2)" radius={[3, 3, 0, 0]} isAnimationActive={false} />
                  </BarChart>
                </ResponsiveContainer>
              </div>
            )}
          </DataState>
        </Panel>
      </div>

      <div className="mb-3 flex items-center">
        <Segmented<Filter>
          label="Outcome"
          value={filter}
          onChange={setFilter}
          options={[
            { value: 'ALL', label: 'All' },
            { value: 'COMPLETED', label: 'Completed' },
            { value: 'FAILED', label: 'Failed' },
          ]}
        />
      </div>

      <Panel bodyClass="">
        <DataState poll={payments} isEmpty={() => visible.length === 0} empty="No payments">
          {() => (
            <Table>
              <thead>
                <tr>
                  <th className={`${th} w-6`} />
                  <th className={th}>Order</th>
                  <th className={`${th} text-right`}>Amount</th>
                  <th className={th}>Outcome</th>
                  <th className={th}>Reason</th>
                  <th className={th}>Time</th>
                </tr>
              </thead>
              <tbody>
                {visible.map((p) => (
                  <Fragment key={p.orderId}>
                    <tr className="cursor-pointer hover:bg-surface-2" onClick={() => setExpanded(expanded === p.orderId ? null : p.orderId)} aria-expanded={expanded === p.orderId}>
                      <td className={`${td} text-ink-3`}>
                        <Icon name={expanded === p.orderId ? 'chevronDown' : 'chevronRight'} size={13} />
                      </td>
                      <td className={td} onClick={(e) => e.stopPropagation()}>
                        <OrderLink id={p.orderId} />
                      </td>
                      <td className={`${td} text-right tabular`}>{fmtMoney(p.amount)}</td>
                      <td className={td}>
                        <StatusText status={p.status} />
                      </td>
                      <td className={`${td} max-w-80 truncate text-ink-2`}>{p.reason ?? ''}</td>
                      <td className={`${td} text-ink-2 tabular`}>{fmtDateTime(p.createdAt)}</td>
                    </tr>
                    {expanded === p.orderId && (
                      <tr>
                        <td />
                        <td colSpan={5} className="px-3 pt-1 pb-3">
                          <dl className="grid grid-cols-[7rem_1fr] gap-y-1 text-[12.5px]">
                            <dt className="text-ink-2">Payment ID</dt>
                            <dd>
                              <Mono>{p.paymentId}</Mono>
                            </dd>
                            <dt className="text-ink-2">Recorded at</dt>
                            <dd className="tabular">{new Date(p.createdAt).toISOString()}</dd>
                            {p.reason && (
                              <>
                                <dt className="text-ink-2">Reason</dt>
                                <dd className="whitespace-normal">{p.reason}</dd>
                              </>
                            )}
                          </dl>
                        </td>
                      </tr>
                    )}
                  </Fragment>
                ))}
              </tbody>
            </Table>
          )}
        </DataState>
      </Panel>
    </>
  );
}
