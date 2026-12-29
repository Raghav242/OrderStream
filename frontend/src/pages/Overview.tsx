import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';
import { axisProps, ChartTooltip, gridProps, Legend, Meter, SERVICE_COLOR, SERVICE_LABEL } from '../components/charts';
import { Link } from '../components/Link';
import { DataState, Metric, PageHeader, Panel, Status, Updated, errorMessage, type Tone } from '../components/ui';
import { api, SERVICES, type ServiceName } from '../lib/api';
import { fmtNumber, fmtRate } from '../lib/format';
import { THROUGHPUT_QUERY, toServiceRows } from '../lib/metrics';
import { usePoll } from '../lib/usePoll';

const time = (t: number) => new Date(t).toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit', hour12: false });

export function Overview() {
  const stats = usePoll(api.orderStats, 3000);
  const throughput = usePoll(() => api.promRange(THROUGHPUT_QUERY, 15, 15).then(toServiceRows), 10000);
  const health = usePoll(
    () =>
      Promise.allSettled(SERVICES.map((s) => api.health(s))).then((results) =>
        results.map((r, i) => ({ service: SERVICES[i], status: r.status === 'fulfilled' ? r.value.status : null, error: r.status === 'rejected' ? r.reason : null })),
      ),
    5000,
  );
  const cluster = usePoll(api.cluster, 5000);

  const s = stats.data;
  const total = s ? s.PENDING + s.CONFIRMED + s.CANCELLED : undefined;
  const latest = throughput.data?.at(-1);
  const eventsPerSecond = latest ? SERVICES.reduce((sum, svc) => sum + (latest[svc] ?? 0), 0) : undefined;

  return (
    <>
      <PageHeader title="Overview">
        <Updated at={stats.updatedAt} error={stats.error} />
      </PageHeader>

      <div className="mb-4 grid grid-cols-2 divide-line rounded-lg border border-line bg-surface sm:grid-cols-3 lg:grid-cols-5 lg:divide-x">
        <Metric label="Orders" value={s ? fmtNumber(total) : stats.error ? '—' : '…'} sub={stats.error && !s ? errorMessage(stats.error) : undefined} />
        <Metric label="Pending" value={s ? fmtNumber(s.PENDING) : '—'} sub={<Link href="/orders?status=PENDING" className="hover:text-ink">View in flight</Link>} />
        <Metric
          label="Confirmed"
          value={s ? fmtNumber(s.CONFIRMED) : '—'}
          sub={s && total ? `${((s.CONFIRMED / total) * 100).toFixed(1)}%` : undefined}
        />
        <Metric
          label="Cancelled"
          value={s ? fmtNumber(s.CANCELLED) : '—'}
          sub={s && total ? `${((s.CANCELLED / total) * 100).toFixed(1)}%` : undefined}
        />
        <Metric
          label="Events / s"
          value={eventsPerSecond != null ? fmtRate(eventsPerSecond) : '—'}
          sub="all consumers, 1m rate"
          hint="Events processed by all services (excluding duplicates), from Prometheus."
        />
      </div>

      <div className="grid gap-4 lg:grid-cols-3">
        <Panel
          title="Processing throughput"
          hint="rate(orderstream_events_processed_total[1m]) per service, last 15 minutes."
          className="lg:col-span-2"
          actions={<Legend items={SERVICES.map((svc) => ({ label: SERVICE_LABEL[svc], color: SERVICE_COLOR[svc] }))} />}
        >
          <DataState poll={throughput} isEmpty={(d) => d.length === 0} empty="No metrics in the last 15 minutes">
            {(rows) => (
              <div className="h-60">
                <ResponsiveContainer>
                  <LineChart data={rows} margin={{ top: 8, right: 8, bottom: 0, left: -16 }}>
                    <CartesianGrid {...gridProps} />
                    <XAxis dataKey="t" type="number" scale="time" domain={['dataMin', 'dataMax']} tickFormatter={time} {...axisProps} minTickGap={40} />
                    <YAxis {...axisProps} tickFormatter={(v: number) => fmtRate(v)} width={48} />
                    <Tooltip
                      content={<ChartTooltip labelFormat={(l) => time(Number(l))} valueFormat={(v) => `${fmtRate(v)}/s`} />}
                      cursor={{ stroke: 'var(--axis)' }}
                    />
                    {SERVICES.map((svc) => (
                      <Line
                        key={svc}
                        dataKey={svc}
                        name={SERVICE_LABEL[svc]}
                        stroke={SERVICE_COLOR[svc]}
                        strokeWidth={2}
                        dot={false}
                        activeDot={{ r: 4, strokeWidth: 2, stroke: 'var(--surface)' }}
                        isAnimationActive={false}
                        connectNulls
                      />
                    ))}
                  </LineChart>
                </ResponsiveContainer>
              </div>
            )}
          </DataState>
        </Panel>

        <Panel title="Health" bodyClass="divide-y divide-line">
          <div className="space-y-2 p-3">
            <div className="text-[11.5px] font-medium text-ink-2">Services</div>
            {(health.data ?? SERVICES.map((service) => ({ service, status: undefined, error: null }))).map((h) => (
              <div key={h.service} className="flex items-center justify-between">
                <span>{SERVICE_LABEL[h.service as ServiceName]}</span>
                {h.status === undefined ? (
                  <span className="text-ink-3">…</span>
                ) : (
                  <Status tone={healthTone(h.status)} label={h.status ?? errorMessage(h.error)} />
                )}
              </div>
            ))}
          </div>
          <div className="p-3">
            <div className="mb-2 flex items-center text-[11.5px] font-medium text-ink-2">
              Brokers
              <Link href="/kafka" className="ml-auto font-normal text-ink-3 hover:text-ink">
                Explore
              </Link>
            </div>
            <DataState poll={cluster} compact>
              {(c) => {
                const online = c.brokers.filter((b) => b.online).length;
                const underReplicated = c.topics.reduce(
                  (n, t) => n + t.partitions.filter((p) => p.isr.length < p.replicas.length).length,
                  0,
                );
                return (
                  <div className="space-y-2">
                    <div className="flex gap-2">
                      {c.brokers.map((b) => (
                        <div
                          key={b.id}
                          className="flex flex-1 flex-col items-center rounded-md border border-line py-2"
                          title={b.online ? `${b.host}:${b.port}` : 'Offline'}
                        >
                          <span className="text-[11.5px] text-ink-2">Broker {b.id}</span>
                          <Status tone={b.online ? 'good' : 'critical'} label={b.online ? 'Up' : 'Down'} />
                          {c.controllerId === b.id && <span className="mt-0.5 text-[10.5px] text-ink-3">controller</span>}
                        </div>
                      ))}
                    </div>
                    <div className="flex justify-between text-[12px] text-ink-2">
                      <span>
                        {online}/{c.brokers.length} online
                      </span>
                      <span>
                        {underReplicated === 0 ? (
                          'All partitions in sync'
                        ) : (
                          <Status tone="serious" label={`${underReplicated} under-replicated`} />
                        )}
                      </span>
                    </div>
                  </div>
                );
              }}
            </DataState>
          </div>
        </Panel>

        <Panel
          title="Consumer lag"
          hint="Committed offset to the last committed record per partition (read_committed). A transaction marker can leave a lag of 1 on an idle partition."
          className="lg:col-span-3"
          actions={<Updated at={cluster.updatedAt} error={cluster.error} />}
        >
          <DataState poll={cluster} isEmpty={(c) => c.groups.length === 0} empty="No consumer groups" compact>
            {(c) => {
              const max = Math.max(100, ...c.groups.map((g) => g.lag ?? 0));
              return (
                <div className="grid gap-x-8 gap-y-2 md:grid-cols-2">
                  {c.groups.map((g) => (
                    <div key={g.groupId} className="grid grid-cols-[minmax(0,11rem)_1fr_3rem] items-center gap-3">
                      <span className="truncate font-mono text-[12px]" title={g.groupId}>
                        {g.groupId}
                      </span>
                      <Meter value={g.lag ?? 0} max={max} tone={(g.lag ?? 0) > 100 ? 'var(--serious)' : 'var(--s1)'} />
                      <span className="text-right tabular">{fmtNumber(g.lag)}</span>
                    </div>
                  ))}
                </div>
              );
            }}
          </DataState>
        </Panel>
      </div>
    </>
  );
}

function healthTone(status: string | null): Tone {
  if (status === 'UP') return 'good';
  if (status === null) return 'serious';
  return status === 'OUT_OF_SERVICE' || status === 'DOWN' ? 'critical' : 'warning';
}
