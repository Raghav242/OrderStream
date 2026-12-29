import { Fragment, useState } from 'react';
import { Meter } from '../components/charts';
import { Icon } from '../components/Icon';
import { DataState, Mono, PageHeader, Panel, Segmented, Status, Table, Tabs, Tip, Updated, cx, inputClass, td, th } from '../components/ui';
import { api, type Broker, type Cluster, type ConsumerGroup, type Topic } from '../lib/api';
import { fmtNumber } from '../lib/format';
import { useQueryParam } from '../lib/router';
import { usePoll } from '../lib/usePoll';

type View = 'topics' | 'groups';

export function KafkaExplorer() {
  const cluster = usePoll(api.cluster, 4000);
  const [view, setView] = useQueryParam('view');
  const tab: View = view === 'groups' ? 'groups' : 'topics';

  return (
    <>
      <PageHeader title="Kafka Explorer">
        {cluster.data && (
          <Tip text="Cluster ID">
            <Mono className="text-ink-3">{cluster.data.clusterId}</Mono>
          </Tip>
        )}
        <Updated at={cluster.updatedAt} error={cluster.error} />
      </PageHeader>
      <DataState poll={cluster}>
        {(c) => (
          <div className="space-y-4">
            <BrokerRow cluster={c} />
            <Tabs
              value={tab}
              onChange={(v) => setView(v === 'topics' ? null : v)}
              tabs={[
                { value: 'topics', label: `Topics ${c.topics.length}` },
                { value: 'groups', label: `Consumer groups ${c.groups.length}` },
              ]}
            />
            {tab === 'topics' ? <Topics cluster={c} /> : <Groups groups={c.groups} />}
          </div>
        )}
      </DataState>
    </>
  );
}

function BrokerRow({ cluster }: { cluster: Cluster }) {
  const maxLeaders = Math.max(1, ...cluster.brokers.map((b) => b.leaderPartitions));
  return (
    <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
      {cluster.brokers.map((b: Broker) => (
        <div key={b.id} className={cx('rounded-lg border bg-surface p-3', b.online ? 'border-line' : 'border-critical')}>
          <div className="flex items-center gap-2">
            <span className="font-semibold">Broker {b.id}</span>
            {cluster.controllerId === b.id && (
              <Tip text="Active KRaft controller (metadata quorum leader)">
                <span className="rounded border border-line px-1.5 text-[10.5px] text-ink-2">controller</span>
              </Tip>
            )}
            <span className="ml-auto">
              <Status tone={b.online ? 'good' : 'critical'} label={b.online ? 'Online' : 'Offline'} />
            </span>
          </div>
          <div className="mt-1 font-mono text-[11.5px] text-ink-3">{b.online ? `${b.host}:${b.port}` : 'not reachable'}</div>
          <div className="mt-3 grid grid-cols-[4.5rem_1fr_2rem] items-center gap-x-2 gap-y-1.5 text-[12px]">
            <span className="text-ink-2">Leaders</span>
            <Meter value={b.leaderPartitions} max={maxLeaders} />
            <span className="text-right tabular">{b.leaderPartitions}</span>
            <span className="text-ink-2">Replicas</span>
            <span />
            <span className="text-right tabular">{b.replicaPartitions}</span>
          </div>
        </div>
      ))}
    </div>
  );
}

function Topics({ cluster }: { cluster: Cluster }) {
  const [filter, setFilter] = useState<'app' | 'dlt' | 'all'>('app');
  const [search, setSearch] = useState('');
  const [open, setOpen] = useState<string | null>(null);
  const topics = cluster.topics.filter(
    (t) =>
      (filter === 'all' || (filter === 'dlt') === t.name.endsWith('.DLT')) &&
      (!search || t.name.toLowerCase().includes(search.toLowerCase())),
  );

  return (
    <Panel
      bodyClass=""
      title={
        <Segmented
          label="Topic filter"
          value={filter}
          onChange={setFilter}
          options={[
            { value: 'app', label: 'Saga topics' },
            { value: 'dlt', label: 'Dead-letter topics' },
            { value: 'all', label: 'All' },
          ]}
        />
      }
      actions={<input className={`${inputClass} w-48`} placeholder="Search topics" value={search} onChange={(e) => setSearch(e.target.value)} aria-label="Search topics" />}
    >
      <Table>
        <thead>
          <tr>
            <th className={`${th} w-6`} />
            <th className={th}>Topic</th>
            <th className={`${th} text-right`}>Partitions</th>
            <th className={`${th} text-right`}>RF</th>
            <th className={`${th} text-right`}>
              <span className="inline-flex items-center gap-1">
                Min ISR
              </span>
            </th>
            <th className={`${th} text-right`}>Records</th>
            <th className={th}>Replication</th>
          </tr>
        </thead>
        <tbody>
          {topics.map((t) => {
            const records = t.partitions.reduce((n, p) => n + Math.max(0, (p.endOffset ?? 0) - (p.startOffset ?? 0)), 0);
            const under = t.partitions.filter((p) => p.isr.length < p.replicas.length).length;
            const atRisk = t.partitions.filter((p) => t.minInsyncReplicas != null && p.isr.length < t.minInsyncReplicas).length;
            const leaderless = t.partitions.filter((p) => p.leader == null).length;
            const isOpen = open === t.name;
            return (
              <Fragment key={t.name}>
                <tr className="cursor-pointer hover:bg-surface-2" onClick={() => setOpen(isOpen ? null : t.name)} aria-expanded={isOpen}>
                  <td className={`${td} text-ink-3`}>
                    <Icon name={isOpen ? 'chevronDown' : 'chevronRight'} size={13} />
                  </td>
                  <td className={td}>
                    <Mono>{t.name}</Mono>
                  </td>
                  <td className={`${td} text-right tabular`}>{t.partitions.length}</td>
                  <td className={`${td} text-right tabular`}>{t.replicationFactor}</td>
                  <td className={`${td} text-right tabular`}>{t.minInsyncReplicas ?? '—'}</td>
                  <td className={`${td} text-right tabular`}>
                    <Tip text="Offset span, including transaction markers">
                      <span>{fmtNumber(records)}</span>
                    </Tip>
                  </td>
                  <td className={td}>
                    {leaderless ? (
                      <Status tone="critical" label={`${leaderless} offline`} />
                    ) : atRisk ? (
                      <Status tone="critical" label={`${atRisk} below min ISR`} />
                    ) : under ? (
                      <Status tone="serious" label={`${under} under-replicated`} />
                    ) : (
                      <Status tone="good" label="In sync" />
                    )}
                  </td>
                </tr>
                {isOpen && (
                  <tr>
                    <td />
                    <td colSpan={6} className="px-3 pt-1 pb-3">
                      <PartitionTable topic={t} />
                    </td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </tbody>
      </Table>
      {topics.length === 0 && <div className="py-8 text-center text-ink-3">No topics</div>}
    </Panel>
  );
}

function PartitionTable({ topic }: { topic: Topic }) {
  return (
    <div className="rounded-md border border-line">
      <Table>
        <thead>
          <tr>
            <th className={th}>Partition</th>
            <th className={th}>Leader</th>
            <th className={th}>
              <span className="flex items-center gap-2">
                Replicas
                <span className="flex items-center gap-1 font-normal text-ink-3">
                  <ReplicaChip id={0} leader={false} inSync label="" /> in ISR
                  <ReplicaChip id={0} leader={false} inSync={false} label="" /> out of sync
                </span>
              </span>
            </th>
            <th className={`${th} text-right`}>Start offset</th>
            <th className={`${th} text-right`}>End offset</th>
          </tr>
        </thead>
        <tbody>
          {topic.partitions.map((p) => (
            <tr key={p.partition}>
              <td className={`${td} tabular`}>{p.partition}</td>
              <td className={td}>{p.leader == null ? <Status tone="critical" label="none" /> : <span className="tabular">Broker {p.leader}</span>}</td>
              <td className={td}>
                <div className="flex gap-1">
                  {p.replicas.map((r) => (
                    <ReplicaChip key={r} id={r} leader={r === p.leader} inSync={p.isr.includes(r)} />
                  ))}
                </div>
              </td>
              <td className={`${td} text-right tabular`}>{fmtNumber(p.startOffset)}</td>
              <td className={`${td} text-right tabular`}>{fmtNumber(p.endOffset)}</td>
            </tr>
          ))}
        </tbody>
      </Table>
    </div>
  );
}

function ReplicaChip({ id, leader, inSync, label }: { id: number; leader: boolean; inSync: boolean; label?: string }) {
  return (
    <span
      title={label === '' ? undefined : `Broker ${id}${leader ? ' (leader)' : ''}: ${inSync ? 'in sync' : 'not in ISR'}`}
      className={cx(
        'inline-flex h-5 min-w-5 items-center justify-center rounded px-1 text-[11px] tabular',
        inSync ? 'bg-surface-2 text-ink' : 'border border-dashed border-critical text-critical-ink',
        leader && 'font-semibold ring-1 ring-ink-2',
        label === '' && 'h-3 min-w-3 px-0',
      )}
    >
      {label ?? id}
    </span>
  );
}

function Groups({ groups }: { groups: ConsumerGroup[] }) {
  const [open, setOpen] = useState<string | null>(null);
  const maxLag = Math.max(100, ...groups.map((g) => g.lag ?? 0));
  if (!groups.length) return <div className="py-8 text-center text-ink-3">No consumer groups</div>;
  return (
    <Panel bodyClass="" hint="Lag is the distance from the committed offset to the last committed record (read_committed). Transaction markers can leave a lag of 1 on an idle partition.">
      <Table>
        <thead>
          <tr>
            <th className={`${th} w-6`} />
            <th className={th}>Group</th>
            <th className={th}>State</th>
            <th className={`${th} text-right`}>Members</th>
            <th className={`${th} text-right`}>Partitions</th>
            <th className={`${th} w-1/4`}>Lag</th>
            <th className={`${th} text-right`} />
          </tr>
        </thead>
        <tbody>
          {groups.map((g) => {
            const isOpen = open === g.groupId;
            return (
              <Fragment key={g.groupId}>
                <tr className="cursor-pointer hover:bg-surface-2" onClick={() => setOpen(isOpen ? null : g.groupId)} aria-expanded={isOpen}>
                  <td className={`${td} text-ink-3`}>
                    <Icon name={isOpen ? 'chevronDown' : 'chevronRight'} size={13} />
                  </td>
                  <td className={td}>
                    <Mono>{g.groupId}</Mono>
                  </td>
                  <td className={td}>
                    <Status tone={g.state.toUpperCase() === 'STABLE' ? 'good' : ['EMPTY', 'DEAD'].includes(g.state.toUpperCase()) ? 'neutral' : 'warning'} label={g.state.toLowerCase()} />
                  </td>
                  <td className={`${td} text-right tabular`}>{g.members}</td>
                  <td className={`${td} text-right tabular`}>{g.partitions.length}</td>
                  <td className={td}>
                    <Meter value={g.lag ?? 0} max={maxLag} />
                  </td>
                  <td className={`${td} text-right tabular`}>{fmtNumber(g.lag)}</td>
                </tr>
                {isOpen && (
                  <tr>
                    <td />
                    <td colSpan={6} className="px-3 pt-1 pb-3">
                      <div className="rounded-md border border-line">
                        <Table>
                          <thead>
                            <tr>
                              <th className={th}>Topic</th>
                              <th className={`${th} text-right`}>Partition</th>
                              <th className={`${th} text-right`}>Committed</th>
                              <th className={`${th} text-right`}>End</th>
                              <th className={`${th} text-right`}>Lag</th>
                              <th className={th}>Consumer</th>
                            </tr>
                          </thead>
                          <tbody>
                            {g.partitions.map((p) => (
                              <tr key={`${p.topic}-${p.partition}`}>
                                <td className={td}>
                                  <Mono>{p.topic}</Mono>
                                </td>
                                <td className={`${td} text-right tabular`}>{p.partition}</td>
                                <td className={`${td} text-right tabular`}>{fmtNumber(p.committedOffset)}</td>
                                <td className={`${td} text-right tabular`}>{fmtNumber(p.endOffset)}</td>
                                <td className={`${td} text-right tabular`}>{fmtNumber(p.lag)}</td>
                                <td className={`${td} text-ink-2`}>
                                  {p.clientId ? (
                                    <Mono>
                                      {p.clientId}
                                      {p.host ? ` ${p.host}` : ''}
                                    </Mono>
                                  ) : (
                                    'unassigned'
                                  )}
                                </td>
                              </tr>
                            ))}
                          </tbody>
                        </Table>
                      </div>
                    </td>
                  </tr>
                )}
              </Fragment>
            );
          })}
        </tbody>
      </Table>
    </Panel>
  );
}
