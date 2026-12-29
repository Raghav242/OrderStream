import { Fragment, useState } from 'react';
import { SERVICE_LABEL } from '../components/charts';
import { Icon } from '../components/Icon';
import { OrderLink } from '../components/Link';
import {
  Button,
  Confirm,
  CopyButton,
  DataState,
  Mono,
  PageHeader,
  Panel,
  Segmented,
  Status,
  Table,
  Tip,
  Updated,
  cx,
  errorMessage,
  td,
  th,
  useToast,
} from '../components/ui';
import { api, SERVICES, type DeadLetter, type ReplayResult, type ServiceName } from '../lib/api';
import { fmtDateTime, prettyJson, shortClass } from '../lib/format';
import { useQueryParam } from '../lib/router';
import { usePoll } from '../lib/usePoll';

interface TopicRow {
  service: ServiceName;
  sourceTopic: string;
  dltTopic: string;
  total: number;
  pending: number;
}

async function loadSummaries() {
  const results = await Promise.allSettled(SERVICES.map((s) => api.dltSummary(s)));
  const rows: TopicRow[] = [];
  const unavailable: { service: ServiceName; error: unknown }[] = [];
  results.forEach((r, i) => {
    if (r.status === 'fulfilled') r.value.forEach((t) => rows.push({ service: SERVICES[i], ...t }));
    else unavailable.push({ service: SERVICES[i], error: r.reason });
  });
  if (unavailable.length === SERVICES.length) throw unavailable[0].error;
  return { rows, unavailable };
}

type ReplayTarget = { service: ServiceName; topic: string; letter?: DeadLetter; pending?: number };

export function DeadLetters() {
  const summaries = usePoll(loadSummaries, 5000);
  const [selService, setSelService] = useQueryParam('service');
  const [selTopic, setSelTopic] = useQueryParam('topic');
  const [replayTarget, setReplayTarget] = useState<ReplayTarget | null>(null);
  const [results, setResults] = useState<ReplayResult[] | null>(null);
  const toast = useToast();

  const selected = summaries.data?.rows.find((r) => r.service === selService && r.sourceTopic === selTopic) ?? null;

  const replay = async (target: ReplayTarget) => {
    try {
      const res = await api.replay(
        target.service,
        target.topic,
        target.letter ? { partition: target.letter.partition, offset: target.letter.offset } : undefined,
      );
      setResults(res);
      const replayed = res.filter((r) => r.status === 'REPLAYED').length;
      const failed = res.filter((r) => r.status === 'FAILED').length;
      toast(failed ? 'critical' : replayed ? 'good' : 'neutral', `${replayed} replayed${failed ? `, ${failed} failed` : ''}${res.length - replayed - failed ? `, ${res.length - replayed - failed} already replayed` : ''}`);
      summaries.reload();
    } catch (e) {
      toast('critical', errorMessage(e));
    }
  };

  const totalPending = summaries.data?.rows.reduce((n, r) => n + r.pending, 0);

  return (
    <>
      <PageHeader title="Dead Letters">
        <Updated at={summaries.updatedAt} error={summaries.error} />
      </PageHeader>

      <Panel
        bodyClass=""
        title={totalPending != null ? (totalPending ? <Status tone="serious" label={`${totalPending} pending replay`} /> : <Status tone="good" label="Nothing pending" />) : 'Dead-letter topics'}
        hint="Each service dead-letters the records it could not process to <topic>.DLT on the same partition. Replay sends a record back to its source topic once; the claim is stored in the service's database."
      >
        <DataState poll={summaries} isEmpty={(d) => d.rows.length === 0} empty="No dead-letter topics">
          {(data) => (
            <>
              {data.unavailable.length > 0 && (
                <div className="flex items-center gap-1.5 border-b border-line px-3 py-2 text-[12px] text-critical-ink">
                  <Icon name="alert" size={13} /> Unavailable: {data.unavailable.map((u) => SERVICE_LABEL[u.service]).join(', ')}
                </div>
              )}
              <Table>
                <thead>
                  <tr>
                    <th className={th}>Consumer</th>
                    <th className={th}>Source topic</th>
                    <th className={th}>DLT</th>
                    <th className={`${th} text-right`}>Pending</th>
                    <th className={`${th} text-right`}>Total</th>
                    <th className={th} />
                  </tr>
                </thead>
                <tbody>
                  {data.rows.map((r) => {
                    const isSel = selected === r;
                    return (
                      <tr
                        key={r.service + r.sourceTopic}
                        className={cx('cursor-pointer hover:bg-surface-2', isSel && 'bg-surface-2')}
                        onClick={() => {
                          setSelService(r.service);
                          setSelTopic(r.sourceTopic);
                        }}
                        aria-selected={isSel}
                      >
                        <td className={td}>{SERVICE_LABEL[r.service]}</td>
                        <td className={td}>
                          <Mono>{r.sourceTopic}</Mono>
                        </td>
                        <td className={td}>
                          <Mono className="text-ink-2">{r.dltTopic}</Mono>
                        </td>
                        <td className={`${td} text-right tabular`}>{r.pending ? <span className="font-semibold">{r.pending}</span> : <span className="text-ink-3">0</span>}</td>
                        <td className={`${td} text-right text-ink-2 tabular`}>{r.total}</td>
                        <td className={`${td} w-0 text-right`}>
                          {r.pending > 0 && (
                            <Button
                              icon="replay"
                              onClick={(e) => {
                                e.stopPropagation();
                                setReplayTarget({ service: r.service, topic: r.sourceTopic, pending: r.pending });
                              }}
                            >
                              Replay {r.pending}
                            </Button>
                          )}
                        </td>
                      </tr>
                    );
                  })}
                </tbody>
              </Table>
            </>
          )}
        </DataState>
      </Panel>

      {results && (
        <Panel className="mt-4" title="Last replay" actions={<Button variant="ghost" icon="x" aria-label="Dismiss" onClick={() => setResults(null)} />} bodyClass="">
          <Table>
            <thead>
              <tr>
                <th className={th}>Key</th>
                <th className={th}>From</th>
                <th className={th}>Result</th>
                <th className={th}>Sent to</th>
              </tr>
            </thead>
            <tbody>
              {results.map((r) => (
                <tr key={`${r.dltPartition}-${r.dltOffset}`}>
                  <td className={td}>{r.key ? <OrderLink id={r.key} /> : '—'}</td>
                  <td className={td}>
                    <Mono>
                      {r.dltTopic}[{r.dltPartition}]@{r.dltOffset}
                    </Mono>
                  </td>
                  <td className={td}>
                    <Status tone={r.status === 'REPLAYED' ? 'good' : r.status === 'FAILED' ? 'critical' : 'neutral'} label={r.status === 'FAILED' ? `Failed: ${r.error}` : r.status.toLowerCase().replace('_', ' ')} />
                  </td>
                  <td className={td}>
                    {r.targetTopic ? (
                      <Mono>
                        {r.targetTopic}[{r.targetPartition}]@{r.targetOffset}
                      </Mono>
                    ) : (
                      '—'
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
        </Panel>
      )}

      {selected && <LetterList row={selected} onReplay={(letter) => setReplayTarget({ service: selected.service, topic: selected.sourceTopic, letter })} />}

      <Confirm
        open={!!replayTarget}
        onClose={() => setReplayTarget(null)}
        title={replayTarget?.letter ? 'Replay dead letter' : 'Replay pending dead letters'}
        confirmLabel="Replay"
        onConfirm={() => (replayTarget ? replay(replayTarget) : undefined)}
        body={
          replayTarget && (
            <>
              {replayTarget.letter ? (
                <>
                  Send record{' '}
                  <Mono>
                    {replayTarget.letter.dltTopic}[{replayTarget.letter.partition}]@{replayTarget.letter.offset}
                  </Mono>{' '}
                  (key <Mono>{replayTarget.letter.key}</Mono>) back to <Mono>{replayTarget.topic}</Mono>?
                </>
              ) : (
                <>
                  Send {replayTarget.pending} pending record(s) from <Mono>{replayTarget.topic}.DLT</Mono> back to <Mono>{replayTarget.topic}</Mono> for{' '}
                  {SERVICE_LABEL[replayTarget.service]}?
                </>
              )}
              <p className="mt-2">Fix the cause first (for example remove the failure rule in the Failure Lab), or the record fails again and returns to the DLT.</p>
            </>
          )
        }
      />
    </>
  );
}

function LetterList({ row, onReplay }: { row: TopicRow; onReplay: (letter: DeadLetter) => void }) {
  const letters = usePoll(() => api.deadLetters(row.service, row.sourceTopic), 5000, [row.service, row.sourceTopic]);
  const [filter, setFilter] = useState<'pending' | 'all'>('pending');
  const [open, setOpen] = useState<string | null>(null);
  const list = (letters.data ?? []).filter((l) => filter === 'all' || !l.replayed);

  return (
    <Panel
      className="mt-4"
      bodyClass=""
      title={
        <span className="flex items-center gap-2">
          <Mono>{row.dltTopic}</Mono>
          <span className="font-normal text-ink-2">· {SERVICE_LABEL[row.service]}</span>
        </span>
      }
      actions={
        <Segmented
          label="Show"
          value={filter}
          onChange={setFilter}
          options={[
            { value: 'pending', label: 'Pending' },
            { value: 'all', label: 'All' },
          ]}
        />
      }
    >
      <DataState poll={letters} isEmpty={() => list.length === 0} empty={filter === 'pending' ? 'No pending dead letters' : 'No dead letters'} compact>
        {() => (
          <Table>
            <thead>
              <tr>
                <th className={`${th} w-6`} />
                <th className={th}>Key</th>
                <th className={th}>Original</th>
                <th className={th}>Exception</th>
                <th className={th}>Dead-lettered</th>
                <th className={th}>State</th>
                <th className={th} />
              </tr>
            </thead>
            <tbody>
              {list.map((l) => {
                const id = `${l.partition}-${l.offset}`;
                const isOpen = open === id;
                return (
                  <Fragment key={id}>
                    <tr className="cursor-pointer hover:bg-surface-2" onClick={() => setOpen(isOpen ? null : id)} aria-expanded={isOpen}>
                      <td className={`${td} text-ink-3`}>
                        <Icon name={isOpen ? 'chevronDown' : 'chevronRight'} size={13} />
                      </td>
                      <td className={td} onClick={(e) => e.stopPropagation()}>
                        {l.key ? <OrderLink id={l.key} /> : '—'}
                      </td>
                      <td className={td}>
                        <Tip text="Source partition and offset">
                          <Mono>
                            p{l.originalPartition ?? '?'} @ {l.originalOffset ?? '?'}
                          </Mono>
                        </Tip>
                      </td>
                      <td className={`${td} max-w-96 truncate`} title={l.exceptionMessage ?? undefined}>
                        <Mono className="text-critical-ink">{shortClass(l.exception)}</Mono>
                      </td>
                      <td className={`${td} text-ink-2 tabular`}>{fmtDateTime(l.deadLetteredAt)}</td>
                      <td className={td}>{l.replayed ? <Status tone="neutral" label="Replayed" /> : <Status tone="serious" label="Pending" />}</td>
                      <td className={`${td} w-0 text-right`}>
                        {!l.replayed && (
                          <Button
                            icon="replay"
                            onClick={(e) => {
                              e.stopPropagation();
                              onReplay(l);
                            }}
                          >
                            Replay
                          </Button>
                        )}
                      </td>
                    </tr>
                    {isOpen && (
                      <tr>
                        <td />
                        <td colSpan={6} className="px-3 pt-1 pb-3">
                          <LetterDetails letter={l} />
                        </td>
                      </tr>
                    )}
                  </Fragment>
                );
              })}
            </tbody>
          </Table>
        )}
      </DataState>
    </Panel>
  );
}

function LetterDetails({ letter }: { letter: DeadLetter }) {
  const payload = prettyJson(letter.payload);
  const meta: [string, React.ReactNode][] = [
    ['DLT record', <Mono>{`${letter.dltTopic}[${letter.partition}]@${letter.offset}`}</Mono>],
    ['Source', <Mono>{`${letter.originalTopic}[${letter.originalPartition}]@${letter.originalOffset}`}</Mono>],
    ['Consumer group', <Mono>{letter.consumerGroup ?? '—'}</Mono>],
    ['Failed on', <Mono>{letter.failedInstance ?? '—'}</Mono>],
    ['Exception', <Mono className="break-all">{letter.exception ?? '—'}</Mono>],
  ];
  return (
    <div className="grid gap-3 whitespace-normal lg:grid-cols-2">
      <div className="space-y-2">
        <dl className="grid grid-cols-[7.5rem_1fr] gap-y-1 text-[12.5px]">
          {meta.map(([k, v]) => (
            <Fragment key={k}>
              <dt className="text-ink-2">{k}</dt>
              <dd className="min-w-0">{v}</dd>
            </Fragment>
          ))}
        </dl>
        {letter.exceptionMessage && (
          <div className="rounded-md border border-line bg-surface-2 p-2 font-mono text-[11.5px] break-words text-critical-ink">{letter.exceptionMessage}</div>
        )}
      </div>
      <div className="min-w-0">
        <div className="mb-1 flex items-center gap-2 text-[11.5px] font-medium text-ink-2">
          Payload {!payload.valid && letter.payload != null && <Status tone="critical" label="not valid JSON" />}
          {letter.payload != null && <CopyButton text={letter.payload} />}
        </div>
        <pre className="max-h-72 overflow-auto rounded-md border border-line bg-surface-2 p-2 font-mono text-[11.5px] leading-relaxed">{payload.text || '(empty)'}</pre>
      </div>
    </div>
  );
}
