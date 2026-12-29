import { useRef, useState } from 'react';
import { SERVICE_LABEL } from '../components/charts';
import { Icon } from '../components/Icon';
import { OrderLink } from '../components/Link';
import { SagaDiagram } from '../components/SagaDiagram';
import {
  Button,
  DataState,
  Field,
  Hint,
  Modal,
  PageHeader,
  Panel,
  Segmented,
  Spinner,
  Status,
  Table,
  Updated,
  cx,
  errorMessage,
  inputClass,
  td,
  th,
  useToast,
} from '../components/ui';
import { api, SERVICES, type FailureMode, type ServiceName } from '../lib/api';
import { EXPERIMENTS, newExperimentOrderId, type Experiment } from '../lib/experiments';
import { fmtDuration, fmtNumber, randomId } from '../lib/format';
import { byService } from '../lib/metrics';
import { usePoll } from '../lib/usePoll';
import { useSaga } from '../lib/useSaga';

type StepState = { label: string; status: 'waiting' | 'running' | 'done' | 'failed'; detail?: string; ms?: number };
interface Run {
  experiment: Experiment;
  orderId: string;
  steps: StepState[];
  state: 'running' | 'passed' | 'failed';
  startedAt: number;
}

export function FailureLab() {
  const [run, setRun] = useState<Run | null>(null);
  const running = run?.state === 'running';
  const runRef = useRef(0);

  const start = async (experiment: Experiment) => {
    const token = ++runRef.current;
    const orderId = newExperimentOrderId(experiment);
    const steps = experiment.steps(orderId);
    const current: Run = {
      experiment,
      orderId,
      steps: steps.map((s) => ({ label: s.label, status: 'waiting' })),
      state: 'running',
      startedAt: Date.now(),
    };
    const publish = () => token === runRef.current && setRun({ ...current, steps: current.steps.map((s) => ({ ...s })) });
    publish();
    try {
      for (let i = 0; i < steps.length; i++) {
        current.steps[i].status = 'running';
        publish();
        const t0 = performance.now();
        try {
          const detail = await steps[i].run();
          Object.assign(current.steps[i], { status: 'done', detail: detail || undefined, ms: performance.now() - t0 });
        } catch (e) {
          Object.assign(current.steps[i], { status: 'failed', detail: errorMessage(e), ms: performance.now() - t0 });
          current.state = 'failed';
          return;
        } finally {
          publish();
        }
      }
      current.state = 'passed';
    } finally {
      await experiment.cleanup?.(orderId);
      publish();
    }
  };

  return (
    <>
      <PageHeader title="Failure Lab" />
      <div className="grid gap-4 xl:grid-cols-5">
        <div className="space-y-4 xl:col-span-3">
          <Panel title="Guided experiments" bodyClass="divide-y divide-line">
            {EXPERIMENTS.map((e) => (
              <div key={e.id} className={cx('flex items-center gap-3 px-3 py-2.5', run?.experiment.id === e.id && 'bg-surface-2')}>
                <div className="min-w-0 flex-1">
                  <div className="flex items-center gap-1.5 font-medium">
                    {e.name}
                    <Hint text={e.description} />
                  </div>
                  <div className="truncate text-[12px] text-ink-2">{e.expected}</div>
                </div>
                <Button
                  variant={run?.experiment.id === e.id ? 'primary' : 'secondary'}
                  icon="play"
                  disabled={running}
                  busy={running && run?.experiment.id === e.id}
                  onClick={() => start(e)}
                >
                  Run
                </Button>
              </div>
            ))}
          </Panel>
          {run && <RunView run={run} />}
        </div>

        <div className="space-y-4 xl:col-span-2">
          <RulesPanel />
          <CountersPanel />
        </div>
      </div>
    </>
  );
}

function RunView({ run }: { run: Run }) {
  const saga = useSaga(run.orderId, run.state === 'running' ? 1200 : 4000);
  const elapsed = run.steps.reduce((n, s) => n + (s.ms ?? 0), 0);
  return (
    <Panel
      title={
        <span className="flex items-center gap-2">
          {run.experiment.name}
          <OrderLink id={run.orderId} />
        </span>
      }
      actions={
        <span data-run-state={run.state} className="flex items-center gap-2">{run.state === 'running' ? (
          <Status tone="info" label="Running" pulse />
        ) : (
          <>
            <span className="text-[11.5px] text-ink-3 tabular">{fmtDuration(elapsed)}</span>
            <Status tone={run.state === 'passed' ? 'good' : 'critical'} label={run.state === 'passed' ? 'Passed' : 'Failed'} />
          </>
        )}</span>
      }
    >
      <ol className="mb-4 space-y-1.5" aria-label="Experiment steps">
        {run.steps.map((s, i) => (
          <li key={i} className="flex items-start gap-2 text-[12.5px]">
            <span className="mt-0.5 flex size-4 items-center justify-center">
              {s.status === 'running' ? (
                <Spinner className="text-accent" />
              ) : s.status === 'done' ? (
                <Icon name="check" size={14} className="text-good-ink" />
              ) : s.status === 'failed' ? (
                <Icon name="x" size={14} className="text-critical-ink" />
              ) : (
                <span className="size-1.5 rounded-full bg-ink-3" />
              )}
            </span>
            <span className={cx('min-w-0 flex-1', s.status === 'waiting' && 'text-ink-3')}>
              {s.label}
              {s.detail && <span className={cx('block text-[12px] break-words', s.status === 'failed' ? 'text-critical-ink' : 'text-ink-2')}>{s.detail}</span>}
            </span>
            {s.ms != null && <span className="text-[11.5px] text-ink-3 tabular">{fmtDuration(s.ms)}</span>}
          </li>
        ))}
      </ol>
      <DataState poll={saga} compact>
        {(data) => <SagaDiagram steps={data.steps} missing={data.missing} />}
      </DataState>
    </Panel>
  );
}

async function loadRules() {
  const results = await Promise.allSettled(SERVICES.map((s) => api.failures(s)));
  const rows: { service: ServiceName; orderId: string; mode: FailureMode | null; failures: number; attempts: number }[] = [];
  const unavailable: ServiceName[] = [];
  results.forEach((r, i) => {
    const service = SERVICES[i];
    if (r.status === 'rejected') {
      unavailable.push(service);
      return;
    }
    const ids = new Set([...Object.keys(r.value.rules), ...Object.keys(r.value.attempts)]);
    ids.forEach((orderId) => {
      const rule = r.value.rules[orderId];
      rows.push({ service, orderId, mode: rule?.mode ?? null, failures: rule?.failures ?? 0, attempts: r.value.attempts[orderId] ?? 0 });
    });
  });
  if (unavailable.length === SERVICES.length) throw (results[0] as PromiseRejectedResult).reason;
  // Active rules first, then the most recently seen order IDs (IDs are random, so sort by name).
  rows.sort((a, b) => Number(!!b.mode) - Number(!!a.mode) || b.orderId.localeCompare(a.orderId));
  return { rows, unavailable };
}

function RulesPanel() {
  const rules = usePoll(loadRules, 2500);
  const [adding, setAdding] = useState(false);
  const toast = useToast();

  return (
    <Panel
      title="Failure rules"
      hint="Rules live in each service's memory and apply to one order ID. Attempts counts every handling attempt for that order that met a rule or a FAIL-<SERVICE>-… ID directive."
      bodyClass=""
      actions={
        <>
          <Updated at={rules.updatedAt} error={rules.error} />
          <Button variant="primary" icon="plus" onClick={() => setAdding(true)}>
            Add rule
          </Button>
        </>
      }
    >
      <DataState poll={rules} isEmpty={(d) => d.rows.length === 0 && d.unavailable.length === 0} empty="No rules or simulated failures" compact>
        {(data) => (
          <>
            {data.unavailable.length > 0 && (
              <div className="flex items-center gap-1.5 border-b border-line px-3 py-2 text-[12px] text-critical-ink">
                <Icon name="alert" size={13} /> Unavailable: {data.unavailable.map((s) => SERVICE_LABEL[s]).join(', ')}
              </div>
            )}
            <Table>
              <thead>
                <tr>
                  <th className={th}>Service</th>
                  <th className={th}>Order</th>
                  <th className={th}>Rule</th>
                  <th className={`${th} text-right`}>Attempts</th>
                  <th className={th} />
                </tr>
              </thead>
              <tbody>
                {data.rows.slice(0, 30).map((r) => (
                  <tr key={r.service + r.orderId}>
                    <td className={td}>{SERVICE_LABEL[r.service]}</td>
                    <td className={`${td} max-w-40 truncate`}>
                      <OrderLink id={r.orderId} />
                    </td>
                    <td className={td}>
                      {r.mode === 'PERMANENT' ? (
                        <Status tone="critical" label="Permanent" />
                      ) : r.mode === 'TRANSIENT' ? (
                        <Status tone="warning" label={`Transient ×${r.failures}`} />
                      ) : (
                        <span className="text-ink-3">{r.orderId.startsWith('FAIL-') ? 'ID directive' : 'removed'}</span>
                      )}
                    </td>
                    <td className={`${td} text-right tabular`}>{r.attempts}</td>
                    <td className={`${td} w-0 text-right`}>
                      {r.mode && (
                        <Button
                          variant="ghost"
                          icon="trash"
                          aria-label={`Remove rule for ${r.orderId}`}
                          onClick={async () => {
                            try {
                              await api.clearFailure(r.service, r.orderId);
                              rules.reload();
                            } catch (e) {
                              toast('critical', errorMessage(e));
                            }
                          }}
                        />
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </Table>
          </>
        )}
      </DataState>
      <AddRuleModal open={adding} onClose={() => setAdding(false)} onAdded={rules.reload} />
    </Panel>
  );
}

function AddRuleModal({ open, onClose, onAdded }: { open: boolean; onClose: () => void; onAdded: () => void }) {
  const [service, setService] = useState<ServiceName>('payment');
  const [orderId, setOrderId] = useState(() => randomId('ORD'));
  const [mode, setMode] = useState<FailureMode>('TRANSIENT');
  const [failures, setFailures] = useState(2);
  const [busy, setBusy] = useState(false);
  const toast = useToast();
  const valid = /^[A-Za-z0-9._-]{1,64}$/.test(orderId) && (mode === 'PERMANENT' || failures >= 1);

  return (
    <Modal
      open={open}
      onClose={onClose}
      title="Add failure rule"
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
                await api.setFailure(service, orderId, mode, mode === 'TRANSIENT' ? failures : undefined);
                toast('good', `Rule set on ${SERVICE_LABEL[service]} for ${orderId}`);
                onAdded();
                onClose();
                setOrderId(randomId('ORD'));
              } catch (e) {
                toast('critical', errorMessage(e));
              } finally {
                setBusy(false);
              }
            }}
          >
            Add rule
          </Button>
        </>
      }
    >
      <div className="grid grid-cols-2 gap-3">
        <Field label="Service">
          <select className={inputClass} value={service} onChange={(e) => setService(e.target.value as ServiceName)}>
            {SERVICES.map((s) => (
              <option key={s} value={s}>
                {SERVICE_LABEL[s]}
              </option>
            ))}
          </select>
        </Field>
        <Field label="Order ID" hint="Set the rule first, then create an order with this ID on the Orders page.">
          <input className={`${inputClass} font-mono`} value={orderId} onChange={(e) => setOrderId(e.target.value.trim())} />
        </Field>
        <div className="col-span-2">
          <Field group label="Mode" hint="Transient failures are retried (3 retries with exponential backoff). Permanent failures go straight to the dead-letter topic.">
            <Segmented
              label="Mode"
              value={mode}
              onChange={setMode}
              options={[
                { value: 'TRANSIENT', label: 'Transient' },
                { value: 'PERMANENT', label: 'Permanent' },
              ]}
            />
          </Field>
        </div>
        {mode === 'TRANSIENT' && (
          <Field label="Failing attempts per event" hint="1–3 recover through retries; 4 or more exhaust them and dead-letter the event.">
            <input type="number" min={1} max={20} className={inputClass} value={failures} onChange={(e) => setFailures(Number(e.target.value))} />
          </Field>
        )}
      </div>
    </Modal>
  );
}

function CountersPanel() {
  const counters = usePoll(async () => {
    const [failed, dead, replayed, duplicates] = await Promise.all([
      byService('sum by (application) (orderstream_kafka_failed_deliveries_total)'),
      byService('sum by (application) (orderstream_dlt_published_total)'),
      byService('sum by (application) (orderstream_dlt_replayed_total)'),
      byService('sum by (application) (orderstream_events_duplicates_total)'),
    ]);
    return { failed, dead, replayed, duplicates };
  }, 5000);
  return (
    <Panel title="Delivery counters" hint="Since each service started, from Prometheus (scraped every 5 s). Failed: delivery attempts that threw, including retries. To DLT: records dead-lettered. Duplicates: redelivered events skipped by eventId." bodyClass="">
      <DataState poll={counters} compact>
        {(c) => (
          <Table>
            <thead>
              <tr>
                <th className={th}>Service</th>
                <th className={`${th} text-right`}>Failed</th>
                <th className={`${th} text-right`}>To DLT</th>
                <th className={`${th} text-right`}>Replayed</th>
                <th className={`${th} text-right`}>Duplicates</th>
              </tr>
            </thead>
            <tbody>
              {SERVICES.map((s) => (
                <tr key={s}>
                  <td className={td}>{SERVICE_LABEL[s]}</td>
                  <td className={`${td} text-right tabular`}>{fmtNumber(c.failed[s] ?? 0)}</td>
                  <td className={`${td} text-right tabular`}>{fmtNumber(c.dead[s] ?? 0)}</td>
                  <td className={`${td} text-right tabular`}>{fmtNumber(c.replayed[s] ?? 0)}</td>
                  <td className={`${td} text-right tabular`}>{fmtNumber(c.duplicates[s] ?? 0)}</td>
                </tr>
              ))}
            </tbody>
          </Table>
        )}
      </DataState>
    </Panel>
  );
}
