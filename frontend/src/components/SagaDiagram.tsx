import { useState } from 'react';
import type { ServiceName } from '../lib/api';
import { fmtDuration, fmtTime, shortType } from '../lib/format';
import { OUTCOME, sagaDuration, type Outcome, type SagaStep } from '../lib/saga';
import { SERVICE_LABEL } from './charts';
import { Icon } from './Icon';
import { cx, Mono, Status } from './ui';

const LANES: ServiceName[] = ['order', 'inventory', 'payment', 'notification'];
const LANE_H = 46;
const LABEL_W = 88;
const COL_W = 132;
const NODE_W = 116;
const NODE_H = 26;

const OUTCOME_COLOR: Record<Outcome, string> = {
  success: 'var(--good)',
  failure: 'var(--critical)',
  compensation: 'var(--serious)',
  neutral: 'var(--accent)',
};

const OUTCOME_LABEL: Record<Outcome, string> = {
  success: 'Success',
  failure: 'Failure',
  compensation: 'Compensation',
  neutral: 'Start',
};

/**
 * Swimlane diagram of an order's saga: one column per event in time order, the event in its
 * producer's lane, and a dot in each lane that consumed it. Click an event for its record details.
 */
export function SagaDiagram({ steps, missing = [] }: { steps: SagaStep[]; missing?: ServiceName[] }) {
  const [selectedId, setSelectedId] = useState<string | null>(null);
  const selected = steps.find((s) => s.eventId === selectedId) ?? steps[steps.length - 1];
  const laneY = (s: ServiceName) => LANES.indexOf(s) * LANE_H + LANE_H / 2;
  const colX = (i: number) => LABEL_W + i * COL_W + COL_W / 2;
  const width = LABEL_W + Math.max(steps.length, 4) * COL_W;
  const height = LANES.length * LANE_H;
  const duration = sagaDuration(steps);

  if (!steps.length) {
    return <div className="py-8 text-center text-[12.5px] text-ink-3">No events recorded for this order yet</div>;
  }

  return (
    <div className="space-y-3">
      <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-[11.5px] text-ink-2">
        {(['neutral', 'success', 'failure', 'compensation'] as Outcome[]).map((o) => (
          <span key={o} className="flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm border-2" style={{ borderColor: OUTCOME_COLOR[o] }} />
            {OUTCOME_LABEL[o]}
          </span>
        ))}
        <span className="flex items-center gap-1.5">
          <span className="size-2 rounded-full bg-ink-2" /> Consumed
        </span>
        {duration != null && <span className="ml-auto tabular">End-to-end {fmtDuration(duration)}</span>}
      </div>
      {missing.length > 0 && (
        <div className="flex items-center gap-1.5 text-[12px] text-critical-ink">
          <Icon name="alert" size={13} />
          History unavailable from {missing.map((m) => SERVICE_LABEL[m]).join(', ')}; the saga may be incomplete.
        </div>
      )}
      <div className="overflow-x-auto rounded-md border border-line">
        <svg width={width} height={height} className="block" role="img" aria-label="Saga event flow">
          {LANES.map((lane, i) => (
            <g key={lane}>
              {i > 0 && <line x1={0} x2={width} y1={i * LANE_H} y2={i * LANE_H} stroke="var(--line)" />}
              <text x={12} y={laneY(lane) + 4} fontSize={11.5} fill="var(--ink-2)">
                {SERVICE_LABEL[lane]}
              </text>
            </g>
          ))}
          <line x1={LABEL_W - 8} x2={LABEL_W - 8} y1={0} y2={height} stroke="var(--line)" />

          {/* causal flow between consecutive events */}
          {steps.slice(1).map((s, i) => {
            const prev = steps[i];
            const x1 = colX(i) + NODE_W / 2;
            const y1 = laneY(prev.producer);
            const x2 = colX(i + 1) - NODE_W / 2;
            const y2 = laneY(s.producer);
            const mx = (x1 + x2) / 2;
            return (
              <path
                key={s.eventId + '-flow'}
                d={`M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2 - 4},${y2}`}
                fill="none"
                stroke="var(--axis)"
                strokeWidth={1.5}
                markerEnd="url(#saga-arrow)"
              />
            );
          })}
          <defs>
            <marker id="saga-arrow" viewBox="0 0 8 8" refX={6} refY={4} markerWidth={7} markerHeight={7} orient="auto">
              <path d="M0,0 L8,4 L0,8 z" fill="var(--axis)" />
            </marker>
          </defs>

          {steps.map((s, i) => {
            const x = colX(i);
            const y = laneY(s.producer);
            const color = OUTCOME_COLOR[OUTCOME[s.eventType] ?? 'neutral'];
            const isSelected = selected?.eventId === s.eventId;
            return (
              <g key={s.eventId}>
                {s.consumers.map((c) => (
                  <g key={c.service}>
                    <line
                      x1={x}
                      x2={x}
                      y1={y + (laneY(c.service) > y ? NODE_H / 2 : -NODE_H / 2)}
                      y2={laneY(c.service)}
                      stroke="var(--ink-3)"
                      strokeDasharray="2 3"
                    />
                    <circle cx={x} cy={laneY(c.service)} r={4.5} fill="var(--ink-2)" stroke="var(--surface)" strokeWidth={2} />
                  </g>
                ))}
                <g
                  role="button"
                  tabIndex={0}
                  aria-label={`${shortType(s.eventType)} event`}
                  aria-pressed={isSelected}
                  className="cursor-pointer outline-none"
                  onClick={() => setSelectedId(s.eventId)}
                  onKeyDown={(e) => (e.key === 'Enter' || e.key === ' ') && setSelectedId(s.eventId)}
                >
                  <rect
                    x={x - NODE_W / 2}
                    y={y - NODE_H / 2}
                    width={NODE_W}
                    height={NODE_H}
                    rx={6}
                    fill={isSelected ? 'var(--surface-2)' : 'var(--surface)'}
                    stroke={color}
                    strokeWidth={isSelected ? 2.5 : 1.5}
                    strokeDasharray={s.state === 'PENDING' ? '4 3' : undefined}
                  />
                  <text x={x} y={y + 4} textAnchor="middle" fontSize={11.5} fontWeight={500} fill="var(--ink)">
                    {shortType(s.eventType)}
                  </text>
                </g>
              </g>
            );
          })}
        </svg>
      </div>
      {selected && <StepDetails step={selected} />}
    </div>
  );
}

function StepDetails({ step }: { step: SagaStep }) {
  const outcome = OUTCOME[step.eventType] ?? 'neutral';
  const tone = outcome === 'success' ? 'good' : outcome === 'failure' ? 'critical' : outcome === 'compensation' ? 'serious' : 'info';
  const rows: [string, React.ReactNode][] = [
    ['Topic', <Mono>{step.topic}</Mono>],
    ['Key', <Mono>{step.key}</Mono>],
    ['Partition', <Mono>{step.partition ?? '—'}</Mono>],
    ['Offset', <Mono>{step.offset ?? '—'}</Mono>],
    ['Published', step.state === 'PENDING' ? <Status tone="warning" label="In outbox" pulse /> : <span className="tabular">{fmtTime(step.publishedAt)}</span>],
    ['Producer', SERVICE_LABEL[step.producer]],
    ['Event ID', <Mono className="break-all">{step.eventId}</Mono>],
  ];
  return (
    <div className="rounded-md border border-line">
      <div className="flex items-center gap-2 border-b border-line px-3 py-2">
        <Status tone={tone} label={<span className="font-medium">{shortType(step.eventType)}</span>} />
      </div>
      <div className="grid gap-x-6 gap-y-1.5 p-3 text-[12.5px] sm:grid-cols-2">
        {rows.map(([k, v]) => (
          <div key={k} className="flex min-w-0 gap-2">
            <span className="w-20 shrink-0 text-ink-2">{k}</span>
            <span className="min-w-0">{v}</span>
          </div>
        ))}
      </div>
      <div className="border-t border-line px-3 py-2">
        <div className="mb-1 text-[11.5px] font-medium text-ink-2">Consumed by</div>
        {step.consumers.length === 0 ? (
          <span className="text-[12px] text-ink-3">Not consumed yet</span>
        ) : (
          <div className="flex flex-wrap gap-2">
            {step.consumers.map((c) => (
              <span key={c.service} className={cx('rounded border border-line px-2 py-0.5 text-[12px]')}>
                {SERVICE_LABEL[c.service]} <span className="text-ink-2 tabular">· {fmtTime(c.at)}</span>
              </span>
            ))}
          </div>
        )}
      </div>
    </div>
  );
}
