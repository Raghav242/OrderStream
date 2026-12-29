import type { ReactNode } from 'react';
import type { ServiceName } from '../lib/api';

/** Fixed categorical slot per service (colour follows the entity, never its rank). */
export const SERVICE_COLOR: Record<ServiceName, string> = {
  order: 'var(--s1)',
  inventory: 'var(--s2)',
  payment: 'var(--s3)',
  notification: 'var(--s4)',
};

export const SERVICE_LABEL: Record<ServiceName, string> = {
  order: 'Order',
  inventory: 'Inventory',
  payment: 'Payment',
  notification: 'Notification',
};

export const axisProps = {
  stroke: 'var(--axis)',
  tick: { fill: 'var(--ink-2)', fontSize: 11 },
  tickLine: false,
  axisLine: { stroke: 'var(--axis)' },
} as const;

export const gridProps = { stroke: 'var(--line)', strokeDasharray: '0', vertical: false } as const;

interface TooltipRow {
  name?: string | number;
  value?: number | string | (number | string)[];
  color?: string;
  dataKey?: string | number;
}

/** Recharts tooltip content in the dashboard's style; values stay in text ink. */
export function ChartTooltip({
  active,
  payload,
  label,
  labelFormat,
  valueFormat,
}: {
  active?: boolean;
  payload?: TooltipRow[];
  label?: string | number;
  labelFormat?: (label: string | number) => ReactNode;
  valueFormat?: (value: number) => ReactNode;
}) {
  if (!active || !payload?.length) return null;
  return (
    <div className="rounded-md border border-line bg-surface px-2.5 py-2 text-[12px] shadow-lg">
      {label != null && <div className="mb-1 font-medium text-ink">{labelFormat ? labelFormat(label) : label}</div>}
      {payload.map((row) => (
        <div key={String(row.dataKey ?? row.name)} className="flex items-center gap-2 text-ink-2">
          <span className="size-2 rounded-sm" style={{ background: row.color }} />
          <span className="flex-1">{row.name}</span>
          <span className="font-medium text-ink tabular">
            {typeof row.value === 'number' && valueFormat ? valueFormat(row.value) : String(row.value)}
          </span>
        </div>
      ))}
    </div>
  );
}

export function Legend({ items }: { items: { label: string; color: string }[] }) {
  return (
    <div className="flex flex-wrap gap-x-3 gap-y-1">
      {items.map((i) => (
        <span key={i.label} className="flex items-center gap-1.5 text-[11.5px] text-ink-2">
          <span className="h-0.5 w-3 rounded" style={{ background: i.color }} />
          {i.label}
        </span>
      ))}
    </div>
  );
}

/** Thin horizontal meter (e.g. lag, stock); no colour meaning beyond magnitude. */
export function Meter({ value, max, tone = 'var(--s1)' }: { value: number; max: number; tone?: string }) {
  const pct = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return (
    <div className="h-1.5 w-full rounded-full bg-surface-2">
      <div className="h-full rounded-full" style={{ width: `${pct}%`, background: tone, minWidth: value > 0 ? 3 : 0 }} />
    </div>
  );
}
