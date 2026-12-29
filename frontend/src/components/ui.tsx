import { createContext, useCallback, useContext, useEffect, useId, useRef, useState, type ReactNode } from 'react';
import { ApiError } from '../lib/api';
import { fmtAgo } from '../lib/format';
import { Icon, type IconName } from './Icon';

const cx = (...classes: (string | false | null | undefined)[]) => classes.filter(Boolean).join(' ');
export { cx };

/* ---------- buttons & inputs ---------- */

type ButtonVariant = 'primary' | 'secondary' | 'ghost' | 'danger';

export function Button({
  variant = 'secondary',
  icon,
  children,
  busy,
  className,
  ...props
}: React.ButtonHTMLAttributes<HTMLButtonElement> & { variant?: ButtonVariant; icon?: IconName; busy?: boolean }) {
  const styles: Record<ButtonVariant, string> = {
    primary: 'bg-accent text-white hover:brightness-110 border-transparent',
    secondary: 'bg-surface text-ink border-line hover:bg-surface-2',
    ghost: 'text-ink-2 border-transparent hover:bg-surface-2 hover:text-ink',
    danger: 'bg-critical text-white border-transparent hover:brightness-110',
  };
  return (
    <button
      type="button"
      {...props}
      disabled={props.disabled || busy}
      className={cx(
        'inline-flex h-7 items-center gap-1.5 rounded-md border px-2.5 text-[12.5px] font-medium whitespace-nowrap transition disabled:cursor-not-allowed disabled:opacity-50',
        styles[variant],
        className,
      )}
    >
      {busy ? <Spinner /> : icon && <Icon name={icon} size={14} />}
      {children}
    </button>
  );
}

export const inputClass =
  'h-7 rounded-md border border-line bg-surface px-2 text-[12.5px] text-ink placeholder:text-ink-3 focus:border-accent focus:outline-none';

/** A labelled form control. Use group for composite controls (radio groups), which a <label> must not wrap. */
export function Field({ label, children, hint, group }: { label: string; children: ReactNode; hint?: string; group?: boolean }) {
  const Tag = group ? 'div' : 'label';
  return (
    <Tag className="flex flex-col gap-1">
      <span className="flex items-center gap-1 text-[11.5px] font-medium text-ink-2">
        {label}
        {hint && <Hint text={hint} />}
      </span>
      {children}
    </Tag>
  );
}

export function Segmented<T extends string>({
  value,
  options,
  onChange,
  label,
}: {
  value: T;
  options: { value: T; label: ReactNode }[];
  onChange: (value: T) => void;
  label: string;
}) {
  return (
    <div role="radiogroup" aria-label={label} className="inline-flex rounded-md border border-line bg-surface p-0.5">
      {options.map((o) => (
        <button
          key={o.value}
          type="button"
          role="radio"
          aria-checked={value === o.value}
          onClick={() => onChange(o.value)}
          className={cx(
            'h-6 rounded px-2.5 text-[12px] font-medium transition',
            value === o.value ? 'bg-surface-2 text-ink shadow-sm' : 'text-ink-2 hover:text-ink',
          )}
        >
          {o.label}
        </button>
      ))}
    </div>
  );
}

export function Spinner({ className = '' }: { className?: string }) {
  return (
    <span
      className={cx('inline-block size-3 animate-spin rounded-full border-[1.5px] border-current border-t-transparent', className)}
      aria-hidden="true"
    />
  );
}

/* ---------- tooltip ---------- */

export function Hint({ text }: { text: string }) {
  return (
    <Tip text={text}>
      <span className="text-ink-3 hover:text-ink-2" tabIndex={0} aria-label={text}>
        <Icon name="info" size={13} />
      </span>
    </Tip>
  );
}

export function Tip({ text, children }: { text: ReactNode; children: ReactNode }) {
  const id = useId();
  return (
    <span className="group/tip relative inline-flex" aria-describedby={id}>
      {children}
      <span
        role="tooltip"
        id={id}
        className="pointer-events-none absolute bottom-full left-1/2 z-50 mb-1.5 hidden w-max max-w-64 -translate-x-1/2 rounded-md bg-ink px-2 py-1.5 text-[11.5px] leading-snug font-normal text-surface shadow-lg group-focus-within/tip:block group-hover/tip:block"
      >
        {text}
      </span>
    </span>
  );
}

/* ---------- status ---------- */

export type Tone = 'good' | 'warning' | 'serious' | 'critical' | 'neutral' | 'info';

const TONE_DOT: Record<Tone, string> = {
  good: 'bg-good',
  warning: 'bg-warning',
  serious: 'bg-serious',
  critical: 'bg-critical',
  neutral: 'bg-ink-3',
  info: 'bg-accent',
};

/** Status shown as a coloured dot plus a text label, never colour alone. */
export function Status({ tone, label, pulse }: { tone: Tone; label: ReactNode; pulse?: boolean }) {
  return (
    <span className="inline-flex items-center gap-1.5 whitespace-nowrap">
      <span className={cx('relative size-2 rounded-full', TONE_DOT[tone])}>
        {pulse && <span className={cx('absolute inset-0 animate-ping rounded-full opacity-60', TONE_DOT[tone])} />}
      </span>
      <span className="text-[12.5px]">{label}</span>
    </span>
  );
}

export const orderTone = (status: string): Tone =>
  status === 'CONFIRMED' || status === 'COMPLETED' ? 'good' : status === 'PENDING' ? 'warning' : status === 'RESERVED' ? 'info' : status === 'RELEASED' ? 'serious' : 'critical';

export function StatusText({ status }: { status: string }) {
  return <Status tone={orderTone(status)} label={status.charAt(0) + status.slice(1).toLowerCase()} pulse={status === 'PENDING'} />;
}

/* ---------- layout ---------- */

export function PageHeader({ title, children }: { title: string; children?: ReactNode }) {
  return (
    <div className="mb-4 flex min-h-8 flex-wrap items-center gap-2">
      <h1 className="mr-auto text-[15px] font-semibold">{title}</h1>
      {children}
    </div>
  );
}

export function Panel({
  title,
  actions,
  children,
  className,
  bodyClass = 'p-3',
  hint,
}: {
  title?: ReactNode;
  actions?: ReactNode;
  children: ReactNode;
  className?: string;
  bodyClass?: string;
  hint?: string;
}) {
  return (
    <section className={cx('min-w-0 rounded-lg border border-line bg-surface', className)}>
      {(title || actions) && (
        <header className="flex min-h-9 items-center gap-2 border-b border-line px-3 py-1.5">
          {title && <h2 className="text-[12.5px] font-semibold text-ink">{title}</h2>}
          {hint && <Hint text={hint} />}
          <div className="ml-auto flex items-center gap-2">{actions}</div>
        </header>
      )}
      <div className={bodyClass}>{children}</div>
    </section>
  );
}

export function Metric({ label, value, sub, hint }: { label: string; value: ReactNode; sub?: ReactNode; hint?: string }) {
  return (
    <div role="group" aria-label={label} className="min-w-0 px-4 py-3">
      <div className="flex items-center gap-1 text-[11.5px] text-ink-2">
        {label}
        {hint && <Hint text={hint} />}
      </div>
      <div data-metric-value className="mt-0.5 text-[22px] leading-7 font-semibold tracking-tight">{value}</div>
      {sub && <div className="mt-0.5 text-[11.5px] text-ink-2">{sub}</div>}
    </div>
  );
}

export function Tabs<T extends string>({
  value,
  onChange,
  tabs,
}: {
  value: T;
  onChange: (v: T) => void;
  tabs: { value: T; label: ReactNode }[];
}) {
  return (
    <div role="tablist" className="flex gap-4 border-b border-line">
      {tabs.map((t) => (
        <button
          key={t.value}
          role="tab"
          type="button"
          aria-selected={value === t.value}
          onClick={() => onChange(t.value)}
          className={cx(
            '-mb-px border-b-2 px-0.5 pb-2 text-[12.5px] font-medium transition',
            value === t.value ? 'border-accent text-ink' : 'border-transparent text-ink-2 hover:text-ink',
          )}
        >
          {t.label}
        </button>
      ))}
    </div>
  );
}

export function Updated({ at, error }: { at?: number; error?: unknown }) {
  const [, tick] = useState(0);
  useEffect(() => {
    const t = setInterval(() => tick((n) => n + 1), 5000);
    return () => clearInterval(t);
  }, []);
  if (error && at) {
    return (
      <Tip text={errorMessage(error)}>
        <span className="flex items-center gap-1 text-[11.5px] text-critical-ink">
          <Icon name="alert" size={12} /> Stale · {fmtAgo(at)}
        </span>
      </Tip>
    );
  }
  return at ? <span className="text-[11.5px] text-ink-3 tabular">Updated {fmtAgo(at)}</span> : null;
}

/* ---------- loading / empty / error ---------- */

export function errorMessage(error: unknown): string {
  if (error instanceof ApiError) {
    return error.unavailable ? 'Service unavailable' : `${error.status ?? ''} ${error.message}`.trim();
  }
  return error instanceof Error ? error.message : String(error);
}

/**
 * Renders loading, error/unavailable and empty states, or the children when there is data.
 * Data that loaded before a failed refresh is still shown (the Updated marker flags it).
 */
export function DataState<T>({
  poll,
  empty,
  isEmpty,
  children,
  compact,
}: {
  poll: { data: T | undefined; error: unknown; loading: boolean; reload: () => void };
  empty?: ReactNode;
  isEmpty?: (data: T) => boolean;
  children: (data: T) => ReactNode;
  compact?: boolean;
}) {
  const pad = compact ? 'py-6' : 'py-12';
  if (poll.data === undefined) {
    if (poll.error) {
      const unavailable = poll.error instanceof ApiError && poll.error.unavailable;
      return (
        <div className={cx('flex flex-col items-center gap-2 text-center', pad)} role="alert">
          <Status tone={unavailable ? 'serious' : 'critical'} label={unavailable ? 'Unavailable' : 'Error'} />
          <span className="max-w-md text-[12px] text-ink-2">{errorMessage(poll.error)}</span>
          <Button icon="refresh" variant="ghost" onClick={poll.reload}>
            Retry
          </Button>
        </div>
      );
    }
    return (
      <div className={cx('flex items-center justify-center gap-2 text-ink-3', pad)} aria-busy="true">
        <Spinner /> Loading
      </div>
    );
  }
  if (isEmpty?.(poll.data)) {
    return <div className={cx('text-center text-[12.5px] text-ink-3', pad)}>{empty ?? 'Nothing here yet'}</div>;
  }
  return <>{children(poll.data)}</>;
}

/* ---------- table ---------- */

export const th = 'px-3 py-2 text-left text-[11.5px] font-medium text-ink-2 whitespace-nowrap';
export const td = 'px-3 py-1.5 whitespace-nowrap';

export function Table({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <div className={cx('overflow-x-auto', className)}>
      <table className="w-full border-collapse text-[12.5px] [&_tbody_tr]:border-t [&_tbody_tr]:border-line">
        {children}
      </table>
    </div>
  );
}

export function Mono({ children, className }: { children: ReactNode; className?: string }) {
  return <span className={cx('font-mono text-[12px]', className)}>{children}</span>;
}

/* ---------- overlays ---------- */

function useEscape(open: boolean, onClose: () => void) {
  useEffect(() => {
    if (!open) return;
    const onKey = (e: KeyboardEvent) => e.key === 'Escape' && onClose();
    window.addEventListener('keydown', onKey);
    return () => window.removeEventListener('keydown', onKey);
  }, [open, onClose]);
}

export function Drawer({
  open,
  onClose,
  title,
  children,
  width = 'max-w-3xl',
}: {
  open: boolean;
  onClose: () => void;
  title: ReactNode;
  children: ReactNode;
  width?: string;
}) {
  useEscape(open, onClose);
  if (!open) return null;
  return (
    <div className="fixed inset-0 z-40 flex justify-end">
      <div className="absolute inset-0 bg-black/30" onClick={onClose} />
      <aside
        role="dialog"
        aria-modal="true"
        className={cx('relative flex h-full w-full flex-col border-l border-line bg-surface shadow-2xl', width)}
      >
        <header className="flex h-11 items-center gap-2 border-b border-line px-4">
          <div className="min-w-0 flex-1 truncate text-[13.5px] font-semibold">{title}</div>
          <Button variant="ghost" icon="x" onClick={onClose} aria-label="Close" />
        </header>
        <div className="flex-1 overflow-y-auto p-4">{children}</div>
      </aside>
    </div>
  );
}

export function Modal({
  open,
  onClose,
  title,
  children,
  footer,
  width = 'max-w-md',
}: {
  open: boolean;
  onClose: () => void;
  title: ReactNode;
  children: ReactNode;
  footer?: ReactNode;
  width?: string;
}) {
  useEscape(open, onClose);
  if (!open) return null;
  return (
    <div className="fixed inset-0 z-50 flex items-start justify-center overflow-y-auto p-4 pt-[12vh]">
      <div className="fixed inset-0 bg-black/40" onClick={onClose} />
      <div role="dialog" aria-modal="true" aria-label={typeof title === 'string' ? title : undefined} className={cx('relative w-full rounded-lg border border-line bg-surface shadow-2xl', width)}>
        <header className="flex h-11 items-center border-b border-line px-4">
          <h2 className="flex-1 text-[13.5px] font-semibold">{title}</h2>
          <Button variant="ghost" icon="x" onClick={onClose} aria-label="Close" />
        </header>
        <div className="p-4">{children}</div>
        {footer && <footer className="flex justify-end gap-2 border-t border-line px-4 py-3">{footer}</footer>}
      </div>
    </div>
  );
}

export function Confirm({
  open,
  title,
  body,
  confirmLabel,
  onConfirm,
  onClose,
}: {
  open: boolean;
  title: string;
  body: ReactNode;
  confirmLabel: string;
  onConfirm: () => Promise<unknown> | void;
  onClose: () => void;
}) {
  const [busy, setBusy] = useState(false);
  return (
    <Modal
      open={open}
      onClose={onClose}
      title={title}
      footer={
        <>
          <Button onClick={onClose}>Cancel</Button>
          <Button
            variant="primary"
            busy={busy}
            onClick={async () => {
              setBusy(true);
              try {
                await onConfirm();
                onClose();
              } finally {
                setBusy(false);
              }
            }}
          >
            {confirmLabel}
          </Button>
        </>
      }
    >
      <div className="text-[12.5px] text-ink-2">{body}</div>
    </Modal>
  );
}

/** Collapsed-by-default section for advanced controls. */
export function Disclosure({ summary, children, defaultOpen = false }: { summary: ReactNode; children: ReactNode; defaultOpen?: boolean }) {
  const [open, setOpen] = useState(defaultOpen);
  return (
    <div>
      <button
        type="button"
        aria-expanded={open}
        onClick={() => setOpen(!open)}
        className="flex items-center gap-1 text-[12px] font-medium text-ink-2 hover:text-ink"
      >
        <Icon name={open ? 'chevronDown' : 'chevronRight'} size={14} />
        {summary}
      </button>
      {open && <div className="mt-2">{children}</div>}
    </div>
  );
}

/* ---------- toasts ---------- */

interface Toast {
  id: number;
  tone: Tone;
  text: ReactNode;
}

const ToastContext = createContext<(tone: Tone, text: ReactNode) => void>(() => {});
export const useToast = () => useContext(ToastContext);

export function ToastProvider({ children }: { children: ReactNode }) {
  const [toasts, setToasts] = useState<Toast[]>([]);
  const next = useRef(0);
  const push = useCallback((tone: Tone, text: ReactNode) => {
    const id = next.current++;
    setToasts((t) => [...t, { id, tone, text }]);
    setTimeout(() => setToasts((t) => t.filter((x) => x.id !== id)), tone === 'critical' ? 8000 : 4500);
  }, []);
  return (
    <ToastContext.Provider value={push}>
      {children}
      <div className="fixed right-4 bottom-4 z-[60] flex w-80 flex-col gap-2" aria-live="polite">
        {toasts.map((t) => (
          <div key={t.id} className="rounded-md border border-line bg-surface px-3 py-2 text-[12.5px] shadow-lg">
            <Status tone={t.tone} label={t.text} />
          </div>
        ))}
      </div>
    </ToastContext.Provider>
  );
}

export function CopyButton({ text }: { text: string }) {
  const [done, setDone] = useState(false);
  return (
    <button
      type="button"
      aria-label="Copy"
      className="text-ink-3 hover:text-ink"
      onClick={() => {
        navigator.clipboard?.writeText(text);
        setDone(true);
        setTimeout(() => setDone(false), 1200);
      }}
    >
      <Icon name={done ? 'check' : 'copy'} size={13} />
    </button>
  );
}
