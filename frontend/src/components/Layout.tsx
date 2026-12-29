import { useEffect, useState, type ReactNode } from 'react';
import { Icon, type IconName } from './Icon';
import { Link } from './Link';
import { cx, Tip } from './ui';

export interface NavItem {
  path: string;
  label: string;
  icon: IconName;
}

export const NAV: { group: string; items: NavItem[] }[] = [
  {
    group: 'Operations',
    items: [
      { path: '/', label: 'Overview', icon: 'overview' },
      { path: '/orders', label: 'Orders', icon: 'orders' },
      { path: '/inventory', label: 'Inventory', icon: 'inventory' },
      { path: '/payments', label: 'Payments', icon: 'payments' },
    ],
  },
  {
    group: 'Infrastructure',
    items: [
      { path: '/kafka', label: 'Kafka Explorer', icon: 'kafka' },
      { path: '/dead-letters', label: 'Dead Letters', icon: 'deadletter' },
    ],
  },
  { group: 'Experiments', items: [{ path: '/lab', label: 'Failure Lab', icon: 'lab' }] },
];

const TOOLS = [
  { label: 'Grafana', port: 3000 },
  { label: 'Kafka UI', port: 8090 },
  { label: 'Prometheus', port: 9090 },
];

function useTheme(): [boolean, () => void] {
  const [dark, setDark] = useState(() => document.documentElement.classList.contains('dark'));
  useEffect(() => {
    document.documentElement.classList.toggle('dark', dark);
  }, [dark]);
  return [
    dark,
    () => {
      localStorage.setItem('theme', dark ? 'light' : 'dark');
      setDark(!dark);
    },
  ];
}

export function Layout({ path, children }: { path: string; children: ReactNode }) {
  const [collapsed, setCollapsed] = useState(() => localStorage.getItem('sidebar') === 'collapsed');
  const [mobileOpen, setMobileOpen] = useState(false);
  const [dark, toggleTheme] = useTheme();

  useEffect(() => localStorage.setItem('sidebar', collapsed ? 'collapsed' : 'expanded'), [collapsed]);
  useEffect(() => setMobileOpen(false), [path]);

  const active = (p: string) => (p === '/' ? path === '/' : path.startsWith(p));

  const sidebar = (narrow: boolean) => (
    <nav className="flex h-full flex-col" aria-label="Main">
      <div className={cx('flex h-12 items-center gap-2 px-3', narrow && 'justify-center px-0')}>
        <img src="/favicon.svg" alt="" className="size-5" />
        {!narrow && <span className="text-[13.5px] font-semibold tracking-tight">OrderStream</span>}
      </div>
      <div className="flex-1 space-y-4 overflow-y-auto px-2 pt-2">
        {NAV.map((section) => (
          <div key={section.group}>
            {narrow ? (
              <div className="mx-2 mb-1 border-t border-line" />
            ) : (
              <div className="px-2 pb-1 text-[11px] font-medium tracking-wide text-ink-3 uppercase">{section.group}</div>
            )}
            {section.items.map((item) => {
              const link = (
                <Link
                  key={item.path}
                  href={item.path}
                  aria-current={active(item.path) ? 'page' : undefined}
                  className={cx(
                    'flex h-8 items-center gap-2.5 rounded-md px-2 text-[13px] transition',
                    narrow && 'justify-center',
                    active(item.path) ? 'bg-surface-2 font-medium text-ink' : 'text-ink-2 hover:bg-surface-2 hover:text-ink',
                  )}
                >
                  <Icon name={item.icon} />
                  {!narrow && item.label}
                </Link>
              );
              return narrow ? (
                <Tip key={item.path} text={item.label}>
                  <div className="w-full">{link}</div>
                </Tip>
              ) : (
                link
              );
            })}
          </div>
        ))}
      </div>
      <div className="space-y-1 border-t border-line p-2">
        {!narrow && (
          <div className="flex flex-wrap gap-x-3 gap-y-1 px-2 pb-1">
            {TOOLS.map((t) => (
              <a
                key={t.label}
                href={`${location.protocol}//${location.hostname}:${t.port}`}
                target="_blank"
                rel="noreferrer"
                className="flex items-center gap-1 text-[11.5px] text-ink-3 hover:text-ink"
              >
                {t.label} <Icon name="external" size={11} />
              </a>
            ))}
          </div>
        )}
        <div className={cx('flex gap-1', narrow ? 'flex-col items-center' : 'items-center')}>
          <button
            type="button"
            onClick={toggleTheme}
            aria-label={dark ? 'Switch to light mode' : 'Switch to dark mode'}
            className="flex size-8 items-center justify-center rounded-md text-ink-2 hover:bg-surface-2 hover:text-ink"
          >
            <Icon name={dark ? 'sun' : 'moon'} />
          </button>
          <button
            type="button"
            onClick={() => setCollapsed(!collapsed)}
            aria-label={collapsed ? 'Expand sidebar' : 'Collapse sidebar'}
            className="hidden size-8 items-center justify-center rounded-md text-ink-2 hover:bg-surface-2 hover:text-ink md:flex"
          >
            <Icon name={collapsed ? 'chevronRight' : 'chevronLeft'} />
          </button>
        </div>
      </div>
    </nav>
  );

  return (
    <div className="flex h-full">
      <aside
        className={cx(
          'hidden shrink-0 border-r border-line bg-surface transition-[width] md:block',
          collapsed ? 'w-14' : 'w-52',
        )}
      >
        {sidebar(collapsed)}
      </aside>
      {mobileOpen && (
        <div className="fixed inset-0 z-40 md:hidden">
          <div className="absolute inset-0 bg-black/30" onClick={() => setMobileOpen(false)} />
          <aside className="relative h-full w-56 border-r border-line bg-surface">{sidebar(false)}</aside>
        </div>
      )}
      <div className="flex min-w-0 flex-1 flex-col">
        <div className="flex h-11 items-center border-b border-line bg-surface px-3 md:hidden">
          <button type="button" aria-label="Open navigation" onClick={() => setMobileOpen(true)} className="p-1 text-ink-2">
            <Icon name="menu" />
          </button>
          <span className="ml-2 font-semibold">OrderStream</span>
        </div>
        <main className="flex-1 overflow-y-auto">
          <div className="mx-auto max-w-[1400px] p-4 md:p-6">{children}</div>
        </main>
      </div>
    </div>
  );
}
