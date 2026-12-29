import { useCallback, useEffect, useRef, useState } from 'react';

export interface Poll<T> {
  data: T | undefined;
  error: unknown;
  loading: boolean;
  updatedAt: number | undefined;
  reload: () => void;
}

/**
 * Calls `load` now and every `intervalMs` while the tab is visible. Keeps the last good
 * data when a refresh fails, so a brief outage shows an error marker instead of blanking
 * the view. `deps` restart polling (for example when a filter changes).
 */
export function usePoll<T>(load: () => Promise<T>, intervalMs: number, deps: unknown[] = []): Poll<T> {
  const [state, setState] = useState<{ data?: T; error?: unknown; loading: boolean; updatedAt?: number }>({
    loading: true,
  });
  const loadRef = useRef(load);
  loadRef.current = load;
  const generation = useRef(0);

  const run = useCallback(async () => {
    const current = generation.current;
    try {
      const data = await loadRef.current();
      if (current === generation.current) setState({ data, error: undefined, loading: false, updatedAt: Date.now() });
    } catch (error) {
      if (current === generation.current) setState((prev) => ({ ...prev, error, loading: false }));
    }
  }, []);

  useEffect(() => {
    generation.current++;
    setState((prev) => ({ data: deps.length ? undefined : prev.data, loading: true }));
    run();
    if (intervalMs <= 0) return;
    const timer = setInterval(() => {
      if (document.visibilityState === 'visible') run();
    }, intervalMs);
    const onVisible = () => document.visibilityState === 'visible' && run();
    document.addEventListener('visibilitychange', onVisible);
    return () => {
      clearInterval(timer);
      document.removeEventListener('visibilitychange', onVisible);
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [intervalMs, run, ...deps]);

  return { ...state, reload: run } as Poll<T>;
}
