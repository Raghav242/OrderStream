import { useEffect, useState } from 'react';

// Minimal history-API router: the dashboard has a handful of flat routes.

const listeners = new Set<() => void>();

export function navigate(to: string, replace = false) {
  if (to === location.pathname + location.search) return;
  if (replace) history.replaceState(null, '', to);
  else history.pushState(null, '', to);
  listeners.forEach((l) => l());
}

window.addEventListener('popstate', () => listeners.forEach((l) => l()));

export function useLocation() {
  const [loc, setLoc] = useState(() => ({ path: location.pathname, search: location.search }));
  useEffect(() => {
    const update = () => setLoc({ path: location.pathname, search: location.search });
    listeners.add(update);
    return () => void listeners.delete(update);
  }, []);
  return loc;
}

/** A query parameter bound to the URL, so views can be linked and survive reloads. */
export function useQueryParam(name: string): [string | null, (value: string | null) => void] {
  const { search } = useLocation();
  const value = new URLSearchParams(search).get(name);
  const set = (next: string | null) => {
    const params = new URLSearchParams(location.search);
    if (next == null || next === '') params.delete(name);
    else params.set(name, next);
    const qs = params.toString();
    navigate(location.pathname + (qs ? `?${qs}` : ''), true);
  };
  return [value, set];
}
