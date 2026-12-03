import { useCallback, useEffect, useRef, useState } from 'react';
import { api, type Live } from '@/lib/api';

/**
 * Polls /api/live while the view is mounted. Freshness points are collected with the server's cursor, so a slow
 * poll never drops one. `epoch` guards Start/Stop: a poll already in flight carries the old traffic state, so drop it.
 */
export function useLive(pollMs = 400) {
  const [live, setLive] = useState<Live | null>(null);
  const [error, setError] = useState('');
  const points = useRef(new Map<string, { t: number; v: number }>());
  const cursor = useRef(0);
  const epoch = useRef(0);

  useEffect(() => {
    let stop = false;
    const tick = async () => {
      const sentIn = epoch.current;
      try {
        const d = await api.live(cursor.current);
        if (stop) return;
        if (sentIn !== epoch.current) {
          setTimeout(() => void tick(), 0);
          return;
        }
        cursor.current = d.cursor;
        for (const p of d.fresh_points ?? []) points.current.set(p.id, { t: p.t, v: p.v });
        for (const [k, p] of points.current) if (p.t < Date.now() - 65_000) points.current.delete(k);
        setLive(d);
        setError('');
      } catch (e) {
        if (!stop) setError(String(e));
      }
      if (!stop) setTimeout(() => void tick(), pollMs);
    };
    void tick();
    return () => {
      stop = true;
    };
  }, [pollMs]);

  /** Start or stop live traffic; returns an error message or ''. */
  const toggleTraffic = useCallback(async (eps: number) => {
    const running = live?.traffic.running;
    if (!running) points.current.clear();
    epoch.current += 1;
    try {
      const traffic = running ? await api.trafficStop() : await api.trafficStart(eps, 600);
      epoch.current += 1;
      setLive((l) => (l ? { ...l, traffic, last_run: running ? l.last_run : null } : l));
      return '';
    } catch (e) {
      epoch.current += 1;
      return String(e);
    }
  }, [live?.traffic.running]);

  return { live, setLive, error, points, toggleTraffic };
}
