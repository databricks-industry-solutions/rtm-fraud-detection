import { useCallback, useEffect, useRef, useState } from 'react';
import { api, type Live } from '@/lib/api';

/**
 * Polls /api/live while the view is mounted. `epoch` guards Start/Stop: a poll already in flight carries the old
 * traffic state, so drop it.
 */
export function useLive(pollMs = 400) {
  const [live, setLive] = useState<Live | null>(null);
  const [error, setError] = useState('');
  const epoch = useRef(0);

  useEffect(() => {
    let stop = false;
    const tick = async () => {
      const sentIn = epoch.current;
      try {
        const d = await api.live();
        if (stop) return;
        if (sentIn !== epoch.current) {
          setTimeout(() => void tick(), 0);
          return;
        }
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
    epoch.current += 1;
    try {
      const traffic = running ? await api.trafficStop() : await api.trafficStart(eps, 600);
      epoch.current += 1;
      setLive((l) => (l ? { ...l, traffic } : l));
      return '';
    } catch (e) {
      epoch.current += 1;
      return String(e);
    }
  }, [live?.traffic.running]);

  return { live, setLive, error, toggleTraffic };
}
