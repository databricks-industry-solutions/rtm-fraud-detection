import { describe, expect, it } from 'vitest';
import type { DiyJobState } from './api';
import { DIY_STARTING, diyStartingLine, elapsedText } from './diyReadiness';

const job = (over: Partial<DiyJobState>): DiyJobState => ({
  job_id: '1', phase: 'starting', active: true, life_cycle: 'RUNNING', run_id: 6, started_at: 1_000_000, ready_at: null, error: null, checked_at: 1, ...over,
});

describe('DIY starting line', () => {
  it('shows the starting text with the elapsed time since the run started', () => {
    expect(diyStartingLine(job({}), 1_000_000 + 134_000)).toBe(`${DIY_STARTING} · 2:14 elapsed`);
    expect(DIY_STARTING).toContain('usually 5-8 min');
  });

  it('is silent unless the job is starting', () => {
    expect(diyStartingLine(job({ phase: 'ready', ready_at: 1_000_500 }))).toBeNull();
    expect(diyStartingLine(job({ phase: 'off' }))).toBeNull();
    expect(diyStartingLine(null)).toBeNull();
  });

  it('formats short and long spans', () => {
    expect(elapsedText(7_000)).toBe('7s');
    expect(elapsedText(65_000)).toBe('1:05');
    expect(elapsedText(-5)).toBe('0s');
  });
});
