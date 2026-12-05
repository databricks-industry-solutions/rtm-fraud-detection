import { describe, expect, it } from 'vitest';
import { parseScores } from './scores';

describe('scorer response', () => {
  it('reads records, columnar and bare-probability predictions', () => {
    expect(parseScores({ predictions: [{ fraud_probability: 0.91, decision: 'DECLINE' }] }, 1))
      .toEqual([{ fraud_probability: 0.91, decision: 'DECLINE' }]);
    expect(parseScores({ predictions: { fraud_probability: [0.2, 0.6], decision: ['approve', 'step-up'] } }, 2))
      .toEqual([{ fraud_probability: 0.2, decision: 'APPROVE' }, { fraud_probability: 0.6, decision: 'STEP_UP' }]);
    expect(parseScores({ predictions: [0.4] }, 1)).toEqual([{ fraud_probability: 0.4, decision: null }]);
    expect(parseScores({ predictions: [{ fraud_probability: null, decision: 'MAYBE' }] }, 1)).toEqual([{ fraud_probability: null, decision: null }]);
  });

  it('rejects an unknown shape', () => {
    expect(() => parseScores({ foo: 1 }, 1)).toThrow(/unexpected shape/);
  });
});
