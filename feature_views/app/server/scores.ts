// Parse the fraud scorer's response. The model returns fraud_probability (double) and decision
// (APPROVE | STEP_UP | DECLINE) per row; MLflow serves that as records, or columnar for some flavors.
import type { Decision, Score } from './stream.js';

const num = (v: unknown) => (v === null || v === undefined || v === '' || Number.isNaN(Number(v)) ? null : Number(v));
const DECISIONS = new Set<Decision>(['APPROVE', 'STEP_UP', 'DECLINE']);
const asDecision = (v: unknown): Decision | null => {
  const s = (typeof v === 'string' ? v : '').toUpperCase().replace(/[\s-]/g, '_');
  return DECISIONS.has(s as Decision) ? (s as Decision) : null;
};

/** Model output: fraud_probability + decision per row. Accepts records or columnar predictions. */
export function parseScores(json: Record<string, unknown>, n: number): Score[] {
  const preds = json.predictions ?? json.outputs;
  if (Array.isArray(preds)) {
    return preds.slice(0, n).map((p) => (p !== null && typeof p === 'object'
      ? { fraud_probability: num((p as Record<string, unknown>).fraud_probability), decision: asDecision((p as Record<string, unknown>).decision) }
      : { fraud_probability: num(p), decision: null }));
  }
  if (preds && typeof preds === 'object') {
    const cols = preds as Record<string, unknown>;
    const prob = Array.isArray(cols.fraud_probability) ? cols.fraud_probability : [];
    const dec = Array.isArray(cols.decision) ? cols.decision : [];
    return Array.from({ length: n }, (_, i) => ({ fraud_probability: num(prob[i]), decision: asDecision(dec[i]) }));
  }
  throw new Error(`scorer returned an unexpected shape: ${JSON.stringify(json).slice(0, 200)}`);
}

