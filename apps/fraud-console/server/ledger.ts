// ---------------------------------------------------------------------------
// Produced-payment ledger: txn_id -> produced_at, the Kafka ack time on this app's clock. stream.ts records every
// payment it writes to Kafka. diy.ts matches a DIY decision back to its payment by txn_id, so the app can report
// "produce -> visible in Lakebase" without trusting clocks on two machines. Bounded: 10 minutes, or 200k payments.
// ---------------------------------------------------------------------------

const KEEP_MS = 10 * 60_000;
const MAX_ENTRIES = 200_000;

interface Entry { id: string; at: number }
const log: Entry[] = []; // oldest first
const index = new Map<string, number>();

function prune(now: number) {
  const cut = now - KEEP_MS;
  let i = 0;
  while (i < log.length && log[i].at < cut) {
    index.delete(log[i].id);
    i += 1;
  }
  if (i) log.splice(0, i);
  while (log.length > MAX_ENTRIES) index.delete(log.shift()!.id);
}

/** Record payments written to Kafka at `at` (the ack time). Probe and warm events are not recorded. */
export function recordProduced(txnIds: string[], at = Date.now()): void {
  for (const id of txnIds) {
    log.push({ id, at });
    index.set(id, at);
  }
  prune(at);
}

/** Kafka ack time of a payment this app produced, or undefined. */
export const producedAt = (txnId: string): number | undefined => index.get(txnId);

/** Payments produced at or after `from`. */
export function producedSince(from: number): number {
  let n = 0;
  for (let i = log.length - 1; i >= 0 && log[i].at >= from; i -= 1) n += 1;
  return n;
}

export function resetLedger(): void {
  log.length = 0;
  index.clear();
}
