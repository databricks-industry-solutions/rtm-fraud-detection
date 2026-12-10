import { useState } from 'react';
import { LoaderCircle, Send } from 'lucide-react';
import { api, DECISION_STYLE, money, ms, PAYMENT_LABEL, TRY_PROFILES, type TryProfile, type TryResult } from '@/lib/api';
import { diySignals } from '@/lib/featureSignals';
import { Reasons } from '@/views/diyParts';

// Try a payment: pick a customer profile, publish it to Kafka like live traffic, and wait for the DIY job's decision
// (with its reasons and the state it scored) to land in Lakebase.

const SHORT: Record<string, string> = { 'Fraud reports 90d': 'Fraud 90d', 'New destination': 'New dest', 'Amount vs 30d': 'Amount vs 30d' };

export function TryPanel({ ready }: { ready: boolean }) {
  const [busy, setBusy] = useState<TryProfile | null>(null);
  const [result, setResult] = useState<TryResult | null>(null);
  const [error, setError] = useState('');

  const send = async (profile: TryProfile) => {
    setBusy(profile);
    setError('');
    try {
      setResult(await api.tryPayment(profile));
    } catch (e) {
      setError(String(e));
    }
    setBusy(null);
  };

  const last = result?.payments[result.payments.length - 1];
  const dec = last?.decision ?? null;
  const EMPTY = { txn_count_5m: null, amount_sum_10m: null, amount_z: null, is_new_dest: null, rule_score: null, dest: '', origin: '' };
  const signals = diySignals(dec ?? EMPTY);
  const profile = TRY_PROFILES.find((p) => p.id === result?.profile);
  const pct = (v: number | null | undefined) => (v === null || v === undefined ? '—' : `${(v * 100).toFixed(1)}%`);
  const status = profile
    ? <>{profile.label} · <span className="font-mono">{result?.customer_id}</span> · {profile.hint}</>
    : ready ? 'Pick a profile to send a payment.' : 'Warm up the DIY job first.';

  return (
    <div className="xr flex flex-col overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
      <span className="xr-label">POST /api/try · Kafka · Real-Time Mode · Lakebase</span>
      <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
        Try a payment <span className="font-normal normal-case tracking-normal">· send one as a type of customer and see the job&apos;s decision</span>
      </div>
      <div className="flex flex-wrap items-center gap-2 border-b border-[var(--bank-line)] px-4 py-3">
        {TRY_PROFILES.map((p) => (
          <button key={p.id} className="btn ghost" disabled={!ready || busy !== null} title={p.hint} onClick={() => void send(p.id)}>
            {busy === p.id ? <LoaderCircle size={14} className="animate-spin" /> : <Send size={14} />} {p.label}
          </button>
        ))}
      </div>
      {/* Same layout empty, with one payment, or with a burst: fixed list height, fixed tiles. */}
      <div className="grid grid-cols-1 gap-4 px-4 py-3 md:grid-cols-[1fr_1.2fr]">
        <div className="flex min-w-0 flex-col">
          <div className="truncate text-[12px] text-neutral-500">{status}</div>
          <div className="mt-2 flex h-9 items-center gap-3 whitespace-nowrap">
            {dec?.decision
              ? <span className="rounded-md px-2 py-1 text-[13px] font-bold" style={{ background: DECISION_STYLE[dec.decision].bg, color: DECISION_STYLE[dec.decision].fg }}>{DECISION_STYLE[dec.decision].label}</span>
              : <span className="rounded-md bg-neutral-100 px-2 py-1 text-[13px] font-bold text-neutral-400">{result ? 'Waiting' : 'Decision'}</span>}
            <span className="text-[22px] font-semibold tabular">{pct(dec?.p)}</span>
            <span className="truncate text-[12px] text-neutral-500">P(fraud) · event to Lakebase {ms(dec?.visible_ms)}</span>
          </div>
          <div className="h-[18px] truncate text-[12px] text-neutral-500">
            {error ? <span className="text-[#b42318]">{error}</span> : dec ? <Reasons reasons={dec.reasons} max={3} /> : result ? 'No decision in Lakebase yet. Is the DIY job running?' : ''}
          </div>
          <div className="mt-2 h-[156px] overflow-auto border-t border-[var(--bank-line)]">
            <table className="w-full table-fixed whitespace-nowrap text-[12px]">
              <colgroup><col className="w-7" /><col /><col className="w-[64px]" /><col className="w-[50px]" /><col className="w-[64px]" /></colgroup>
              <tbody className="tabular">
                {(result?.payments ?? []).map((p, i) => (
                  <tr key={p.txn_id} title={PAYMENT_LABEL[p.payment_type] ?? p.payment_type} className="h-[26px] border-b border-[var(--bank-line)]">
                    <td className="text-neutral-400">{result && result.payments.length > 1 ? `#${i + 1}` : ''}</td>
                    <td className="pr-2">{p.origin} -&gt; {p.dest}</td>
                    <td className="pr-2 text-right">{money(p.amount)}</td>
                    <td className="pr-2 text-right">{pct(p.decision?.p)}</td>
                    <td className="whitespace-nowrap text-right">
                      {p.decision?.decision && <span className="rounded px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[p.decision.decision].bg, color: DECISION_STYLE[p.decision.decision].fg }}>{DECISION_STYLE[p.decision.decision].label}</span>}
                    </td>
                  </tr>
                ))}
                {!result && <tr className="h-[26px]"><td colSpan={5} className="text-neutral-400">No payment sent yet.</td></tr>}
              </tbody>
            </table>
          </div>
        </div>
        <div className="flex min-w-0 flex-col">
          <div className="truncate text-[11px] font-semibold uppercase tracking-wide text-neutral-400">
            State the job scored{result && result.payments.length > 1 ? ' · last charge' : ''}
          </div>
          <div className="mt-2 grid grid-cols-2 gap-2 lg:grid-cols-3">
            {signals.map((s) => (
              <div key={s.key} className={`h-[52px] rounded-lg border border-[var(--bank-line)] px-2.5 py-1.5 ${s.level === 'high' ? 'bg-[#fde8e6]' : s.level === 'warn' ? 'bg-[#fff4e0]' : ''}`}>
                <div className="truncate text-[10.5px] uppercase tracking-wide text-neutral-400" title={s.label}>{SHORT[s.label] ?? s.label}</div>
                <div className={`truncate text-[14px] tabular ${s.level === 'high' ? 'font-semibold text-[#b42318]' : s.level === 'warn' ? 'text-[#9a5b00]' : dec ? '' : 'text-neutral-300'}`}>{s.value}</div>
              </div>
            ))}
          </div>
          <div className="mt-auto pt-2 text-[11px] text-neutral-400">
            {result ? `Round trip ${ms(result.total_ms)}.` : 'Each payment goes to Kafka and is decided by the job, like live traffic.'} Flagged ones appear in the table below.
          </div>
        </div>
      </div>
    </div>
  );
}
