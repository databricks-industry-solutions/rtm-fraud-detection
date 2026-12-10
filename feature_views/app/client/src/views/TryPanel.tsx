import { useState } from 'react';
import { LoaderCircle, Send } from 'lucide-react';
import { api, DECISION_STYLE, money, ms, PAYMENT_LABEL, TRY_PROFILES, type TryProfile, type TryResult } from '@/lib/api';
import { fvSignals } from '@/lib/featureSignals';

// Try a payment: pick a customer profile, send it through the same path as live traffic (features -> scorer -> Kafka)
// and see the decision come back with the features the scorer looked up.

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
  const signals = fvSignals({ amount: last?.amount ?? 0, origin: last?.origin ?? '', dest: last?.dest ?? '', features: last?.features ?? {} });
  const profile = TRY_PROFILES.find((p) => p.id === result?.profile);
  const pct = (v: number | null | undefined) => (v === null || v === undefined ? '—' : `${(v * 100).toFixed(1)}%`);

  return (
    <div className="xr flex flex-col overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm lg:flex-1">
      <span className="xr-label">POST /api/try · scorer · Kafka</span>
      <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
        Try a payment <span className="font-normal normal-case tracking-normal">· send one as a type of customer and see the scorer&apos;s answer</span>
      </div>
      <div className="flex flex-wrap items-center gap-2 border-b border-[var(--bank-line)] px-4 py-3">
        {TRY_PROFILES.map((p) => (
          <button key={p.id} className="btn ghost" disabled={!ready || busy !== null} title={p.hint} onClick={() => void send(p.id)}>
            {busy === p.id ? <LoaderCircle size={14} className="animate-spin" /> : <Send size={14} />} {p.label}
          </button>
        ))}
      </div>
      {/* Same layout empty, with one payment, or with a burst: fixed list height, fixed tiles. */}
      <div className="grid flex-1 grid-cols-1 gap-4 px-4 py-3 md:grid-cols-[1fr_1.2fr]">
        <div className="flex min-w-0 flex-col">
          <div className="truncate text-[12px] text-neutral-500" title={profile ? `${profile.label} · ${result?.customer_id} · ${profile.hint}` : undefined}>
            {profile ? <>{profile.label} · <span className="font-mono">{result?.customer_id}</span> · {profile.hint}</> : ready ? 'Pick a profile to send a payment.' : 'Warm up the pipelines first.'}
          </div>
          <div className="mt-2 flex h-9 items-center gap-3 whitespace-nowrap">
            {last?.decision
              ? <span className="rounded-md px-2 py-1 text-[13px] font-bold" style={{ background: DECISION_STYLE[last.decision].bg, color: DECISION_STYLE[last.decision].fg }}>{DECISION_STYLE[last.decision].label}</span>
              : <span className="rounded-md bg-neutral-100 px-2 py-1 text-[13px] font-bold text-neutral-400">Decision</span>}
            <span className="text-[22px] font-semibold tabular">{pct(last?.p)}</span>
            <span className="truncate text-[12px] text-neutral-500">P(fraud) · scorer {ms(last?.score_ms)}</span>
          </div>
          {(error || last?.error) && <div className="mt-1 truncate text-[12px] text-[#b42318]" title={error || last?.error}>{error || last?.error}</div>}
          <div className="mt-2 h-[156px] overflow-auto border-t border-[var(--bank-line)]">
            <table className="w-full table-fixed whitespace-nowrap text-[12px]">
              <colgroup><col className="w-7" /><col /><col className="w-[64px]" /><col className="w-[50px]" /><col className="w-[64px]" /></colgroup>
              <tbody className="tabular">
                {(result?.payments ?? []).map((p, i) => (
                  <tr key={p.txn_id} title={PAYMENT_LABEL[p.payment_type] ?? p.payment_type} className="h-[26px] border-b border-[var(--bank-line)]">
                    <td className="text-neutral-400">{result && result.payments.length > 1 ? `#${i + 1}` : ''}</td>
                    <td className="pr-2">{p.origin} -&gt; {p.dest}</td>
                    <td className="pr-2 text-right">{money(p.amount)}</td>
                    <td className="pr-2 text-right">{pct(p.p)}</td>
                    <td className="whitespace-nowrap text-right">
                      {p.decision && <span className="rounded px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[p.decision].bg, color: DECISION_STYLE[p.decision].fg }}>{DECISION_STYLE[p.decision].label}</span>}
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
            Features the scorer looked up{result && result.payments.length > 1 ? ' · last charge' : ''}
          </div>
          <div className="mt-2 grid grid-cols-2 gap-2 lg:grid-cols-3">
            {(signals ?? []).map((s) => {
              const v = last ? s.value : '—';
              const lv = last ? s.level : null;
              return (
                <div key={s.key} className={`h-[52px] rounded-lg border border-[var(--bank-line)] px-2.5 py-1.5 ${lv === 'high' ? 'bg-[#fde8e6]' : lv === 'warn' ? 'bg-[#fff4e0]' : ''}`}>
                  <div className="truncate text-[10.5px] uppercase tracking-wide text-neutral-400" title={s.label}>{SHORT[s.label] ?? s.label}</div>
                  <div className={`truncate text-[14px] tabular ${lv === 'high' ? 'font-semibold text-[#b42318]' : lv === 'warn' ? 'text-[#9a5b00]' : last ? '' : 'text-neutral-300'}`}>{v}</div>
                </div>
              );
            })}
          </div>
          <div className="mt-auto pt-2 text-[11px] text-neutral-400">
            {result ? `Sent in ${ms(result.total_ms)} end to end.` : 'Each payment is scored, then published, like live traffic.'} Flagged ones appear in the table below.
          </div>
        </div>
      </div>
    </div>
  );
}
