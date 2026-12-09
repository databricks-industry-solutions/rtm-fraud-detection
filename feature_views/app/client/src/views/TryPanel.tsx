import { useState } from 'react';
import { LoaderCircle, Send } from 'lucide-react';
import { api, DECISION_STYLE, money, ms, PAYMENT_LABEL, TRY_PROFILES, type TryProfile, type TryResult } from '@/lib/api';
import { fvSignals } from '@/lib/featureSignals';

// Try a payment: pick a customer profile, send it through the same path as live traffic (features -> scorer -> Kafka)
// and see the decision come back with the features the scorer looked up.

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
  const signals = last ? fvSignals({ amount: last.amount, origin: last.origin, dest: last.dest, features: last.features ?? undefined }) : null;
  const profile = TRY_PROFILES.find((p) => p.id === result?.profile);

  return (
    <div className="xr overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
      <span className="xr-label">POST /api/try · scorer · Kafka</span>
      <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
        Try a payment <span className="font-normal normal-case tracking-normal">· send one as a type of customer and see the scorer&apos;s answer</span>
      </div>
      <div className="flex flex-wrap gap-2 px-4 py-3">
        {TRY_PROFILES.map((p) => (
          <button key={p.id} className="btn ghost" disabled={!ready || busy !== null} title={p.hint} onClick={() => void send(p.id)}>
            {busy === p.id ? <LoaderCircle size={14} className="animate-spin" /> : <Send size={14} />} {p.label}
          </button>
        ))}
        {!ready && <span className="self-center text-[12px] text-neutral-400">Warm up the pipelines first.</span>}
      </div>
      {error && <div className="px-4 pb-3 text-[12px] text-[#b42318]">{error}</div>}
      {result && last && (
        <div className="grid grid-cols-1 gap-3 border-t border-[var(--bank-line)] px-4 py-3 2xl:grid-cols-[1fr_1.3fr]">
          <div>
            <div className="text-[12px] text-neutral-500">
              {profile?.label} · <span className="font-mono">{result.customer_id}</span> · {profile?.hint}
            </div>
            <div className="mt-2 flex items-baseline gap-3">
              {last.decision && (
                <span className="rounded-md px-2 py-1 text-[13px] font-bold" style={{ background: DECISION_STYLE[last.decision].bg, color: DECISION_STYLE[last.decision].fg }}>
                  {DECISION_STYLE[last.decision].label}
                </span>
              )}
              <span className="text-[22px] font-semibold tabular">{last.p !== null ? `${(last.p * 100).toFixed(1)}%` : '-'}</span>
              <span className="text-[12px] text-neutral-500">P(fraud) · scorer {ms(last.score_ms)}</span>
            </div>
            {last.error && <div className="mt-1 text-[12px] text-[#b42318]">{last.error}</div>}
            <table className="mt-3 w-full whitespace-nowrap text-[12px]">
              <tbody className="tabular">
                {result.payments.map((p, i) => (
                  <tr key={p.txn_id} className="border-t border-[var(--bank-line)]">
                    <td className="py-1 pr-2 text-neutral-400">{result.payments.length > 1 ? `#${i + 1}` : ''}</td>
                    <td className="py-1 pr-2">{PAYMENT_LABEL[p.payment_type] ?? p.payment_type}</td>
                    <td className="py-1 pr-2">{p.origin} -&gt; {p.dest}</td>
                    <td className="py-1 pr-2 text-right">{money(p.amount)}</td>
                    <td className="py-1 pr-2 text-right">{p.p !== null ? `${(p.p * 100).toFixed(1)}%` : '-'}</td>
                    <td className="py-1 text-right">
                      {p.decision && <span className="rounded px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[p.decision].bg, color: DECISION_STYLE[p.decision].fg }}>{DECISION_STYLE[p.decision].label}</span>}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div>
            <div className="text-[11px] font-semibold uppercase tracking-wide text-neutral-400">Features the scorer looked up{result.payments.length > 1 ? ' (last charge)' : ''}</div>
            {signals ? (
              <div className="mt-2 grid grid-cols-2 gap-2 sm:grid-cols-3">
                {signals.map((s) => (
                  <div key={s.key} className={`rounded-lg border border-[var(--bank-line)] px-2.5 py-1.5 ${s.level === 'high' ? 'bg-[#fde8e6]' : s.level === 'warn' ? 'bg-[#fff4e0]' : ''}`}>
                    <div className="text-[10.5px] uppercase tracking-wide text-neutral-400">{s.label}</div>
                    <div className={`text-[14px] tabular ${s.level === 'high' ? 'font-semibold text-[#b42318]' : s.level === 'warn' ? 'text-[#9a5b00]' : ''}`}>{s.value}</div>
                  </div>
                ))}
              </div>
            ) : (
              <div className="mt-2 text-[12px] text-neutral-400">Features not available for this payment.</div>
            )}
            <div className="mt-2 text-[11px] text-neutral-400">Sent in {ms(result.total_ms)} end to end. It is in the flagged table below if it was flagged.</div>
          </div>
        </div>
      )}
    </div>
  );
}
