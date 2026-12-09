import { useState } from 'react';
import { LoaderCircle, Send } from 'lucide-react';
import { api, DECISION_STYLE, money, ms, PAYMENT_LABEL, TRY_PROFILES, type TryProfile, type TryResult } from '@/lib/api';
import { diySignals } from '@/lib/featureSignals';
import { Reasons } from '@/views/diyParts';

// Try a payment: pick a customer profile, publish it to Kafka like live traffic, and wait for the DIY job's decision
// (with its reasons and the state it scored) to land in Lakebase.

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
  const signals = dec ? diySignals(dec) : null;
  const profile = TRY_PROFILES.find((p) => p.id === result?.profile);

  return (
    <div className="xr overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
      <span className="xr-label">POST /api/try · Kafka · Real-Time Mode · Lakebase</span>
      <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">
        Try a payment <span className="font-normal normal-case tracking-normal">· send one as a type of customer and see the job&apos;s decision</span>
      </div>
      <div className="flex flex-wrap gap-2 px-4 py-3">
        {TRY_PROFILES.map((p) => (
          <button key={p.id} className="btn ghost" disabled={!ready || busy !== null} title={p.hint} onClick={() => void send(p.id)}>
            {busy === p.id ? <LoaderCircle size={14} className="animate-spin" /> : <Send size={14} />} {p.label}
          </button>
        ))}
        {!ready && <span className="self-center text-[12px] text-neutral-400">Warm up the DIY job first.</span>}
      </div>
      {error && <div className="px-4 pb-3 text-[12px] text-[#b42318]">{error}</div>}
      {result && last && (
        <div className="grid grid-cols-1 gap-3 border-t border-[var(--bank-line)] px-4 py-3 2xl:grid-cols-[1fr_1.3fr]">
          <div>
            <div className="text-[12px] text-neutral-500">
              {profile?.label} · <span className="font-mono">{result.customer_id}</span> · {profile?.hint}
            </div>
            {dec ? (
              <>
                <div className="mt-2 flex items-baseline gap-3">
                  {dec.decision && (
                    <span className="rounded-md px-2 py-1 text-[13px] font-bold" style={{ background: DECISION_STYLE[dec.decision].bg, color: DECISION_STYLE[dec.decision].fg }}>
                      {DECISION_STYLE[dec.decision].label}
                    </span>
                  )}
                  <span className="text-[22px] font-semibold tabular">{dec.p !== null ? `${(dec.p * 100).toFixed(1)}%` : '-'}</span>
                  <span className="text-[12px] text-neutral-500">P(fraud) · event to Lakebase {ms(dec.visible_ms)}</span>
                </div>
                <div className="mt-1 text-[12px] text-neutral-500"><Reasons reasons={dec.reasons} max={4} /></div>
              </>
            ) : (
              <div className="mt-2 text-[12px] text-neutral-400">No decision in Lakebase yet. Is the DIY job running?</div>
            )}
            <table className="mt-3 w-full whitespace-nowrap text-[12px]">
              <tbody className="tabular">
                {result.payments.map((p, i) => (
                  <tr key={p.txn_id} className="border-t border-[var(--bank-line)]">
                    <td className="py-1 pr-2 text-neutral-400">{result.payments.length > 1 ? `#${i + 1}` : ''}</td>
                    <td className="py-1 pr-2">{PAYMENT_LABEL[p.payment_type] ?? p.payment_type}</td>
                    <td className="py-1 pr-2">{p.origin} -&gt; {p.dest}</td>
                    <td className="py-1 pr-2 text-right">{money(p.amount)}</td>
                    <td className="py-1 pr-2 text-right">{p.decision?.p != null ? `${(p.decision.p * 100).toFixed(1)}%` : '-'}</td>
                    <td className="py-1 text-right">
                      {p.decision?.decision && <span className="rounded px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[p.decision.decision].bg, color: DECISION_STYLE[p.decision.decision].fg }}>{DECISION_STYLE[p.decision.decision].label}</span>}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          <div>
            <div className="text-[11px] font-semibold uppercase tracking-wide text-neutral-400">State the job scored{result.payments.length > 1 ? ' (last charge)' : ''}</div>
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
              <div className="mt-2 text-[12px] text-neutral-400">Waiting for the decision.</div>
            )}
            <div className="mt-2 text-[11px] text-neutral-400">Round trip {ms(result.total_ms)}. It is in the flagged table below if it was flagged.</div>
          </div>
        </div>
      )}
    </div>
  );
}
