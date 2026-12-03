import { useMemo, useState } from 'react';
import { geoNaturalEarth1, geoPath } from 'd3-geo';
import { feature, mesh } from 'topojson-client';
import type { GeometryCollection, Topology } from 'topojson-specification';
import world from 'world-atlas/countries-110m.json';
import { Activity, Play, ShieldAlert, Square, Timer, Zap } from 'lucide-react';
import { DECISION_STYLE, money, ms, PAYMENT_LABEL, SCENARIO_LABEL, type Decided, type Decision, type MapView } from '@/lib/api';
import { COUNTRIES, countryName } from '@/lib/countries';
import { useLive } from '@/lib/useLive';
import { DiyNotice, Reasons } from '@/views/diyParts';

// Country corridor map. Arcs are the app's real payments from the last few seconds, origin_country -> dest_country,
// colored by the decision. Countries are shaded by flagged (STEP_UP + DECLINE) volume over the last 60 s. Domestic
// payments pulse inside their country. DIY-only mode draws the DIY job's decisions from Lakebase; with Feature Views
// the map draws the in-memory Feature Views decisions.

type MapRow = Pick<Decided, 'txn_id' | 'origin' | 'dest' | 'decision'>;
type FeedRow = Decided & { reasons?: string[] };

function isCountriesTopology(value: unknown): value is Topology<{ countries: GeometryCollection<{ name: string }> }> {
  if (!value || typeof value !== 'object') return false;
  const candidate = value as { type?: unknown; objects?: { countries?: unknown } };
  return candidate.type === 'Topology' && Boolean(candidate.objects?.countries);
}
const worldData: unknown = world;
if (!isCountriesTopology(worldData)) throw new Error('Invalid world-atlas topology');
const topo = worldData;
const ALL = feature(topo, topo.objects.countries);
const LAND = { ...ALL, features: ALL.features.filter((f) => f.id !== '010') }; // no Antarctica
const BORDERS = mesh(topo, topo.objects.countries, (a, b) => a !== b);

const W = 980, H = 470;
const PROJ = geoNaturalEarth1().fitExtent([[6, 6], [W - 6, H - 6]], LAND);
const PATH = geoPath(PROJ);
const SHAPES = LAND.features.map((f) => ({ id: String(f.id), name: f.properties?.name ?? '', d: PATH(f) ?? '' }));
const BORDER_D = PATH(BORDERS) ?? '';
const NUM_TO_ISO = Object.fromEntries(Object.entries(COUNTRIES).map(([iso, c]) => [c.num, iso]));

const point = (iso: string): [number, number] | null => {
  const c = COUNTRIES[iso];
  return c ? PROJ(c.at) : null;
};

/** Stable small offset per payment so a pulse does not jump between renders. */
function jitter(id: string): [number, number] {
  let h = 0;
  for (let i = 0; i < id.length; i++) h = (h * 31 + id.charCodeAt(i)) | 0;
  return [((h & 0xff) / 255 - 0.5) * 18, (((h >> 8) & 0xff) / 255 - 0.5) * 12];
}

/** Screen-space arc: a quadratic curve bowed to the left of the direction of travel. */
function arc(a: [number, number], b: [number, number]): string {
  const [x0, y0] = a, [x1, y1] = b;
  const dx = x1 - x0, dy = y1 - y0;
  const len = Math.hypot(dx, dy) || 1;
  const bow = Math.min(120, len * 0.28);
  const cx = (x0 + x1) / 2 + (dy / len) * bow, cy = (y0 + y1) / 2 - (dx / len) * bow;
  return `M${x0.toFixed(1)},${y0.toFixed(1)} Q${cx.toFixed(1)},${cy.toFixed(1)} ${x1.toFixed(1)},${y1.toFixed(1)}`;
}

/** Heat color for a country's flagged share of the map's max: warm canvas -> Databricks red. */
function heat(t: number): string {
  const lerp = (a: number, b: number) => Math.round(a + (b - a) * t);
  const [r0, g0, b0] = [255, 226, 219], [r1, g1, b1] = [255, 54, 33];
  return `rgb(${lerp(r0, r1)},${lerp(g0, g1)},${lerp(b0, b1)})`;
}

function WorldMap({ view }: { view: MapView<MapRow> | undefined }) {
  const countries = view?.countries_60s ?? {};
  const maxFlagged = Math.max(1, ...Object.values(countries).map((c) => c.flagged));
  const maxTotal = Math.max(1, ...Object.values(countries).map((c) => c.total));
  const recent = view?.recent ?? [];
  // Every cross-border payment draws an arc; domestic ones pulse (all flagged ones, a sample of approvals).
  const cross = recent.filter((d) => d.origin !== d.dest);
  const domestic = recent.filter((d) => d.origin === d.dest);
  const pulses = [...domestic.filter((d) => d.decision !== 'APPROVE'), ...domestic.filter((d) => d.decision === 'APPROVE').slice(-40)];
  const labels = Object.entries(countries).filter(([, c]) => c.flagged > 0).sort((a, b) => b[1].flagged - a[1].flagged).slice(0, 5);
  const color = (d: { decision: Decision | null }) => (d.decision ? DECISION_STYLE[d.decision].color : '#94a3b8');

  return (
    <svg viewBox={`0 0 ${W} ${H}`} className="w-full" role="img" aria-label="Payment corridor map">
      <rect x={0} y={0} width={W} height={H} fill="#eaf0f5" />
      {SHAPES.map((s) => {
        const iso = NUM_TO_ISO[s.id];
        const c = iso ? countries[iso] : undefined;
        const fill = c?.flagged ? heat(Math.sqrt(c.flagged / maxFlagged)) : c?.total ? '#dbe6f0' : '#ffffff';
        return (
          <path key={s.id} d={s.d} fill={fill} stroke="none" style={{ transition: 'fill .6s' }}>
            <title>{c ? `${s.name}: ${c.total} payments, ${c.flagged} flagged (last 60 s)` : s.name}</title>
          </path>
        );
      })}
      <path d={BORDER_D} fill="none" stroke="rgba(11,46,79,0.18)" strokeWidth={0.6} />
      {Object.entries(countries).map(([iso, c]) => {
        const p = point(iso);
        if (!p) return null;
        return (
          <circle key={iso} cx={p[0]} cy={p[1]} r={2.5 + 6 * Math.sqrt(c.total / maxTotal)}
            fill={c.flagged ? 'rgba(255,54,33,0.85)' : 'rgba(11,46,79,0.55)'} stroke="#fff" strokeWidth={1.2} />
        );
      })}
      {cross.map((d) => {
        const a = point(d.origin), b = point(d.dest);
        if (!a || !b) return null;
        const flagged = d.decision === 'STEP_UP' || d.decision === 'DECLINE';
        return (
          <path key={d.txn_id} className="fc-arc" d={arc(a, b)} pathLength={1} fill="none" stroke={color(d)}
            strokeWidth={flagged ? 2.4 : 1.3} strokeLinecap="round" />
        );
      })}
      {pulses.map((d) => {
        const p = point(d.origin);
        if (!p) return null;
        const [dx, dy] = jitter(d.txn_id);
        const flagged = d.decision !== 'APPROVE';
        return <circle key={d.txn_id} className="fc-ring" cx={p[0] + dx} cy={p[1] + dy} r={flagged ? 7 : 4} fill="none" stroke={color(d)} strokeWidth={flagged ? 2.2 : 1.4} />;
      })}
      {labels.map(([iso, c]) => {
        const p = point(iso);
        if (!p) return null;
        return (
          <g key={`l-${iso}`} className="fc-tag">
            <rect x={p[0] + 9} y={p[1] - 10} width={iso.length * 8 + 34} height={18} rx={9} fill="#0b2e4f" opacity={0.9} />
            <text x={p[0] + 17} y={p[1] + 3} fontSize={11} fontWeight={700} fill="#fff">{iso} · {c.flagged}</text>
          </g>
        );
      })}
    </svg>
  );
}

function Stat({ icon, label, value, sub, xr }: { icon: React.ReactNode; label: string; value: string; sub?: string; xr?: string }) {
  return (
    <div className="xr rounded-2xl border border-[var(--bank-line)] bg-white p-4 shadow-sm">
      {xr && <span className="xr-label">{xr}</span>}
      <div className="flex items-center gap-2 text-[11px] font-semibold uppercase tracking-wide text-neutral-400">{icon}{label}</div>
      <div className="tabular mt-1 text-[26px] font-semibold tracking-tight">{value}</div>
      {sub && <div className="text-[11.5px] text-neutral-500">{sub}</div>}
    </div>
  );
}

const Badge = ({ d }: { d: Decided }) => d.decision
  ? <span className="rounded-md px-1.5 py-0.5 text-[10.5px] font-bold" style={{ background: DECISION_STYLE[d.decision].bg, color: DECISION_STYLE[d.decision].fg }}>{DECISION_STYLE[d.decision].label}</span>
  : <span className="rounded-md bg-neutral-100 px-1.5 py-0.5 text-[10.5px] font-bold text-neutral-500">Not scored</span>;

/** Why Start is disabled, per pipeline phase (the same gate as the Live stream tab). */
function pipelineNote(phase: string, failed: string[], diy: boolean): string {
  if (failed.length) return `Pipeline failed: ${failed.join(', ')}. See the Live stream tab.`;
  if (phase === 'starting') return diy ? 'DIY job starting.' : 'Pipelines starting. Start unlocks when test events land in under 1 s.';
  if (phase === 'stopping') return diy ? 'DIY job stopping' : 'Pipelines stopping';
  if (phase === 'checking') return 'Checking the pipelines...';
  return diy ? 'Warm up the DIY job on the Live stream tab first' : 'Warm up the pipelines on the Live stream tab first';
}

export function FraudMapView() {
  const { live, error, toggleTraffic } = useLive(400);
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState('');
  const [eps, setEps] = useState(25);
  // DIY-only: the map, feed and counters come from the DIY decisions. Feature Views on: the in-memory FV decisions.
  const diyMode = live?.mode !== 'diy+fv';
  const s = live?.stats;
  const ds = live?.diy.stats;
  const view: MapView<MapRow> | undefined = live ? (diyMode ? live.diy.view : live) : undefined;
  const phase = live?.pipelines.phase ?? 'checking';
  const ready = phase === 'ready' || phase === 'unknown';
  const running = !!live?.traffic.running;
  const feed = useMemo<FeedRow[]>(() => (diyMode ? live?.diy.view.feed ?? [] : live?.feed ?? []).slice(0, 14), [live, diyMode]);
  const d120 = diyMode ? ds?.decisions_120s : s?.decisions_120s;

  const toggle = async () => {
    setBusy(true);
    setActionError(await toggleTraffic(eps));
    setBusy(false);
  };

  return (
    <div className="fc-live mx-auto w-full max-w-7xl px-6 py-7">
      <div className="mb-5 flex flex-wrap items-end justify-between gap-4">
        <div>
          <div className="text-[11px] font-semibold uppercase tracking-[0.2em] text-[var(--red)]">
            {diyMode ? 'Fraud map · DIY decisions from Lakebase' : 'Fraud map · simulated Lakeshore Bank payments'}
          </div>
          <h1 className="text-[24px] font-semibold tracking-tight">Where payment fraud is coming from, right now</h1>
          <p className="mt-1 max-w-3xl text-[13px] leading-[1.55] text-neutral-500">
            {diyMode ? (
              <>Each arc is one payment from the customer&apos;s country to the destination country. A Spark Real-Time Mode job scores
              every payment in-stream and writes the decision, with its reasons, to Lakebase; this map reads those decisions back.
              Countries turn red with flagged volume (step-up and decline) over the last 60 seconds.</>
            ) : (
              <>Each arc is one payment from the customer&apos;s country to the destination country, scored by the real-time
              fraud model before it is written to Kafka. Countries turn red with flagged volume (step-up and decline) over the
              last 60 seconds. Card testing bursts, account takeover transfers and amount spikes are mixed into everyday spend.</>
            )}
          </p>
        </div>
        <div className="flex flex-col items-end gap-1.5">
          <div className="flex items-center gap-2">
            <select value={eps} onChange={(e) => setEps(Number(e.target.value))} disabled={running}
              className="rounded-xl border border-[var(--bank-line)] bg-white px-3 py-2 text-[13px]" aria-label="Payments per second">
              {[10, 25, 50, 100].map((v) => <option key={v} value={v}>{v} payments/s</option>)}
            </select>
            <button onClick={() => void toggle()} disabled={busy || !live || (!running && !ready)}
              className="flex items-center gap-2 rounded-xl px-4 py-2 text-[13px] font-semibold shadow-sm disabled:opacity-50"
              style={running ? { background: 'var(--navy)', color: 'white' } : { background: 'var(--red)', color: 'white' }}>
              {running ? <><Square size={14} /> Stop traffic</> : <><Play size={14} /> Start live traffic</>}
            </button>
          </div>
          <div className="text-[11.5px] text-neutral-500">
            {running ? `${live?.traffic.eps ?? eps} payments/s · ${live?.traffic.ends_in_s ?? 0}s left`
              : ready ? (diyMode ? 'DIY job running' : 'Pipelines ready') : pipelineNote(phase, live?.pipelines.failed ?? [], diyMode)}
          </div>
        </div>
      </div>

      {diyMode && <DiyNotice diy={live?.diy} />}
      {(actionError || error || live?.traffic.error || (!diyMode && s?.score_error)) && (
        <div className="mb-4 rounded-xl border border-red-200 bg-red-50 px-4 py-2.5 text-[12.5px] text-red-700">
          {actionError || error || live?.traffic.error || `Scorer: ${s?.score_error}`}
        </div>
      )}

      <div className="mb-3 grid grid-cols-2 gap-3 md:grid-cols-4">
        {diyMode ? (
          <>
            <Stat icon={<Activity size={13} />} label="Payments produced, 60 s" value={(s?.produced_60s ?? 0).toLocaleString()}
              sub={running ? `${(s?.produced_per_s ?? 0).toFixed(1)} per second` : 'traffic stopped'} xr="App -> Kafka" />
            <Stat icon={<ShieldAlert size={13} />} label="Flagged, last 2 min" value={String((d120?.STEP_UP ?? 0) + (d120?.DECLINE ?? 0))}
              sub={`${d120?.STEP_UP ?? 0} step-up · ${d120?.DECLINE ?? 0} decline · of ${d120?.total ?? 0}`} xr="DIY job: fraud_probability + decision" />
            <Stat icon={<Zap size={13} />} label="Decision latency p95" value={ms(ds?.latency_p95)}
              sub={`Spark in-stream · p50 ${ms(ds?.latency_p50)}`} xr="Spark Real-Time Mode" />
            <Stat icon={<Timer size={13} />} label="Produce -> visible p95" value={ms(ds?.visible_p95)}
              sub={ds?.visible_n ? `Kafka -> Spark -> Lakebase · ${ds.visible_n} matched` : 'start traffic to measure'} xr="DIY Lakebase" />
          </>
        ) : (
          <>
            <Stat icon={<Activity size={13} />} label="Payments, last 60 s" value={(s?.payments_60s ?? 0).toLocaleString()}
              sub={running ? `${(s?.payments_per_s ?? 0).toFixed(1)} per second` : 'traffic stopped'} xr="App -> scorer -> Kafka" />
            <Stat icon={<ShieldAlert size={13} />} label="Flagged, last 2 min" value={String((d120?.STEP_UP ?? 0) + (d120?.DECLINE ?? 0))}
              sub={`${d120?.STEP_UP ?? 0} step-up · ${d120?.DECLINE ?? 0} decline · of ${d120?.total ?? 0}`} xr="fraud_probability + decision" />
            <Stat icon={<Zap size={13} />} label="Scorer p95" value={ms(s?.scorer_p95)} sub={`route-optimized · p50 ${ms(s?.scorer_p50)}`} xr="Model Serving, data plane" />
            <Stat icon={<Timer size={13} />} label="Event -> servable p95" value={ms(s?.served_p95)}
              sub={s?.served_n ? `Kafka -> RTM -> Lakebase -> Feature Serving · ${s.served_n} probes` : 'start traffic to measure'} xr="RTM Feature Views" />
          </>
        )}
      </div>

      <div className="grid grid-cols-1 items-start gap-3 lg:grid-cols-[1fr_330px]">
        <div className="xr overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
          <span className="xr-label">{diyMode ? 'Kafka -> Spark Real-Time Mode -> Lakebase decisions' : 'Kafka -> RTM Feature Views -> Lakebase fraudfv -> scorer'}</span>
          <WorldMap view={view} />
          <div className="legend flex flex-wrap items-center gap-4 border-t border-[var(--bank-line)] px-4 py-2.5">
            {(['APPROVE', 'STEP_UP', 'DECLINE'] as const).map((k) => (
              <span key={k}><i style={{ background: DECISION_STYLE[k].color }} />{DECISION_STYLE[k].label}</span>
            ))}
            <span className="ml-auto flex items-center gap-2">
              Flagged volume, last 60 s
              <b className="inline-block h-2 w-24 rounded" style={{ background: `linear-gradient(90deg, ${heat(0)}, ${heat(1)})` }} />
            </span>
          </div>
        </div>

        <div className="flex flex-col gap-3">
          <div className="xr overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
            <span className="xr-label">top corridors by flagged, 60 s</span>
            <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">Top risky corridors</div>
            {(view?.top_corridors ?? []).slice(0, 6).map((c) => (
              <div key={`${c.origin}>${c.dest}`} className="flex items-center justify-between border-b border-[var(--bank-line)] px-4 py-1.5 text-[12px]">
                <span className="font-semibold" title={`${countryName(c.origin)} -> ${countryName(c.dest)}`}>{c.origin} -&gt; {c.dest}</span>
                <span className="tabular text-neutral-500">
                  <b className="text-[var(--red)]">{c.flagged}</b> / {c.total} flagged · {money(c.amount)}
                </span>
              </div>
            ))}
            {!view?.top_corridors.length && <div className="px-4 py-5 text-center text-[12px] text-neutral-400">No flagged corridors in the last 60 s.</div>}
          </div>

          <div className="xr overflow-hidden rounded-2xl border border-[var(--bank-line)] bg-white shadow-sm">
            <span className="xr-label">{diyMode ? 'DIY decision job' : 'fraud-scorer-realtime'}</span>
            <div className="border-b border-[var(--bank-line)] px-4 py-2.5 text-[12px] font-semibold uppercase tracking-wide text-neutral-400">Live decisions</div>
            <div className="max-h-[262px] overflow-auto">
              {feed.map((d) => (
                <div key={d.txn_id} className="border-b border-[var(--bank-line)] px-4 py-1.5 text-[12px]">
                  <div className="flex items-center justify-between">
                    <span className="tabular font-semibold">{money(d.amount)} <span className="font-normal text-neutral-500">{d.origin} -&gt; {d.dest}</span></span>
                    <Badge d={d} />
                  </div>
                  <div className="flex items-center justify-between text-[11px] text-neutral-500">
                    <span className="min-w-0">
                      {PAYMENT_LABEL[d.payment_type] ?? d.payment_type}{d.p !== null ? ` · P(fraud) ${(d.p * 100).toFixed(1)}%` : ''}
                      {d.scenario && d.scenario !== 'legit' && <span className="ml-1 text-neutral-400">· {SCENARIO_LABEL[d.scenario]}</span>}
                    </span>
                    <span className="tabular whitespace-nowrap">{ms(d.score_ms)}</span>
                  </div>
                  {diyMode && d.reasons?.length ? <div className="truncate text-[11px] text-neutral-400"><Reasons reasons={d.reasons} /></div> : null}
                </div>
              ))}
              {!feed.length && <div className="px-4 py-10 text-center text-[12.5px] text-neutral-400">{diyMode ? 'Start live traffic to see DIY decisions.' : 'Start live traffic to see payments scored.'}</div>}
            </div>
          </div>
        </div>
      </div>
    </div>
  );
}
