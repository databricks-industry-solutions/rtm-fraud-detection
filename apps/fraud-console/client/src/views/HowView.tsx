import { useCallback, useEffect, useLayoutEffect, useRef, useState } from 'react';
import { useOutletContext } from 'react-router';
import type { ShellContext } from '@/App';
import { SNIPPETS, workspaceUrl } from '@/lib/code';

interface Step {
  t: string;
  b: string;
}

// The code for each step is real: lib/code.ts cuts it from the accelerator's files by marker (see SNIPPETS).
const STEPS: Step[] = [
  { t: '1 · Batch Feature Views', b: 'Batch features read the Delta transactions and fraud_reports tables with sliding windows: payment count and average amount over 90 days, distinct destination countries over 30 days, and confirmed fraud reports over 90 days (keyed on reported_at, so labels never leak). Each is one Feature(...) definition that training and serving share, materialized to the Lakebase online store fraudfv.' },
  { t: '2 · Streaming Feature Views', b: 'The app writes each payment to the Kafka topic fins-payment-events, keyed by customer_id. Stream ingestion registers the topic as payment_events_stream and lands it in the Lakehouse for history and training. Real-Time Mode keeps Rolling windows (count 5 min, amount 10 min) and Sawtooth windows (30-day average, standard deviation and count, backfilled from payment_events_history) and writes them straight to the same online store.' },
  { t: '3 · Train out-of-time', b: 'create_training_set joins every batch and streaming feature as of each payment\'s event_time, so the model never sees the future. The split is out-of-time by event_time; candidates are tuned on dollar loss and the winner is logged with fe.log_model, feature lineage and pinned pip_requirements, then registered in Unity Catalog as @Challenger.' },
  { t: '4 · Score each payment', b: 'Before a payment is written to Kafka, the app sends only customer_id, amount, payment_type, origin_country and dest_country. The route-optimized scorer looks up the customer\'s batch and streaming features in Lakebase through the FeatureSpec, computes the CustomUDF features (amount_deviation, has_amount_history, is_cross_border) on demand, and returns fraud_probability and a decision: APPROVE, STEP_UP or DECLINE.' },
  { t: '5 · Measure it live', b: 'The Live stream tab measures the serving path as it runs: scorer and Feature Serving p95, and freshness per event from the online table\'s own commit times. Champion and Challenger gates run at training time (notebook 05).' },
];

type BoxId = 'stream' | 'lhdata' | 'ingest' | 'rtm' | 'lakebase' | 'spec' | 'lakehouse' | 'scorer' | 'train' | 'monitor' | 'app';

interface BoxDef {
  id: BoxId;
  s: number[];
  b: string;
  span: string;
  cls?: string;
}

const LEFT: BoxDef[] = [
  { id: 'stream', s: [2, 5], b: 'Kafka', span: 'fins-payment-events · key customer_id', cls: 'src' },
  { id: 'lhdata', s: [1, 5], b: 'Delta tables', span: 'transactions · fraud_reports · customers', cls: 'src' },
];
const FS_ROW: BoxDef[] = [
  { id: 'ingest', s: [2, 5], b: 'Stream ingestion', span: 'payment_events_stream' },
  { id: 'rtm', s: [2, 5], b: 'Real-Time Mode', span: 'Rolling 5m / 10m · Sawtooth 30d' },
  { id: 'lakebase', s: [1, 2, 4, 5], b: 'Lakebase', span: 'online store fraudfv' },
  { id: 'spec', s: [4, 5], b: 'FeatureSpec', span: '+ CustomUDF amount_deviation' },
];
const LAKEHOUSE: BoxDef = {
  id: 'lakehouse',
  s: [1, 2, 3, 5],
  b: 'Lakehouse',
  span: 'Batch Feature Views on Delta · payment history and backfills · point-in-time training sets',
  cls: 'wide',
};
const RIGHT: BoxDef[] = [
  { id: 'scorer', s: [4, 5], b: 'Route-optimized scorer', span: 'fraud-scorer-realtime · Model Serving', cls: 'dst' },
  { id: 'train', s: [3, 5], b: 'Training', span: 'out-of-time split · Unity Catalog model', cls: 'dst' },
];
const BOTTOM: BoxDef[] = [
  { id: 'monitor', s: [5], b: 'Live metrics', span: 'scorer p95 · Feature Serving p95 · freshness', cls: 'dst' },
  { id: 'app', s: [4, 5], b: 'Fraud console decision', span: 'APPROVE · STEP_UP · DECLINE', cls: 'dst' },
];

// Clicking a box shows the code that builds it.
const BOX_CODE: Record<BoxId, string> = {
  stream: 'app_produce', lhdata: 'data_model', ingest: 'stream', rtm: 'streaming_features', lakebase: 'materialize',
  spec: 'feature_spec', lakehouse: 'batch_features', scorer: 'endpoints', train: 'training_set', monitor: 'app_score', app: 'app_score',
};

// Red = streaming features, dark = batch features. Only the current step's links are drawn.
interface EdgeDef {
  f: BoxId;
  t: BoxId;
  steps: number[];
  kind: 'stream' | 'batch';
  route?: 'up' | 'elbow' | 'side' | 'left';
  label?: string;
  both?: boolean;
  dashed?: boolean;
}
const EDGES: EdgeDef[] = [
  { f: 'lhdata', t: 'lakehouse', steps: [1, 5], kind: 'batch' },
  { f: 'lakehouse', t: 'lakebase', steps: [1, 5], kind: 'batch', route: 'up' },
  { f: 'stream', t: 'ingest', steps: [2, 5], kind: 'stream' },
  { f: 'ingest', t: 'rtm', steps: [2, 5], kind: 'stream' },
  { f: 'rtm', t: 'lakebase', steps: [2, 5], kind: 'stream' },
  { f: 'stream', t: 'lakehouse', steps: [2, 5], kind: 'stream', route: 'elbow', dashed: true },
  { f: 'lakehouse', t: 'train', steps: [3, 5], kind: 'batch', label: 'create_training_set', both: true },
  { f: 'lakebase', t: 'spec', steps: [4, 5], kind: 'stream' },
  { f: 'spec', t: 'scorer', steps: [4, 5], kind: 'stream' },
  { f: 'scorer', t: 'app', steps: [4, 5], kind: 'stream', route: 'side' },
  { f: 'app', t: 'monitor', steps: [5], kind: 'batch', route: 'left', label: 'inference log' },
];

interface Flow {
  key: string;
  d: string;
  kind: 'stream' | 'batch';
  dashed?: boolean;
  both?: boolean;
  begin: string;
  label?: { text: string; x: number; y: number; anchor?: 'start' | 'middle' | 'end' };
}

export function HowView() {
  const { config } = useOutletContext<ShellContext>();
  const [step, setStep] = useState(0);
  const [snipId, setSnipId] = useState(SNIPPETS[0].id);
  const [playing, setPlaying] = useState(false);
  const [flows, setFlows] = useState<Flow[]>([]);
  const archRef = useRef<HTMLDivElement>(null);
  const boxRefs = useRef<Partial<Record<BoxId, HTMLDivElement | null>>>({});

  const st = step + 1;
  const ends = new Set(EDGES.filter((e) => e.steps.includes(st)).flatMap((e) => [e.f, e.t]));
  const s = STEPS[step];
  const stepCode = SNIPPETS.filter((x) => x.step === step);
  // A step change (buttons, auto-play) falls back to the step's first excerpt; a box click picks its own.
  const code = stepCode.find((x) => x.id === snipId) ?? stepCode[0];
  const codeUrl = workspaceUrl(config, code.file);
  const showCode = (id: BoxId) => {
    const target = SNIPPETS.find((x) => x.id === BOX_CODE[id]);
    if (!target) return;
    setPlaying(false);
    setStep(target.step);
    setSnipId(target.id);
  };

  useEffect(() => {
    if (!playing) return;
    const id = setInterval(() => setStep((x) => (x + 1) % STEPS.length), 5000);
    return () => clearInterval(id);
  }, [playing]);

  const drawFlow = useCallback(() => {
    const arch = archRef.current;
    if (!arch) return;
    const A = arch.getBoundingClientRect();
    if (A.width === 0) return;
    const R = (id: BoxId) => {
      const el = boxRefs.current[id];
      const r = el ? el.getBoundingClientRect() : new DOMRect();
      return {
        l: r.left - A.left, r: r.right - A.left, t: r.top - A.top, b: r.bottom - A.top,
        cx: (r.left + r.right) / 2 - A.left, cy: (r.top + r.bottom) / 2 - A.top,
      };
    };
    const out: Flow[] = [];
    EDGES.filter((e) => e.steps.includes(step + 1)).forEach((e, i) => {
      const a = R(e.f);
      const b = R(e.t);
      let d: string;
      let label: Flow['label'];
      if (e.route === 'up') {
        // batch materialization: straight up into the online store
        d = `M${b.cx},${a.t} V${b.b}`;
      } else if (e.route === 'elbow') {
        // the stream also lands in the Lakehouse (history, backfills, training)
        const x = a.r + 26;
        const y = b.t + 22;
        d = `M${a.r},${a.cy + 10} H${x} V${y} H${b.l}`;
      } else if (e.route === 'side') {
        // scorer -> decision: down the outside of the right column, past the Training box
        const x = Math.max(a.r, b.r) + 16;
        d = `M${a.r},${a.cy} H${x} V${b.cy} H${b.r}`;
        if (e.label) label = { text: e.label, x: x - 4, y: (a.cy + b.cy) / 2, anchor: 'end' };
      } else if (e.route === 'left') {
        // same row, right to left
        const y = (Math.max(a.t, b.t) + Math.min(a.b, b.b)) / 2;
        d = `M${a.l},${y} H${b.r}`;
        if (e.label) label = { text: e.label, x: (a.l + b.r) / 2, y: y - 8 };
      } else {
        // same row: one straight horizontal line
        const y = (Math.max(a.t, b.t) + Math.min(a.b, b.b)) / 2;
        d = `M${a.r},${y} H${b.l}`;
        if (e.label) label = { text: e.label, x: (a.r + b.l) / 2, y: y - 8 };
      }
      out.push({ key: `${e.f}-${e.t}`, d, kind: e.kind, dashed: e.dashed, both: e.both, begin: `${(-i * 0.3).toFixed(2)}s`, label });
    });
    setFlows(out);
  }, [step]);

  useLayoutEffect(() => {
    drawFlow();
  }, [drawFlow]);

  useEffect(() => {
    const arch = archRef.current;
    if (!arch) return;
    const ro = new ResizeObserver(() => drawFlow());
    ro.observe(arch);
    window.addEventListener('resize', drawFlow);
    return () => {
      ro.disconnect();
      window.removeEventListener('resize', drawFlow);
    };
  }, [drawFlow]);

  const box = (x: BoxDef) => (
    <div
      key={x.id}
      ref={(el) => {
        boxRefs.current[x.id] = el;
      }}
      className={`box${x.cls ? ` ${x.cls}` : ''}${x.s.includes(st) || ends.has(x.id) ? ' hot' : ''}${BOX_CODE[x.id] === code.id ? ' sel' : ''}`}
      role="button"
      tabIndex={0}
      title="Show the code"
      onClick={() => showCode(x.id)}
      onKeyDown={(e) => {
        if (e.key === 'Enter' || e.key === ' ') showCode(x.id);
      }}
    >
      <b>{x.b}</b>
      <span>{x.span}</span>
    </div>
  );

   return (
    <section>
      <div className="wrap">
        <div className="dash-h">
          <div>
            <h1>How it works</h1>
            <p>Click through one payment, end to end. Each step highlights what runs where; click any box to see the code that builds it.</p>
            <p className="mt-1 max-w-3xl text-[12.5px] text-neutral-500">
              Default track (DIY): a Spark Real-Time Mode job decides each payment in-stream and writes the decision, with its
              reasons, to Lakebase. {config && !config.fv_enabled
                ? 'The Feature Views steps below are an optional add-on (FV_ENABLED=true), not running in this deployment.'
                : 'With the Feature Views add-on on (FV_ENABLED=true), the steps below run alongside the DIY job.'}
            </p>
          </div>
          <div style={{ display: 'flex', gap: 6 }}>
            <button className="btn ghost" onClick={() => setPlaying((p) => !p)}>
              {playing ? 'Pause' : 'Auto-play'}
            </button>
            <button className="btn ghost" onClick={() => setStep((x) => (x + STEPS.length - 1) % STEPS.length)}>
              Back
            </button>
            <button className="btn primary" onClick={() => setStep((x) => (x + 1) % STEPS.length)}>
              Next step
            </button>
          </div>
        </div>
        <div className="steps">
          {STEPS.map((x, i) => (
            <button key={x.t} className={i === step ? 'on' : ''} onClick={() => setStep(i)}>
              {x.t}
            </button>
          ))}
        </div>
        <div className="arch" ref={archRef}>
          <div className="fsgrid">
            <div className="col-l">
              {LEFT.map(box)}
            </div>
            <div className="fs">
              <div className="fs-h">
                <b>Databricks Feature Store</b>
                <span>Define a feature once, use it everywhere</span>
                <code>feature = Feature(...)</code>
              </div>
              <div className="fs-row">
                {FS_ROW.map((x) => (
                  box(x)
                ))}
              </div>
              {box(LAKEHOUSE)}
            </div>
            <div className="col-r">
              {RIGHT.map((x) => (
                box(x)
              ))}
            </div>
          </div>
          <div className="fsgrid fs-bottom">
            <div />
            <div className="fs-bottom-mid">{box(BOTTOM[0])}</div>
            <div>{box(BOTTOM[1])}</div>
          </div>
          <div className="legend fs-legend">
            <span>
              <i style={{ background: 'var(--red)' }} />
              Streaming features
            </span>
            <span>
              <i style={{ background: '#334155' }} />
              Batch features
            </span>
          </div>
          <svg className="flow">
            <defs>
              {(['stream', 'batch'] as const).map((k) => (
                <marker
                  key={k}
                  id={`fc-ah-${k}`}
                  viewBox="0 0 10 10"
                  refX={9}
                  refY={5}
                  markerWidth={7}
                  markerHeight={7}
                  orient="auto-start-reverse"
                >
                  <path d="M0,0 L10,5 L0,10 z" fill={k === 'stream' ? '#ff3621' : '#334155'} />
                </marker>
              ))}
            </defs>
            {flows.map((f) => {
              const mk = `url(#fc-ah-${f.kind})`;
              return (
                <g key={`${step}-${f.key}-${f.d}`}>
                  <path
                    className={`edge ${f.kind}${f.dashed ? ' dashed' : ''}`}
                    d={f.d}
                    markerEnd={mk}
                    markerStart={f.both ? mk : undefined}
                  />
                  {f.label && (
                    <text x={f.label.x} y={f.label.y} textAnchor={f.label.anchor ?? 'middle'}>
                      {f.label.text}
                    </text>
                  )}
                  <circle className={`dot ${f.kind}`} r={4.5}>
                    <animateMotion dur="1.8s" begin={f.begin} repeatCount="indefinite" path={f.d} />
                  </circle>
                </g>
              );
            })}
          </svg>
        </div>
        <div className="explain">
          <div className="card">
            <h3>{s.t}</h3>
            <p>{s.b}</p>
          </div>
          <div className="card">
            <h3>The code</h3>
            <div className="code-tabs">
              {stepCode.map((x) => (
                <button key={x.id} className={x.id === code.id ? 'on' : ''} onClick={() => setSnipId(x.id)}>
                  {x.label}
                </button>
              ))}
            </div>
            <div className="code-file">
              <span>
                {code.file}{code.line ? `, line ${code.line}` : ''}
              </span>
              {codeUrl && (
                <a href={codeUrl} target="_blank" rel="noreferrer">
                  Open in workspace
                </a>
              )}
            </div>
            <pre className={`code${code.missing ? ' missing' : ''}`} dangerouslySetInnerHTML={{ __html: code.html }} />
          </div>
        </div>
      </div>
    </section>
  );
}
