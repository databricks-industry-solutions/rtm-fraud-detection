import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useOutletContext } from 'react-router';
import type { ShellContext } from '@/App';
import { SNIPPETS, workspaceUrl, type Snippet } from '@/lib/code';
import { howModel, namesOf, type BoxDef, type BoxId } from '@/lib/howModel';

// The fraud console's How it works diagram (FINS fraud Feature Views accelerator), without the FeatureSpec box.
// Boxes, edges, steps and names come from lib/howModel.ts; the code excerpts are cut from the notebooks and the
// console's server by marker (lib/code.ts), so they match what is deployed.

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
  const model = useMemo(() => howModel(namesOf(config)), [config]);
  const { steps: STEPS, edges: EDGES, boxCode: BOX_CODE } = model;
  const [step, setStep] = useState(0);
  const [snipId, setSnipId] = useState<string | null>(null);
  const [playing, setPlaying] = useState(false);
  const [flows, setFlows] = useState<Flow[]>([]);
  const archRef = useRef<HTMLDivElement>(null);
  const boxRefs = useRef<Partial<Record<BoxId, HTMLDivElement | null>>>({});

  const st = step + 1;
  const boxOf = (id: BoxId) => [...model.left, ...model.fsRow, model.lakehouse, ...model.right, ...model.bottom].find((x) => x.id === id);
  const ends = new Set(EDGES.filter((e) => e.steps.includes(st)).flatMap((e) => [e.f, e.t]));
  const s = STEPS[step];
  const stepCode = s.code.map((id) => SNIPPETS.find((x) => x.id === id)).filter((x): x is Snippet => !!x);
  // A step change (buttons, auto-play) falls back to the step's first excerpt; a box click picks its own.
  const code = stepCode.find((x) => x.id === snipId) ?? stepCode[0];
  const codeUrl = workspaceUrl(config, code.file);
  const showCode = (id: BoxId) => {
    const target = BOX_CODE[id];
    // the first step that lights the box and offers its excerpt, else the first that offers it
    const lights = STEPS.findIndex((x, i) => x.code.includes(target) && boxOf(id)?.s.includes(i + 1));
    const at = lights >= 0 ? lights : STEPS.findIndex((x) => x.code.includes(target));
    if (at < 0) return;
    setPlaying(false);
    setStep(at);
    setSnipId(target);
  };

  useEffect(() => {
    if (!playing) return;
    const id = setInterval(() => {
      setStep((x) => (x + 1) % STEPS.length);
      setSnipId(null);
    }, 5000);
    return () => clearInterval(id);
  }, [playing, STEPS.length]);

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
      } else if (e.route === 'around') {
        // console -> Kafka: along the bottom, then up the outside of the left column
        const x = b.l - 14;
        d = `M${a.l},${a.cy} H${x} V${b.cy} H${b.l}`;
        if (e.label) label = { text: e.label, x: (a.l + x) / 2, y: a.cy - 7 };
      } else {
        // same row: one straight horizontal line
        const y = (Math.max(a.t, b.t) + Math.min(a.b, b.b)) / 2;
        d = `M${a.r},${y} H${b.l}`;
        if (e.label) label = { text: e.label, x: (a.r + b.l) / 2, y: y - 8 };
      }
      out.push({ key: `${e.f}-${e.t}`, d, kind: e.kind, dashed: e.dashed, both: e.both, begin: `${(-i * 0.3).toFixed(2)}s`, label });
    });
    setFlows(out);
  }, [step, EDGES]);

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
          </div>
          <div style={{ display: 'flex', gap: 6 }}>
            <button className="btn ghost" onClick={() => setPlaying((p) => !p)}>
              {playing ? 'Pause' : 'Auto-play'}
            </button>
            <button className="btn ghost" onClick={() => { setStep((x) => (x + STEPS.length - 1) % STEPS.length); setSnipId(null); }}>
              Back
            </button>
            <button className="btn primary" onClick={() => { setStep((x) => (x + 1) % STEPS.length); setSnipId(null); }}>
              Next step
            </button>
          </div>
        </div>
        <div className="steps">
          {STEPS.map((x, i) => (
            <button key={x.t} className={i === step ? 'on' : ''} onClick={() => { setStep(i); setSnipId(null); }}>
              {x.t}
            </button>
          ))}
        </div>
        <div className="arch" ref={archRef}>
          <div className="fsgrid">
            <div className="col-l">
              {model.left.map(box)}
            </div>
            <div className="fs">
              <div className="fs-h">
                <b>Databricks Feature Store</b>
                <span>Define a feature once, use it everywhere</span>
                <code>feature = Feature(...)</code>
              </div>
              <div className="fs-row three">
                {model.fsRow.map(box)}
              </div>
              {box(model.lakehouse)}
            </div>
            <div className="col-r">
              {model.right.map(box)}
            </div>
          </div>
          <div className="fsgrid fs-bottom">
            <div />
            <div />
            <div>{model.bottom.map(box)}</div>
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
