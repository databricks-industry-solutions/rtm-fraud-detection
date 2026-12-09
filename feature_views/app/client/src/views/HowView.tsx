import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useOutletContext } from 'react-router';
import type { ShellContext } from '@/App';
import { SNIPPETS, workspaceUrl, type Snippet } from '@/lib/code';
import { edgeKey, howModel, namesOf, type Area, type Box, type Edge } from '@/lib/howModel';
import { route, type Rect } from '@/lib/howRoute';

// One payment through the Feature Views track: sources on the left, the Feature Views block (streaming row above the
// Lakehouse), destinations on the right and the console under them. Names come from /api/config; the code excerpts
// are cut from the notebooks and the console's server by marker (lib/code.ts), so they match what is deployed.

interface Flow {
  key: string;
  d: string;
  kind: Edge['kind'];
  dashed?: boolean;
  both?: boolean;
  begin: string;
  label?: { text: string; x: number; y: number; anchor?: 'start' | 'middle' | 'end' };
}

export function HowView() {
  const { config } = useOutletContext<ShellContext>();
  const model = useMemo(() => howModel(namesOf(config)), [config]);
  const steps = model.steps;
  const [step, setStep] = useState(0);
  const [snipId, setSnipId] = useState<string | null>(null);
  const [playing, setPlaying] = useState(false);
  const [flows, setFlows] = useState<Flow[]>([]);
  const archRef = useRef<HTMLDivElement>(null);
  const boxRefs = useRef<Partial<Record<string, HTMLDivElement | null>>>({});

  const cur = steps[Math.min(step, steps.length - 1)];
  const lit = new Set(cur.boxes);
  const stepCode = cur.code.map((id) => SNIPPETS.find((x) => x.id === id)).filter((x): x is Snippet => !!x);
  // A step change (buttons, auto-play) falls back to the step's first excerpt; a box click picks its own.
  const code = stepCode.find((x) => x.id === snipId) ?? stepCode[0];
  const codeUrl = workspaceUrl(config, code.file);
  const inArea = (a: Area) => model.boxes.filter((b) => b.area === a);

  // A box click shows its own excerpt, in the first step that lights the box and offers it.
  const showCode = (b: Box) => {
    const idx = steps.findIndex((s) => s.boxes.includes(b.id) && s.code.includes(b.code));
    const at = idx >= 0 ? idx : steps.findIndex((s) => s.code.includes(b.code));
    if (at < 0) return;
    setPlaying(false);
    setStep(at);
    setSnipId(b.code);
  };
  const go = (i: number) => {
    setStep((i + steps.length) % steps.length);
    setSnipId(null);
  };

  useEffect(() => {
    if (!playing) return;
    const id = setInterval(() => {
      setStep((x) => (x + 1) % steps.length);
      setSnipId(null);
    }, 5000);
    return () => clearInterval(id);
  }, [playing, steps.length]);

  const drawFlow = useCallback(() => {
    const arch = archRef.current;
    if (!arch) return;
    const A = arch.getBoundingClientRect();
    if (A.width === 0) return;
    const R = (id: string): Rect | null => {
      const el = boxRefs.current[id];
      if (!el) return null;
      const r = el.getBoundingClientRect();
      return {
        l: r.left - A.left, r: r.right - A.left, t: r.top - A.top, b: r.bottom - A.top,
        cx: (r.left + r.right) / 2 - A.left, cy: (r.top + r.bottom) / 2 - A.top,
      };
    };
    const active = new Set(cur.edges);
    const out: Flow[] = [];
    model.edges.filter((e) => active.has(edgeKey(e))).forEach((e, i) => {
      const a = R(e.from);
      const b = R(e.to);
      if (!a || !b) return;
      out.push({ key: edgeKey(e), kind: e.kind, dashed: e.dashed, both: e.both, begin: `${(-i * 0.3).toFixed(2)}s`, ...route(e, a, b) });
    });
    setFlows(out);
  }, [model, cur]);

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

  const box = (x: Box) => {
    const hot = lit.has(x.id);
    return (
      <div
        key={x.id}
        ref={(el) => {
          boxRefs.current[x.id] = el;
        }}
        className={`box${x.cls ? ` ${x.cls}` : ''}${hot ? ' hot' : ''}${hot && code.id === x.code ? ' sel' : ''}`}
        role="button"
        tabIndex={0}
        title="Show the code"
        onClick={() => showCode(x)}
        onKeyDown={(e) => {
          if (e.key === 'Enter' || e.key === ' ') showCode(x);
        }}
      >
        <b>{x.title}</b>
        <span>{x.sub}</span>
      </div>
    );
  };

  return (
    <section>
      <div className="wrap">
        <div className="dash-h">
          <div>
            <h1>How it works</h1>
            <p>Follow one payment end to end. Each step highlights what runs where; click any box to see its code.</p>
          </div>
          <div style={{ display: 'flex', gap: 6 }}>
            <button className="btn ghost" onClick={() => setPlaying((p) => !p)}>
              {playing ? 'Pause' : 'Auto-play'}
            </button>
            <button className="btn ghost" onClick={() => go(step - 1)}>
              Back
            </button>
            <button className="btn primary" onClick={() => go(step + 1)}>
              Next step
            </button>
          </div>
        </div>
        <div className="steps">
          {steps.map((x, i) => (
            <button key={x.key} className={i === Math.min(step, steps.length - 1) ? 'on' : ''} onClick={() => go(i)}>
              {x.title}
            </button>
          ))}
        </div>
        <div className="arch" ref={archRef}>
          <div className="fsgrid">
            <div className="col-l">{inArea('left').map(box)}</div>
            <div className="fs">
              <div className="fs-h">
                <b>{model.block.title}</b>
                <span>{model.block.sub}</span>
                <code>{model.block.code}</code>
              </div>
              <div className="fs-tag">{model.block.stream}</div>
              <div className="fs-row three">{inArea('stream').map(box)}</div>
              <div className="fs-tag">{model.block.batch}</div>
              {inArea('batch').map(box)}
            </div>
            <div className="col-r">{inArea('right').map(box)}</div>
          </div>
          <div className="fsgrid fs-bottom">
            <div />
            <div />
            <div>{inArea('bottom').map(box)}</div>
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
            <h3>{cur.title}</h3>
            <p>{cur.body}</p>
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
