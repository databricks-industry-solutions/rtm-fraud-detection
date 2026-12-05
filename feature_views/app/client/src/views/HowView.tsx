import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { useOutletContext } from 'react-router';
import type { ShellContext } from '@/App';
import { SNIPPETS, workspaceUrl, type Snippet } from '@/lib/code';
import { edgeKey, howModel, namesOf, type Box, type Edge } from '@/lib/howModel';

// The Feature Views track, its stream, its batch features and the console's scoring. Names and endpoints come from
// /api/config; the code excerpts are cut from the notebooks and the console's server by marker (lib/code.ts), so
// they match what is deployed.

interface Rect { l: number; r: number; t: number; b: number; cx: number; cy: number }
interface Flow {
  key: string;
  d: string;
  kind: Edge['kind'];
  dashed?: boolean;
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
  const code = stepCode.find((x) => x.id === snipId) ?? stepCode[0];
  const codeUrl = workspaceUrl(config, code.file);

  // A box click shows its own excerpt, in the first step that offers it.
  const showCode = (b: Box) => {
    const idx = steps.findIndex((s) => s.boxes.includes(b.id) && s.code.includes(b.code));
    const at = idx >= 0 ? idx : steps.findIndex((s) => s.code.includes(b.code));
    if (at < 0) return;
    setPlaying(false);
    setStep(at);
    setSnipId(b.code);
  };

  useEffect(() => {
    if (!playing) return;
    const id = setInterval(() => setStep((x) => (x + 1) % steps.length), 5000);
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
    const bus = new Set(model.boxes.filter((b) => b.bus).map((b) => b.id));
    const active = new Set(cur.edges);
    const out: Flow[] = [];
    model.edges.filter((e) => active.has(edgeKey(e))).forEach((e, i) => {
      const a = R(e.from);
      const b = R(e.to);
      if (!a || !b) return;
      let d: string;
      let label: Flow['label'];
      if (Math.abs(a.cy - b.cy) < 4) {
        // same lane: one straight line between the facing edges
        const y = a.cy;
        d = b.cx > a.cx ? `M${a.r},${y} H${b.l}` : `M${a.l},${y} H${b.r}`;
        if (e.label) label = { text: e.label, x: (Math.min(a.r, b.l) + Math.max(a.l, b.r)) / 2, y: y - 8 };
      } else {
        const down = b.cy > a.cy;
        if (bus.has(e.from) || Math.abs(a.cx - b.cx) < 4) {
          // straight up or down: from the bus at the target's column, or between two stacked boxes
          const x = bus.has(e.from) ? b.cx : a.cx;
          d = down ? `M${x},${a.b} V${b.t}` : `M${x},${a.t} V${b.b}`;
          if (e.label) label = { text: e.label, x: x + 6, y: (down ? a.b + b.t : a.t + b.b) / 2, anchor: 'start' };
        } else {
          // an elbow through the gap between the two rows
          const y = down ? (a.b + b.t) / 2 : (a.t + b.b) / 2;
          d = down ? `M${a.cx},${a.b} V${y} H${b.cx} V${b.t}` : `M${a.cx},${a.t} V${y} H${b.cx} V${b.b}`;
        }
      }
      out.push({ key: edgeKey(e), d, kind: e.kind, dashed: e.dashed, begin: `${(-i * 0.3).toFixed(2)}s`, label });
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
        className={`box ${x.track}${x.bus ? ' bus' : ''}${hot ? ' hot' : ''}${code.id === x.code && hot ? ' sel' : ''}`}
        style={{ gridColumn: `${x.col} / span ${x.span}` }}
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
            <p>Click through one payment, end to end. Each step lights up what runs where; click any box to see the code that builds it.</p>
            <p className="mt-1 max-w-3xl text-[12.5px] text-neutral-500">
              Feature Views: batch and streaming features in a Lakebase online store, and a route-optimized scorer the console
              calls before each payment is produced. Each decision is made on the features as they stood before that payment.
            </p>
          </div>
          <div style={{ display: 'flex', gap: 6 }}>
            <button className="btn ghost" onClick={() => setPlaying((p) => !p)}>
              {playing ? 'Pause' : 'Auto-play'}
            </button>
            <button className="btn ghost" onClick={() => setStep((x) => (x + steps.length - 1) % steps.length)}>
              Back
            </button>
            <button className="btn primary" onClick={() => setStep((x) => (x + 1) % steps.length)}>
              Next step
            </button>
          </div>
        </div>
        <div className="steps">
          {steps.map((x, i) => (
            <button
              key={x.key}
              className={i === Math.min(step, steps.length - 1) ? 'on' : ''}
              onClick={() => {
                setStep(i);
                setSnipId(null);
              }}
            >
              {x.title}
            </button>
          ))}
        </div>
        <div className="arch" ref={archRef}>
          {Array.from({ length: model.rows }, (_, row) => {
            const lane = model.lanes.find((l) => l.row === row);
            const rowBoxes = model.boxes.filter((b) => b.row === row);
            const track = rowBoxes[0]?.track ?? 'shared';
            return (
              <div key={row} className={`lane-block ${track}`}>
                {lane && <div className="lane-h">{lane.label}</div>}
                <div className="hrow" style={{ gridTemplateColumns: `repeat(${model.cols}, minmax(0, 1fr))` }}>
                  {rowBoxes.map(box)}
                </div>
              </div>
            );
          })}
          <div className="legend fs-legend">
            <span>
              <i style={{ background: 'var(--red)' }} />
              Streaming path
            </span>
            <span>
              <i style={{ background: '#334155' }} />
              Offline and batch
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
                  <path className={`edge ${f.kind}${f.dashed ? ' dashed' : ''}`} d={f.d} markerEnd={mk} />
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
