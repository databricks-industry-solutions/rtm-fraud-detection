// The real code behind each How it works step, cut from the accelerator's own files at build time, so the snippets
// on screen never drift from the notebooks. Each excerpt sits between two marker lines in its source file:
//   notebooks:  "# >>> how:<id>"  ...  "# <<< how:<id>"
//   app server: "// >>> how:<id>" ... "// <<< how:<id>"
// The ids are the contract in BUILD_SPEC (notebook ids) plus the app_* ids in server/*.ts. A missing file or marker
// never breaks the page: the excerpt shows what is missing, and lib/code.test.ts fails the build check.
import type { AppConfig } from '@/lib/api';

const RAW = import.meta.glob<string>(
  [
    '../../../../../notebooks/fv_addon/part1_feature_views/01_generate_data.py',
    '../../../../../notebooks/fv_addon/part1_feature_views/02_define_feature_views.py',
    '../../../../../notebooks/fv_addon/part1_feature_views/03_materialize_features.py',
    '../../../../../notebooks/fv_addon/part1_feature_views/04_train_scorer.py',
    '../../../../../notebooks/fv_addon/part1_feature_views/06_deploy_endpoints.py',
    '../../../../../notebooks/fv_addon/part2_realtime/08_streaming_feature_views.py',
    '../../../../../notebooks/fv_addon/part2_realtime/08b_udf_features.py',
    '../../../../../notebooks/fv_addon/part2_realtime/09_realtime_serving.py',
    '../../../server/stream.ts',
    '../../../server/server.ts',
  ],
  { query: '?raw', import: 'default', eager: true },
);

/** Repo-relative path -> file text, for every source that exists at build time. */
export const SOURCES: Record<string, string> = Object.fromEntries(
  Object.entries(RAW).map(([k, v]) => [k.replace(/^(\.\.\/){5}/, '').replace(/^(\.\.\/){3}/, 'apps/fraud-console/'), v]),
);

const NB = (f: string) => `notebooks/fv_addon/${f}`;
const STREAM = 'apps/fraud-console/server/stream.ts';
const SERVER = 'apps/fraud-console/server/server.ts';

interface Spec {
  id: string;
  step: number; // index into the How it works steps
  label: string;
  file: string;
}
export interface Snippet extends Spec {
  line: number; // 1-based line of the first excerpt line, 0 when missing
  html: string;
  missing?: string; // why the excerpt could not be cut
}

export const SPECS: Spec[] = [
  { id: 'data_model', step: 0, label: 'Transactions', file: NB('part1_feature_views/01_generate_data.py') },
  { id: 'batch_features', step: 0, label: 'Batch Feature Views', file: NB('part1_feature_views/02_define_feature_views.py') },
  { id: 'materialize', step: 0, label: 'Materialize', file: NB('part1_feature_views/03_materialize_features.py') },
  { id: 'stream', step: 1, label: 'Kafka Stream', file: NB('part2_realtime/08_streaming_feature_views.py') },
  { id: 'streaming_features', step: 1, label: 'Rolling + Sawtooth', file: NB('part2_realtime/08_streaming_feature_views.py') },
  { id: 'app_generate', step: 1, label: 'Payment generator', file: STREAM },
  { id: 'app_produce', step: 1, label: 'Kafka producer', file: STREAM },
  { id: 'training_set', step: 2, label: 'Training set', file: NB('part1_feature_views/04_train_scorer.py') },
  { id: 'feature_spec', step: 3, label: 'FeatureSpec', file: NB('part2_realtime/09_realtime_serving.py') },
  { id: 'udf', step: 3, label: 'CustomUDF', file: NB('part2_realtime/08b_udf_features.py') },
  { id: 'endpoints', step: 3, label: 'Route-optimized endpoint', file: NB('part1_feature_views/06_deploy_endpoints.py') },
  { id: 'app_score', step: 3, label: 'Score, then produce', file: STREAM },
  { id: 'app_score_request', step: 3, label: 'Scorer request', file: SERVER },
  { id: 'app_query', step: 3, label: 'Data-plane query', file: SERVER },
  { id: 'app_freshness', step: 4, label: 'Freshness per event', file: STREAM },
];

const MARK = /^\s*(?:#|\/\/)\s*(>>>|<<<)\s*how:([\w-]+)\s*$/;

/** The lines between `>>> how:<id>` and `<<< how:<id>`, dedented. Other markers and notebook cell separators are dropped. */
export function cut(src: string, id: string): { text: string; line: number } {
  const lines = src.split('\n');
  const isMark = (l: string, dir: '>>>' | '<<<') => {
    const m = MARK.exec(l);
    return !!m && m[1] === dir && m[2] === id;
  };
  const open = lines.findIndex((l) => isMark(l, '>>>'));
  if (open < 0) throw new Error(`marker not found: >>> how:${id}`);
  const close = lines.findIndex((l, i) => i > open && isMark(l, '<<<'));
  if (close < 0) throw new Error(`marker not found: <<< how:${id}`);
  let block = lines.slice(open + 1, close).filter((l) => !MARK.test(l) && !/^\s*# COMMAND -{5,}\s*$/.test(l));
  // collapse runs of blank lines, trim the ends
  block = block.filter((l, i) => l.trim() || (i > 0 && block[i - 1].trim()));
  while (block.length && !block[0].trim()) block.shift();
  while (block.length && !block[block.length - 1].trim()) block.pop();
  if (!block.length) throw new Error(`empty excerpt: how:${id}`);
  const indent = Math.min(...block.filter((l) => l.trim()).map((l) => l.length - l.trimStart().length));
  return { text: block.map((l) => l.slice(indent)).join('\n'), line: open + 2 };
}

const esc = (s: string) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
const TOKENS = {
  py: /(#[^\n]*)|(f?"""[\s\S]*?"""|f?"(?:[^"\\\n]|\\.)*"|f?'(?:[^'\\\n]|\\.)*')|\b(def|class|import|from|try|except|if|else|elif|for|in|return|not|and|or|None|True|False|with|as|lambda|raise)\b/g,
  ts: /(\/\/[^\n]*)|("(?:[^"\\\n]|\\.)*"|'(?:[^'\\\n]|\\.)*'|`(?:[^`\\]|\\.)*`)|\b(const|let|async|await|function|return|if|else|new|for|of|throw|export|interface|type)\b/g,
};

/** Minimal highlighting: comments, strings, keywords. Everything else is escaped text. */
export function highlight(code: string, lang: 'py' | 'ts'): string {
  const re = new RegExp(TOKENS[lang]);
  let out = '';
  let last = 0;
  for (let m = re.exec(code); m; m = re.exec(code)) {
    out += esc(code.slice(last, m.index));
    out += `<span class="${m[1] ? 'c' : m[2] ? 's' : 'k'}">${esc(m[0])}</span>`;
    last = m.index + m[0].length;
  }
  return out + esc(code.slice(last));
}

/**
 * One block per source line, highlighted on its own, so a line too wide for the box wraps with a hanging
 * indent (4 characters past its own indent) instead of restarting at column 0.
 */
export function renderLines(code: string, lang: 'py' | 'ts'): string {
  return code.split('\n').map((l) => {
    const indent = l.length - l.trimStart().length;
    return `<span class="ln" style="--i:${indent}ch">${highlight(l.trimStart(), lang) || ' '}</span>`;
  }).join('');
}

export function buildSnippets(sources: Record<string, string>): Snippet[] {
  return SPECS.map((s) => {
    const src = sources[s.file];
    try {
      if (src === undefined) throw new Error(`file not found: ${s.file}`);
      const { text, line } = cut(src, s.id);
      return { ...s, line, html: renderLines(text, s.file.endsWith('.py') ? 'py' : 'ts') };
    } catch (e) {
      const missing = e instanceof Error ? e.message : String(e);
      return { ...s, line: 0, missing, html: renderLines(`# excerpt unavailable: ${missing}`, 'py') };
    }
  });
}

export const SNIPPETS: Snippet[] = buildSnippets(SOURCES);

/** Workspace URL for a bundle file (notebooks open without their .py extension), or '' when unknown. */
export function workspaceUrl(config: AppConfig | null, file = ''): string {
  if (!config?.workspace_host || !config.files_path) return '';
  const root = config.files_path.replace(/^\/Workspace(?=\/)/, '');
  const rel = file.startsWith('notebooks/') ? file.replace(/\.py$/, '') : file;
  return `${config.workspace_host}/#workspace${root}${rel ? `/${rel}` : ''}`;
}
