// The real code behind each How it works step, cut from the accelerator's own files at build time, so the snippets
// on screen never drift from the notebooks. Each excerpt sits between two marker lines in its source file:
//   notebooks:  "# >>> how:<id>"  ...  "# <<< how:<id>"
//   app server: "// >>> how:<id>" ... "// <<< how:<id>"
// The ids are the contract between this file, the markers and the step model in howModel.ts. A missing file or marker
// never breaks the page: the excerpt shows what is missing, and lib/code.test.ts fails the build check.
//
// Paths are repo-root-relative (feature_views/...), because the bundle syncs the repo root: "Open in workspace" links
// are FILES_PATH + '/' + path.
import type { AppConfig } from '@/lib/api';

const RAW = import.meta.glob<string>(
  [
    // The notebooks, five levels up from this file (lib -> src -> client -> app -> feature_views -> repo root).
    '../../../../../feature_views/notebooks/part1_batch/01_generate_data.py',
    '../../../../../feature_views/notebooks/part1_batch/02_define_feature_views.py',
    '../../../../../feature_views/notebooks/part1_batch/03_materialize_features.py',
    '../../../../../feature_views/notebooks/part1_batch/04_train_scorer.py',
    '../../../../../feature_views/notebooks/part1_batch/06_deploy_endpoints.py',
    '../../../../../feature_views/notebooks/part2_realtime/08_streaming_feature_views.py',
    '../../../../../feature_views/notebooks/part2_realtime/08b_udf_features.py',
    '../../../../../feature_views/notebooks/part2_realtime/09_realtime_serving.py',
    // The console's own server code, three levels up (lib -> src -> client -> app).
    '../../../server/stream.ts',
    '../../../server/server.ts',
  ],
  { query: '?raw', import: 'default', eager: true },
);

/** This file's directory, repo-root-relative. The glob keys above are relative to it. */
const HERE = 'feature_views/app/client/src/lib';

/** Repo-root-relative path of a glob key (keys are relative to this file). */
export function repoPath(key: string): string {
  const out = HERE.split('/');
  for (const seg of key.split('/')) {
    if (seg === '..') out.pop();
    else if (seg && seg !== '.') out.push(seg);
  }
  return out.join('/');
}

/** Repo-root-relative path -> file text, for every source that exists at build time. */
export const SOURCES: Record<string, string> = Object.fromEntries(Object.entries(RAW).map(([k, v]) => [repoPath(k), v]));

const NB = 'feature_views/notebooks';
const FV = (f: string) => `${NB}/${f}`;
const STREAM = 'feature_views/app/server/stream.ts';
const SERVER = 'feature_views/app/server/server.ts';

export interface Spec {
  id: string;
  label: string;
  file: string;
}
export interface Snippet extends Spec {
  line: number; // 1-based line of the first excerpt line, 0 when missing
  html: string;
  missing?: string; // why the excerpt could not be cut
}

/** Every excerpt the How it works tab can show. Which step shows which one is in howModel.ts. */
export const SPECS: Spec[] = [
  // Feature Views notebooks (feature_views/notebooks)
  { id: 'data_model', label: 'Transactions', file: FV('part1_batch/01_generate_data.py') },
  { id: 'batch_features', label: 'Batch Feature Views', file: FV('part1_batch/02_define_feature_views.py') },
  { id: 'materialize', label: 'Materialize', file: FV('part1_batch/03_materialize_features.py') },
  { id: 'stream', label: 'Kafka Stream', file: FV('part2_realtime/08_streaming_feature_views.py') },
  { id: 'streaming_features', label: 'Streaming Feature Views', file: FV('part2_realtime/08_streaming_feature_views.py') },
  { id: 'training_set', label: 'Training set', file: FV('part1_batch/04_train_scorer.py') },
  { id: 'feature_spec', label: 'FeatureSpec', file: FV('part2_realtime/09_realtime_serving.py') },
  { id: 'udf', label: 'CustomUDF', file: FV('part2_realtime/08b_udf_features.py') },
  { id: 'endpoints', label: 'Route-optimized endpoint', file: FV('part1_batch/06_deploy_endpoints.py') },
  // The console (feature_views/app/server)
  { id: 'app_generate', label: 'Payment generator', file: STREAM },
  { id: 'app_produce', label: 'Kafka producer', file: STREAM },
  { id: 'app_score', label: 'Score, then publish', file: STREAM },
  { id: 'app_score_request', label: 'Scorer request', file: SERVER },
  { id: 'app_query', label: 'Data-plane query', file: SERVER },
  { id: 'app_freshness', label: 'Freshness per event', file: STREAM },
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
  const rel = file.startsWith(`${NB}/`) ? file.replace(/\.py$/, '') : file;
  return `${config.workspace_host}/#workspace${root}${rel ? `/${rel}` : ''}`;
}
