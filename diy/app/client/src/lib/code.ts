// The real code behind each How it works step, cut from the accelerator's own files at build time, so the snippets
// on screen never drift from the notebooks. Each excerpt sits between two marker lines in its source file:
//   notebooks:  "# >>> how:<id>"  ...  "# <<< how:<id>"
//   app server: "// >>> how:<id>" ... "// <<< how:<id>"
// The ids are the contract between this file, the markers and the step model in howModel.ts. A missing file or marker
// never breaks the page: the excerpt shows what is missing, and lib/code.test.ts fails the build check.
import type { AppConfig } from '@/lib/api';

// Globs are relative to this file (diy/app/client/src/lib): five levels up is the repo root, the bundle's sync root.
// Every path that leaves this file is repo-root-relative, so the workspace links (FILES_PATH + file) point at the
// synced copy.
const RAW = import.meta.glob<string>(
  [
    '../../../../../diy/notebooks/02_ml_lakebase.py',
    '../../../../../diy/notebooks/03_scoring_service.py',
    '../../../../../diy/notebooks/resources/00_config.py',
    '../../../../../diy/notebooks/resources/rtm_fraud_core.py',
    '../../../server/stream.ts',
    '../../../server/diy.ts',
    '../../../server/diyJob.ts',
  ],
  { query: '?raw', import: 'default', eager: true },
);

// This file's folder, from the repo root. Vite writes each glob key relative to this folder, so the keys are resolved
// against it (`..` steps up) to get repo-root-relative paths.
const HERE = 'diy/app/client/src/lib';

/** Glob key (relative to this file) -> repo-root-relative path. */
export function repoPath(key: string): string {
  const parts = HERE.split('/');
  for (const seg of key.split('/')) {
    if (seg === '..') parts.pop();
    else if (seg && seg !== '.') parts.push(seg);
  }
  return parts.join('/');
}

/** Repo-relative path -> file text, for every source that exists at build time. */
export const SOURCES: Record<string, string> = Object.fromEntries(Object.entries(RAW).map(([k, v]) => [repoPath(k), v]));

const NB = 'diy/notebooks';
const APP = 'diy/app/server';
const STREAM = `${APP}/stream.ts`;
const DIY = `${APP}/diy.ts`;
const DIY_JOB = `${APP}/diyJob.ts`;
const RES = (f: string) => `${NB}/resources/${f}`;
const RTM = (f: string) => `${NB}/${f}`;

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
  // The console (diy/app/server)
  { id: 'app_generate', label: 'Payment generator', file: STREAM },
  { id: 'app_send', label: 'Stamp and send', file: STREAM },
  { id: 'app_produce', label: 'Kafka producer', file: STREAM },
  { id: 'app_diy_read', label: 'Console reads Lakebase', file: DIY },
  { id: 'app_diy_ready', label: 'DIY readiness', file: DIY_JOB },
  // DIY track (diy/notebooks: 02 trains the model, 03 is the scoring service)
  { id: 'diy_read', label: 'read_payments()', file: RES('00_config.py') },
  { id: 'diy_state', label: 'CustomerStateProcessor', file: RES('rtm_fraud_core.py') },
  { id: 'diy_rules', label: 'rule_points', file: RES('rtm_fraud_core.py') },
  { id: 'diy_features', label: 'model_features', file: RES('rtm_fraud_core.py') },
  { id: 'diy_train', label: 'Train + thresholds', file: RTM('02_ml_lakebase.py') },
  { id: 'diy_sink', label: 'Managed Lakebase sink', file: RTM('03_scoring_service.py') },
  { id: 'diy_ready', label: 'Ready heartbeat', file: RTM('03_scoring_service.py') },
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

/** Workspace URL for a repo file under FILES_PATH (notebooks open without their .py extension), or '' when unknown. */
export function workspaceUrl(config: AppConfig | null, file = ''): string {
  if (!config?.workspace_host || !config.files_path) return '';
  const root = config.files_path.replace(/^\/Workspace(?=\/)/, '');
  const rel = /(^|\/)notebooks\//.test(file) ? file.replace(/\.py$/, '') : file;
  return `${config.workspace_host}/#workspace${root}${rel ? `/${rel}` : ''}`;
}
