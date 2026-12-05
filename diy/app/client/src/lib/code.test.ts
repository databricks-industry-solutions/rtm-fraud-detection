import { describe, expect, it } from 'vitest';
import { buildSnippets, cut, highlight, renderLines, repoPath, SNIPPETS, SOURCES, SPECS, workspaceUrl, type Snippet } from './code';
import type { AppConfig } from './api';

const text = (id: string) => SNIPPETS.find((s) => s.id === id)!.html.replace(/<[^>]+>/g, '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');

describe('How it works code excerpts', () => {
  it('cuts every excerpt from the real files by its markers', () => {
    const missing = SNIPPETS.filter((s) => s.missing).map((s) => `${s.id}: ${s.missing}`);
    expect(missing).toEqual([]);
    for (const s of SNIPPETS) {
      expect(s.line, s.id).toBeGreaterThan(1);
      expect(s.html.length, s.id).toBeGreaterThan(40);
    }
    expect(new Set(SNIPPETS.map((s) => s.id)).size).toBe(SNIPPETS.length);
  });

  it('covers every notebook anchor the DIY steps use, and only those', () => {
    const notebookIds = [
      'diy_read', 'diy_state', 'diy_rules', 'diy_features', 'diy_train', 'diy_sink', 'diy_ready', // DIY track
    ];
    expect(SPECS.filter((s) => s.file.startsWith('diy/notebooks/')).map((s) => s.id).sort()).toEqual([...notebookIds].sort());
  });

  it('points every excerpt at a repo-root path under diy/ (the bundle syncs the repo root)', () => {
    expect(SPECS.every((s) => s.file.startsWith('diy/'))).toBe(true);
    expect(SPECS.some((s) => s.file.startsWith('apps/') || s.file.startsWith('notebooks/'))).toBe(false);
  });

  it('marks the console side: the generator, the stamp, the producer, the reader and the readiness', () => {
    const serverIds = SPECS.filter((s) => s.file.startsWith('diy/app/server/')).map((s) => s.id);
    expect(serverIds.sort()).toEqual(['app_diy_read', 'app_diy_ready', 'app_generate', 'app_produce', 'app_send'].sort());
  });

  it('shows the live code, not a paraphrase', () => {
    expect(text('app_send')).toContain('p.event_time = sentAt');
    expect(text('app_send').indexOf('nextPayment()')).toBeLessThan(text('app_send').indexOf('await produce('));
    expect(text('app_produce')).toContain('key: e.customer_id');
    expect(text('app_generate')).toContain('export function nextPayment');
  });

  it('shows the DIY track: Kafka read, state, rules, model, sink, readiness', () => {
    expect(text('diy_read')).toContain('def read_payments');
    expect(text('diy_read')).toContain('startingOffsets');
    expect(text('diy_state')).toContain('class CustomerStateProcessor');
    expect(text('diy_state')).toContain('handleInputRows');
    expect(text('diy_rules')).toContain('def rule_points');
    expect(text('diy_features')).toContain('def model_features');
    expect(text('diy_train')).toContain('HistGradientBoostingClassifier');
    expect(text('diy_train')).toContain('expected_loss');
    expect(text('diy_sink')).toContain('format("postgresql")');
    expect(text('diy_ready')).toContain('service_status');
    expect(text('app_diy_read')).toContain('pollOnce');
    expect(text('app_diy_ready')).toContain('diyPhase');
  });

  it('cuts between markers, dedents, and drops nested markers and cell separators', () => {
    const src = 'a\n    # >>> how:x\n    if y:\n        # COMMAND ----------\n        z = 1\n    # >>> how:inner\n    # <<< how:inner\n    # <<< how:x\nb';
    expect(cut(src, 'x')).toEqual({ text: 'if y:\n    z = 1', line: 3 });
    expect(cut('// >>> how:t\nconst a = 1;\n// <<< how:t', 't').text).toBe('const a = 1;');
    expect(() => cut(src, 'missing')).toThrow(/marker not found/);
    expect(() => cut('# >>> how:open\nx', 'open')).toThrow(/<<< how:open/);
  });

  it('marks a missing file instead of throwing', () => {
    const out = buildSnippets({});
    expect(out.every((s) => s.missing?.startsWith('file not found'))).toBe(true);
    expect(Object.keys(SOURCES)).toContain('diy/app/server/stream.ts');
    expect(Object.keys(SOURCES)).toContain('diy/notebooks/resources/rtm_fraud_core.py');
  });

  it('maps glob keys to repo-root paths: five levels up is the repo, three is diy/app', () => {
    expect(repoPath('../../../../../diy/notebooks/02_ml_lakebase.py')).toBe('diy/notebooks/02_ml_lakebase.py');
    expect(repoPath('../../../server/stream.ts')).toBe('diy/app/server/stream.ts');
  });

  it('reports a marker that is missing from an existing file', () => {
    const out: Snippet[] = buildSnippets({ 'diy/notebooks/resources/rtm_fraud_core.py': '# nothing here' });
    const rules = out.find((s) => s.id === 'diy_rules')!;
    expect(rules.missing).toContain('marker not found: >>> how:diy_rules');
    expect(rules.html).toContain('excerpt unavailable');
  });

  it('escapes HTML and marks comments, strings, keywords', () => {
    expect(highlight('x = "<b>"  # note', 'py')).toBe('x = <span class="s">"&lt;b&gt;"</span>  <span class="c"># note</span>');
    expect(highlight('const a = `t`;', 'ts')).toBe('<span class="k">const</span> a = <span class="s">`t`</span>;');
  });

  it('renders one block per line with its indent, keeping blank lines', () => {
    expect(renderLines('a = 1\n\n    # c', 'py')).toBe(
      '<span class="ln" style="--i:0ch">a = 1</span>' +
      '<span class="ln" style="--i:0ch"> </span>' +
      '<span class="ln" style="--i:4ch"><span class="c"># c</span></span>',
    );
  });

  it('builds workspace links from the repo root, dropping .py for notebooks', () => {
    const config: AppConfig = { catalog: 'c', schema: 's', kafka_topic: 't', mock: false,
      workspace_host: 'https://h', files_path: '/Workspace/Users/u/.bundle/b/dev/files',
      diy: { endpoint: null, database: 'databricks_postgres', schema: 'rtm_diy', job_id: null } };
    expect(workspaceUrl(config, 'diy/notebooks/02_ml_lakebase.py')).toBe('https://h/#workspace/Users/u/.bundle/b/dev/files/diy/notebooks/02_ml_lakebase');
    expect(workspaceUrl(config, 'diy/notebooks/resources/00_config.py')).toBe('https://h/#workspace/Users/u/.bundle/b/dev/files/diy/notebooks/resources/00_config');
    expect(workspaceUrl(config, 'diy/app/server/stream.ts')).toBe('https://h/#workspace/Users/u/.bundle/b/dev/files/diy/app/server/stream.ts');
    expect(workspaceUrl(null, 'x')).toBe('');
  });
});
