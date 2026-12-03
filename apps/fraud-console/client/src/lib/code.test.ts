import { describe, expect, it } from 'vitest';
import { buildSnippets, cut, highlight, renderLines, SNIPPETS, SOURCES, SPECS, workspaceUrl } from './code';

const text = (id: string) => SNIPPETS.find((s) => s.id === id)!.html.replace(/<[^>]+>/g, '').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&amp;/g, '&');

describe('How it works code excerpts', () => {
  it('cuts every excerpt from the real files by its markers', () => {
    const missing = SNIPPETS.filter((s) => s.missing).map((s) => `${s.id}: ${s.missing}`);
    expect(missing).toEqual([]);
    for (const s of SNIPPETS) {
      expect(s.line, s.id).toBeGreaterThan(1);
      expect(s.html.length, s.id).toBeGreaterThan(40);
    }
    expect(new Set(SNIPPETS.map((s) => s.step))).toEqual(new Set([0, 1, 2, 3, 4]));
    expect(new Set(SNIPPETS.map((s) => s.id)).size).toBe(SNIPPETS.length);
  });

  it('covers every notebook anchor id in the build spec', () => {
    const ids = ['data_model', 'batch_features', 'materialize', 'training_set', 'endpoints', 'stream', 'streaming_features', 'udf', 'feature_spec']; // Part 3 (monitoring) is not part of the add-on
    expect(SPECS.filter((s) => s.file.startsWith('notebooks/')).map((s) => s.id).sort()).toEqual([...ids].sort());
  });

  it('shows the live code, not a paraphrase', () => {
    expect(text('app_score')).toContain('await scoreAll(d, items)');
    expect(text('app_score').indexOf('scoreAll(')).toBeLessThan(text('app_score').indexOf('await produce('));
    expect(text('app_produce')).toContain('key: e.customer_id');
    expect(text('app_query')).toContain('authorization_details');
    expect(text('streaming_features')).toMatch(/RollingWindow|SawtoothWindow/);
    expect(text('training_set')).toContain('create_training_set');
    expect(text('endpoints')).toContain('route_optimized');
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
    expect(Object.keys(SOURCES)).toContain('apps/fraud-console/server/stream.ts');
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

  it('builds workspace links, dropping .py for notebooks', () => {
    const config = { catalog: 'c', schema: 's', scorer_endpoint: 'r', feature_endpoint: 'f', kafka_topic: 't', online_store: 'fraudfv', mock: false,
      workspace_host: 'https://h', files_path: '/Workspace/Users/u/.bundle/b/dev/files',
      mode: 'diy' as const, fv_enabled: false, diy: { endpoint: null, database: 'databricks_postgres', schema: 'rtm_diy', job_id: null } };
    expect(workspaceUrl(config, 'notebooks/part1/04_train_scorer.py')).toBe('https://h/#workspace/Users/u/.bundle/b/dev/files/notebooks/part1/04_train_scorer');
    expect(workspaceUrl(config, 'apps/x/server/stream.ts')).toBe('https://h/#workspace/Users/u/.bundle/b/dev/files/apps/x/server/stream.ts');
    expect(workspaceUrl(null, 'x')).toBe('');
  });
});
