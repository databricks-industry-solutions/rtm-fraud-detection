import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { buildSnippets, cut, highlight, renderLines, repoPath, SNIPPETS, SOURCES, SPECS, workspaceUrl, type Snippet } from './code';
import type { AppConfig } from './api';

// This file is client/src/lib, five levels below the repo root.
const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../../../..');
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

  it('reads every source from the repo root, and every file exists there', () => {
    expect(repoPath('../../../../../feature_views/notebooks/part2_realtime/08_streaming_feature_views.py'))
      .toBe('feature_views/notebooks/part2_realtime/08_streaming_feature_views.py');
    expect(repoPath('../../../server/stream.ts')).toBe('feature_views/app/server/stream.ts');
    expect(Object.keys(SOURCES)).toEqual(expect.arrayContaining([
      'feature_views/notebooks/part2_realtime/08_streaming_feature_views.py', 'feature_views/app/server/stream.ts',
    ]));
    for (const k of Object.keys(SOURCES)) expect(existsSync(path.join(REPO, k)), k).toBe(true);
  });

  it('points every excerpt at a repo-root path under feature_views', () => {
    for (const s of SPECS) expect(s.file.startsWith('feature_views/'), s.id).toBe(true);
  });

  it('covers every notebook anchor the Feature Views steps use', () => {
    const notebookIds = [
      'data_model', 'batch_features', 'materialize', 'training_set', 'endpoints', 'stream', 'streaming_features', 'udf', 'feature_spec',
    ];
    expect(SPECS.filter((s) => s.file.includes('/notebooks/')).map((s) => s.id).sort()).toEqual([...notebookIds].sort());
  });

  it('marks the server excerpts for the console side', () => {
    const serverIds = SPECS.filter((s) => s.file.startsWith('feature_views/app/server/')).map((s) => s.id);
    expect(serverIds).toEqual(expect.arrayContaining(['app_generate', 'app_produce', 'app_score', 'app_score_request', 'app_query', 'app_freshness']));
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

  it('shows no DIY text in any excerpt', () => {
    for (const s of SNIPPETS) expect(s.html.replace(/<[^>]+>/g, ''), s.id).not.toMatch(/DIY|diy|RTM_02/);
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
  });

  it('reports a marker that is missing from an existing file', () => {
    const out: Snippet[] = buildSnippets({ 'feature_views/notebooks/part1_batch/06_deploy_endpoints.py': '# nothing here' });
    const endpoints = out.find((s) => s.id === 'endpoints')!;
    expect(endpoints.missing).toContain('marker not found: >>> how:endpoints');
    expect(endpoints.html).toContain('excerpt unavailable');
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

  it('builds workspace links from repo-root paths, dropping .py for notebooks', () => {
    const config: AppConfig = {
      catalog: 'c', schema: 's', scorer_endpoint: 'r', feature_endpoint: 'f', kafka_topic: 't', online_store: 'store-x', mock: false,
      workspace_host: 'https://h', files_path: '/Workspace/Users/u/.bundle/b/dev/files',
    };
    expect(workspaceUrl(config, 'feature_views/notebooks/part1_batch/04_train_scorer.py'))
      .toBe('https://h/#workspace/Users/u/.bundle/b/dev/files/feature_views/notebooks/part1_batch/04_train_scorer');
    expect(workspaceUrl(config, 'feature_views/app/server/stream.ts'))
      .toBe('https://h/#workspace/Users/u/.bundle/b/dev/files/feature_views/app/server/stream.ts');
    expect(workspaceUrl(null, 'x')).toBe('');
  });
});
