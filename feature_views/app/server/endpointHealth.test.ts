import { describe, expect, it } from 'vitest';
import { endpointHealStatus, healEndpoints, redeployBody, type Api } from './endpointHealth';

const served = [{ name: 'customer-features', entity_name: 'c.s.spec', workload_size: 'Small', scale_to_zero_enabled: true, state: { deployment: 'DEPLOYMENT_ABORTED' } }];

function fakeApi(endpoints: Record<string, unknown>) {
  const calls: { method: string; path: string; body?: unknown }[] = [];
  const api: Api = async <T,>(method: string, path: string, body?: unknown): Promise<T> => {
    calls.push({ method, path, body });
    const name = decodeURIComponent(path.split('/serving-endpoints/')[1].split('/')[0]);
    if (method === 'GET') {
      if (!(name in endpoints)) throw new Error('GET 404: endpoint not found');
      return endpoints[name] as T;
    }
    return {} as T;
  };
  return { api, calls };
}

describe('endpoint self-heal on Warm up', () => {
  it('redeploys an aborted endpoint with its current served entity, and leaves ready or updating ones alone', async () => {
    const f = fakeApi({
      scorer: { state: { ready: 'READY', config_update: 'NOT_UPDATING' } },
      features: { state: { ready: 'NOT_READY', config_update: 'NOT_UPDATING' }, config: { served_entities: served } },
      busy: { state: { ready: 'NOT_READY', config_update: 'IN_PROGRESS' } },
    });
    const r = await healEndpoints(f.api, ['scorer', 'features', 'busy']);
    expect(r.map((x) => `${x.name}:${x.action}`)).toEqual(['scorer:ok', 'features:redeployed', 'busy:updating']);
    const puts = f.calls.filter((c) => c.method === 'PUT');
    expect(puts).toHaveLength(1);
    expect(puts[0].path).toBe('/api/2.0/serving-endpoints/features/config');
    expect(puts[0].body).toEqual({ served_entities: [{ name: 'customer-features', entity_name: 'c.s.spec', workload_size: 'Small', scale_to_zero_enabled: true }] });
  });

  it('never throws, and reports the error', async () => {
    const f = fakeApi({});
    const r = await healEndpoints(f.api, ['missing']);
    expect(r[0]).toMatchObject({ name: 'missing', action: 'error' });
    expect(endpointHealStatus()[0].error).toContain('404');
  });

  it('keeps only the fields an update takes', () => {
    expect(redeployBody({ config: { served_entities: served } }).served_entities[0]).not.toHaveProperty('state');
  });
});
