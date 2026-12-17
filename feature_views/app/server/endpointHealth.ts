// ---------------------------------------------------------------------------
// Endpoint self-heal on Warm up. A scale-to-zero serving endpoint that wakes while the online store is off cannot
// reach it, and its served entity ends DEPLOYMENT_ABORTED ("scaling up from zero timed out"). It stays NOT_READY until
// someone updates it, and the console's readiness probe would then wait forever. Warm up (after Lakebase is awake)
// redeploys any such endpoint with its current config. The app's service principal needs CAN_MANAGE on the endpoints.
// ---------------------------------------------------------------------------

export type Api = <T>(method: string, path: string, body?: unknown) => Promise<T>;

interface ServedEntity { name?: string; entity_name?: string; entity_version?: string; workload_size?: string; workload_type?: string; scale_to_zero_enabled?: boolean }
interface Endpoint { state?: { ready?: string; config_update?: string }; config?: { served_entities?: ServedEntity[] } }

export interface EndpointHeal { name: string; action: 'ok' | 'updating' | 'redeployed' | 'error'; at: number; error?: string }

let last: EndpointHeal[] = [];
export const endpointHealStatus = (): EndpointHeal[] => last.map((x) => ({ ...x }));

const KEEP: (keyof ServedEntity)[] = ['name', 'entity_name', 'entity_version', 'workload_size', 'workload_type', 'scale_to_zero_enabled'];

/** The served entities as an update body: only the fields an update takes, unchanged. */
export function redeployBody(ep: Endpoint): { served_entities: ServedEntity[] } {
  return {
    served_entities: (ep.config?.served_entities ?? []).map((e) =>
      Object.fromEntries(KEEP.filter((k) => e[k] !== undefined && e[k] !== null).map((k) => [k, e[k]])) as ServedEntity),
  };
}

/** Redeploy every endpoint that is NOT_READY with no update in progress. Never throws. */
export async function healEndpoints(api: Api, names: string[]): Promise<EndpointHeal[]> {
  const out: EndpointHeal[] = [];
  for (const name of names) {
    const at = Date.now();
    try {
      const ep = await api<Endpoint>('GET', `/api/2.0/serving-endpoints/${encodeURIComponent(name)}`);
      if (ep.state?.ready === 'READY') { out.push({ name, action: 'ok', at }); continue; }
      if (ep.state?.config_update === 'IN_PROGRESS') { out.push({ name, action: 'updating', at }); continue; }
      const body = redeployBody(ep);
      if (!body.served_entities.length) throw new Error('no served entity to redeploy');
      await api('PUT', `/api/2.0/serving-endpoints/${encodeURIComponent(name)}/config`, body);
      console.log(`[endpoints] ${name} was ${ep.state?.ready ?? 'unknown'}: redeploying it`);
      out.push({ name, action: 'redeployed', at });
    } catch (e) {
      const error = String(e).slice(0, 240);
      console.warn(`[endpoints] could not check or redeploy ${name}:`, error);
      out.push({ name, action: 'error', at, error });
    }
  }
  last = out;
  return endpointHealStatus();
}
