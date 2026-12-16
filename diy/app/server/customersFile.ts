// The console's customer pool, read from a file in a Unity Catalog volume, so the console needs no SQL warehouse.
// The data notebooks write it (one JSON object per line: customer_id, home_country, account_id) after they create
// the customers table: /Volumes/<catalog>/<schema>/artifacts/console_customers.json. Read with the app's own token
// through the Files API; the app's service principal needs READ VOLUME on the schema.

export interface PoolCustomer { customer_id: string; home_country: string; account_id?: string }

export const defaultCustomersFile = (catalog: string, schema: string) =>
  `/Volumes/${catalog}/${schema}/artifacts/console_customers.json`;

/** Parse JSON lines (or one JSON array) into customers, dropping rows without an id. At most `limit`. */
export function parseCustomersFile(text: string, limit: number): PoolCustomer[] {
  const trimmed = text.trim();
  if (!trimmed) return [];
  const rows: unknown[] = trimmed.startsWith('[')
    ? (JSON.parse(trimmed) as unknown[])
    : trimmed.split('\n').filter((l) => l.trim()).map((l) => JSON.parse(l) as unknown);
  const out: PoolCustomer[] = [];
  for (const r of rows) {
    const o = (r ?? {}) as Record<string, unknown>;
    const id = typeof o.customer_id === 'string' ? o.customer_id : '';
    if (!id) continue;
    const country = typeof o.home_country === 'string' && o.home_country ? o.home_country.toUpperCase() : 'US';
    const account = typeof o.account_id === 'string' && o.account_id ? o.account_id : undefined;
    out.push({ customer_id: id, home_country: country, account_id: account });
    if (out.length >= limit) break;
  }
  return out;
}

/** The file's text, or null if it does not exist (the data notebooks have not written it yet). */
export async function readCustomersFile(host: string, token: string, path: string): Promise<string | null> {
  const res = await fetch(`${host}/api/2.0/fs/files${path.split('/').map(encodeURIComponent).join('/')}`, {
    headers: { Authorization: `Bearer ${token}` },
  });
  if (res.status === 404) return null;
  if (!res.ok) throw new Error(`Files API ${res.status} for ${path}: ${(await res.text()).slice(0, 200)}`);
  return res.text();
}
