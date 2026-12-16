import { describe, expect, it } from 'vitest';
import { defaultCustomersFile, parseCustomersFile } from './customersFile';

describe('customer pool file', () => {
  it('lives in the artifacts volume of the schema', () => {
    expect(defaultCustomersFile('users', 'sixuan_he')).toBe('/Volumes/users/sixuan_he/artifacts/console_customers.json');
  });

  it('parses JSON lines written by pandas to_json(lines=True)', () => {
    const text = '{"customer_id":"cust_1","home_country":"us","account_id":"acct_9"}\n{"customer_id":"cust_2","home_country":"GB","account_id":null}\n';
    expect(parseCustomersFile(text, 10)).toEqual([
      { customer_id: 'cust_1', home_country: 'US', account_id: 'acct_9' },
      { customer_id: 'cust_2', home_country: 'GB', account_id: undefined },
    ]);
  });

  it('also parses a JSON array, drops rows without an id, defaults the country, and stops at the limit', () => {
    const text = JSON.stringify([{ customer_id: 'a' }, { home_country: 'FR' }, { customer_id: 'b', home_country: 'de' }, { customer_id: 'c' }]);
    expect(parseCustomersFile(text, 2)).toEqual([
      { customer_id: 'a', home_country: 'US', account_id: undefined },
      { customer_id: 'b', home_country: 'DE', account_id: undefined },
    ]);
    expect(parseCustomersFile('  ', 5)).toEqual([]);
  });
});
