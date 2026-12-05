import { test, expect } from '@playwright/test';
import { QUERY_FEATURE_CATALOG } from './query_features';
import { TEMPO_QUERY_CASES, TEMPO_TAG_VALUE_KEYS } from './tempo_query_features';

const GRAFANA_URL = process.env.GRAFANA_URL || 'http://127.0.0.1:3000';
const SOFTPROBE_URL = process.env.SOFTPROBE_URL || 'http://127.0.0.1:8090';
const API_KEY = process.env.SOFTPROBE_API_KEY || 'local-dev-key';
const TENANT_ID =
  process.env.SOFTPROBE_TENANT_ID || 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa';


const GRAFANA_AUTH_HEADERS = {
  Authorization: 'Basic ' + Buffer.from('admin:admin').toString('base64'),
};

test.describe('Query Features Verification (Loki + Tempo)', () => {
  test.describe('Loki LogQL Features', () => {
    for (const item of QUERY_FEATURE_CATALOG) {
      test(`[${item.id}] loki - ${item.name}: ${item.expr}`, async ({ request }) => {
        const endNs = BigInt(Date.now()) * BigInt(1_000_000);
        const startNs = endNs - BigInt(3600) * BigInt(1_000_000_000);

        const dsResp = await request.post(`${GRAFANA_URL}/api/ds/query`, {
          headers: {
            ...GRAFANA_AUTH_HEADERS,
            'Content-Type': 'application/json',
          },
          data: {
            queries: [
              {
                refId: 'A',
                datasource: { type: 'loki', uid: 'softprobe-loki-a' },
                expr: item.expr,
                queryType: 'range',
              },
            ],
            from: 'now-1h',
            to: 'now',
          },
        });
        expect(dsResp.status()).toBe(200);
        const dsJson = await dsResp.json();
        expect(dsJson.results?.A).toBeDefined();
        expect(dsJson.results?.A?.status ?? 200).toBe(200);

        const resp = await request.get(`${SOFTPROBE_URL}/loki/api/v1/query_range`, {
          headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
          params: {
            query: item.expr,
            start: startNs.toString(),
            end: endNs.toString(),
            limit: '50',
          },
        });

        expect(resp.status()).toBe(200);
        const json = await resp.json();
        expect(json.status).toBe('success');
        expect(json.data?.resultType).toBe('streams');
        const streams = json.data?.result || [];
        if (item.validate) {
          expect(item.validate(streams)).toBe(true);
        }
      });
    }

    test('L-07: Loki labels and label values discovery', async ({ request }) => {
      const endNs = BigInt(Date.now()) * BigInt(1_000_000);
      const startNs = endNs - BigInt(3600) * BigInt(1_000_000_000);

      const labelsResp = await request.get(`${SOFTPROBE_URL}/loki/api/v1/labels`, {
        headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
        params: { start: startNs.toString(), end: endNs.toString() },
      });
      expect(labelsResp.status()).toBe(200);
      const labelsJson = await labelsResp.json();
      expect(labelsJson.status).toBe('success');
      expect(labelsJson.data).toContain('service_name');

      const valuesResp = await request.get(
        `${SOFTPROBE_URL}/loki/api/v1/label/service_name/values`,
        {
          headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
          params: { start: startNs.toString(), end: endNs.toString() },
        },
      );
      expect(valuesResp.status()).toBe(200);
      const valuesJson = await valuesResp.json();
      expect(valuesJson.status).toBe('success');
      expect(valuesJson.data.length).toBeGreaterThan(0);
    });
  });

  test.describe('Tempo Protocol Endpoints', () => {
    test('TR-01 & TR-02: Search and trace lookup protocol endpoints', async ({ request }) => {
      const searchResp = await request.get(`${SOFTPROBE_URL}/api/search`, {
        headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
        params: { limit: '10' },
      });
      expect(searchResp.status()).toBe(200);
      const searchJson = await searchResp.json();
      expect(Array.isArray(searchJson.traces)).toBe(true);

      const lookupResp = await request.get(
        `${SOFTPROBE_URL}/api/traces/00000000000000000000000000000000`,
        {
          headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
        },
      );
      expect(lookupResp.status()).toBe(404);
      const lookupJson = await lookupResp.json();
      expect(lookupJson.message).toBe('trace not found');
    });

    test('TR-03 & TR-04: Search tags and tag values protocol discovery', async ({ request }) => {
      const tagsResp = await request.get(`${SOFTPROBE_URL}/api/search/tags`, {
        headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
      });
      expect(tagsResp.status()).toBe(200);
      const tagsJson = await tagsResp.json();
      expect(Array.isArray(tagsJson.tagNames)).toBe(true);

      const tagValuesResp = await request.get(
        `${SOFTPROBE_URL}/api/search/tag/service.name/values`,
        {
          headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
        },
      );
      expect(tagValuesResp.status()).toBe(200);
      const tagValuesJson = await tagValuesResp.json();
      expect(Array.isArray(tagValuesJson.tagValues)).toBe(true);
    });

    test('TR-03: v2 tag route fails so Grafana falls back to v1', async ({ request }) => {
      const v2 = await request.get(`${SOFTPROBE_URL}/api/v2/search/tags`, {
        headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
      });
      expect(v2.ok()).toBe(false);
    });

    for (const item of TEMPO_QUERY_CASES) {
      test(`[${item.id}] tempo - ${item.name}`, async ({ request }) => {
        const endSec = Math.floor(Date.now() / 1000);
        const startSec = endSec - 3600;
        const resp = await request.get(`${SOFTPROBE_URL}/api/search`, {
          headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
          params: {
            q: item.q,
            limit: '20',
            spss: '3',
            start: String(startSec),
            end: String(endSec),
          },
        });
        expect(resp.status()).toBe(item.status);
        if (item.status === 200) {
          const json = await resp.json();
          expect(Array.isArray(json.traces)).toBe(true);
        } else {
          const json = await resp.json();
          expect(json.softprobe_code).toBe('unsupported_feature');
        }
      });
    }

    for (const tag of TEMPO_TAG_VALUE_KEYS) {
      test(`TR-04: tag values for ${tag}`, async ({ request }) => {
        const resp = await request.get(
          `${SOFTPROBE_URL}/api/search/tag/${encodeURIComponent(tag)}/values`,
          {
            headers: { Authorization: `Bearer ${API_KEY}`, 'X-Scope-OrgID': TENANT_ID },
          },
        );
        expect(resp.status()).toBe(200);
        const json = await resp.json();
        expect(Array.isArray(json.tagValues)).toBe(true);
      });
    }
  });
});
