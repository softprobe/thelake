/**
 * Grafana 11.2 Tempo Explore request shapes.
 * Matches the TraceQL subset in docs/compat/tempo.md.
 */

export interface TempoQueryCase {
  id: string;
  name: string;
  /** TraceQL selector Grafana's search editor would send. */
  q: string;
  /** Expected HTTP status from /api/search. */
  status: number;
}

export const TEMPO_QUERY_CASES: TempoQueryCase[] = [
  {
    id: 'TR-05',
    name: 'resource and span selectors',
    q: '{resource.service.name=~".+" && span.http.request.method!="TRACE"}',
    status: 200,
  },
  {
    id: 'TR-05b',
    name: 'span attribute regex',
    q: '{span.http.method=~"GET|POST"}',
    status: 200,
  },
  {
    id: 'TR-06',
    name: 'intrinsics kind status name duration',
    q: '{kind=server && status=error && name=~".+" && duration>1ms}',
    status: 200,
  },
  {
    id: 'TR-06b',
    name: 'status message and instrumentation',
    q: '{statusMessage=~".+" && instrumentation.name=~".+" && instrumentation.version=~".+"}',
    status: 200,
  },
  {
    id: 'TR-07',
    name: 'boolean and or',
    q: '{(status=error || status=ok) && resource.service.name!=""}',
    status: 200,
  },
  {
    id: 'TR-08',
    name: 'event field unsupported',
    q: '{event.exception.type="Timeout"}',
    status: 501,
  },
  {
    id: 'TR-08b',
    name: 'link field unsupported',
    q: '{link.kind="async"}',
    status: 501,
  },
  {
    id: 'TR-08c',
    name: 'rootName unsupported',
    q: '{rootName="checkout"}',
    status: 501,
  },
  {
    id: 'TR-08d',
    name: 'rootServiceName unsupported',
    q: '{rootServiceName="api"}',
    status: 501,
  },
];

/** Tags Grafana autocomplete asks for. Not limited to one service or method. */
export const TEMPO_TAG_VALUE_KEYS = [
  'service.name',
  'deployment.environment',
  'http.method',
  'http.request.method',
  'http.response.status_code',
  'http.route',
  'db.system',
  'peer.service',
  'queue.name',
  'name',
  'kind',
  'status',
  'statusMessage',
  'exception.type',
  'exception.message',
  'link.kind',
  'link.source',
];
