import { describe, expect, it } from 'vitest';
import { judge, type Verdict } from '../guard.ts';

const OWN = '127.0.0.1:5173';
const ORIGIN = `http://${OWN}`;
type Headers = [string, string][];

const page: Headers = [
  ['Host', OWN],
  ['Sec-Fetch-Site', 'same-origin'],
];
const post: Headers = [...page, ['Origin', ORIGIN], ['Content-Type', 'application/json']];
const without = (headers: Headers, name: string) => headers.filter(([each]) => each !== name);
const set = (headers: Headers, name: string, ...values: string[]): Headers => [
  ...without(headers, name),
  ...values.map((value): [string, string] => [name, value]),
];
const verdict = (method: string, target: string, headers: Headers) =>
  judge(method, target, headers.flat(), 5173);

describe('guard', () => {
  it('forwards the two routes for the page of this server', () => {
    expect(verdict('GET', '/health', page)).toBe('forward');
    expect(verdict('GET', '/health', [...page, ['Origin', ORIGIN]])).toBe('forward');
    expect(verdict('POST', '/query', post)).toBe('forward');
    const lower = post.map(([name, value]): [string, string] => [name.toLowerCase(), value]);
    expect(verdict('post', '/query', lower)).toBe('forward');
  });

  it.each<[string, Verdict, string, string, Headers]>([
    ['an absolute target', 404, 'GET', `${ORIGIN}/health`, page],
    ['no host', 403, 'GET', '/health', without(page, 'Host')],
    ['two hosts', 403, 'GET', '/health', set(page, 'Host', OWN, OWN)],
    ...['localhost:5173', 'evil.example:5173', '127.0.0.1', '127.0.0.1:5174'].map(
      (host): [string, Verdict, string, string, Headers] => [
        `host ${host}`,
        403,
        'GET',
        '/',
        set(page, 'Host', host),
      ],
    ),
    ...[
      'null',
      'https://127.0.0.1:5173',
      'http://localhost:5173',
      'http://127.0.0.1:5174',
      'http://evil.example',
    ].map((origin): [string, Verdict, string, string, Headers] => [
      `origin ${origin}`,
      403,
      'GET',
      '/',
      set(page, 'Origin', origin),
    ]),
    ['two origins', 403, 'GET', '/health', set(page, 'Origin', ORIGIN, ORIGIN)],
    ...['cross-site', 'same-site', 'none'].map(
      (site): [string, Verdict, string, string, Headers] => [
        `fetched ${site}`,
        403,
        'GET',
        '/health',
        set(page, 'Sec-Fetch-Site', site),
      ],
    ),
    ['no fetch site', 403, 'GET', '/health', without(page, 'Sec-Fetch-Site')],
    ['two fetch sites', 403, 'GET', '/health', set(page, 'Sec-Fetch-Site', 'same-origin', 'none')],
    ['a POST with no origin', 403, 'POST', '/query', without(post, 'Origin')],
    ['a preflight', 405, 'OPTIONS', '/query', post],
    ['HEAD of health', 405, 'HEAD', '/health', page],
    ['PUT of health', 405, 'PUT', '/health', page],
    ['GET of a query', 405, 'GET', '/query', page],
    ['a POST of a file', 405, 'POST', '/', post],
    ['no content type', 415, 'POST', '/query', without(post, 'Content-Type')],
    ...['text/plain', 'application/x-www-form-urlencoded', 'application/json; charset=utf-8'].map(
      (type): [string, Verdict, string, string, Headers] => [
        type,
        415,
        'POST',
        '/query',
        set(post, 'Content-Type', type),
      ],
    ),
    [
      'two content types',
      415,
      'POST',
      '/query',
      set(post, 'Content-Type', 'application/json', 'text/plain'),
    ],
    ['two lengths', 400, 'POST', '/query', set(post, 'Content-Length', '1', '1')],
    [
      'a length and chunks',
      400,
      'POST',
      '/query',
      [...post, ['Content-Length', '1'], ['Transfer-Encoding', 'chunked']],
    ],
  ])('refuses %s', (_, expected, method, target, headers) => {
    expect(verdict(method, target, headers)).toBe(expected);
  });

  it.each([
    '/',
    '/health?x',
    '/health/',
    '//health',
    '/%68ealth',
    '/./health',
    '/a/../health',
    '/Health',
    '/query?mode=read',
  ])('never forwards %s', (target) => {
    for (const method of ['GET', 'HEAD']) expect(verdict(method, target, page)).toBe('local');
    expect(verdict('POST', target, post)).toBe(405);
  });

  const others = ['/__open-in-editor', '/?x', '//', '/@vite/client', '/main.ts'];
  const asked = (headers: Headers) => others.map((target) => verdict('GET', target, headers));

  it('serves the rest only to a request that says it is no other site', () => {
    for (const site of ['none', 'same-origin']) {
      expect(asked(set(page, 'Sec-Fetch-Site', site))).toEqual(others.map(() => 'local'));
    }
    for (const sites of [
      [],
      ['same-site'],
      ['cross-site'],
      ['Same-Origin'],
      ['none, cross-site'],
      [''],
      ['same-origin', 'same-origin'],
    ]) {
      expect(asked(set(page, 'Sec-Fetch-Site', ...sites))).toEqual(others.map(() => 403));
    }
  });

  it('opens the page itself to a link from anywhere, and to a browser that says nothing', () => {
    for (const sites of [[], ['none'], ['same-origin'], ['same-site'], ['cross-site']]) {
      expect(verdict('GET', '/', set(page, 'Sec-Fetch-Site', ...sites))).toBe('local');
    }
    for (const sites of [['Same-Origin'], ['none, cross-site'], [''], ['none', 'none']]) {
      expect(verdict('GET', '/', set(page, 'Sec-Fetch-Site', ...sites))).toBe(403);
    }
  });
});

describe('the cancel route', () => {
  const to = '/query/cancel';

  it('forwards the POST of the page of this server', () => {
    expect(verdict('POST', to, post)).toBe('forward');
    const lower = post.map(([name, value]): [string, string] => [name.toLowerCase(), value]);
    expect(verdict('post', to, lower)).toBe('forward');
  });

  it.each<[string, Verdict, Headers]>([
    ...[
      'null',
      'https://127.0.0.1:5173',
      'http://localhost:5173',
      'http://127.0.0.1:5174',
      'http://evil.example',
    ].map((origin): [string, Verdict, Headers] => [origin, 403, set(post, 'Origin', origin)]),
    ['two origins', 403, set(post, 'Origin', ORIGIN, ORIGIN)],
    ['no origin', 403, without(post, 'Origin')],
    ['no fetch site', 403, without(post, 'Sec-Fetch-Site')],
    ...['cross-site', 'same-site', 'none'].map((site): [string, Verdict, Headers] => [
      `fetched ${site}`,
      403,
      set(post, 'Sec-Fetch-Site', site),
    ]),
    ['two fetch sites', 403, set(post, 'Sec-Fetch-Site', 'same-origin', 'same-origin')],
    ['another host', 403, set(post, 'Host', 'localhost:5173')],
    ['no host', 403, without(post, 'Host')],
    ['two hosts', 403, set(post, 'Host', OWN, OWN)],
    ['no content type', 415, without(post, 'Content-Type')],
    ...['text/plain', 'application/x-www-form-urlencoded', 'application/json; charset=utf-8'].map(
      (type): [string, Verdict, Headers] => [type, 415, set(post, 'Content-Type', type)],
    ),
    ['two content types', 415, set(post, 'Content-Type', 'application/json', 'application/json')],
    ['two lengths', 400, set(post, 'Content-Length', '1', '1')],
    ['a length and chunks', 400, [...post, ['Content-Length', '1'], ['Transfer-Encoding', 'x']]],
  ])('refuses a POST with %s', (_, expected, headers) => {
    expect(verdict('POST', to, headers)).toBe(expected);
  });

  it.each(['GET', 'HEAD', 'PUT', 'DELETE', 'OPTIONS'])('refuses %s', (method) => {
    expect(verdict(method, to, post)).toBe(405);
  });

  it.each([
    '/query/cancel/',
    '/query/cancel?x',
    '/query//cancel',
    '/Query/cancel',
    '/query/%63ancel',
    '/query/./cancel',
    '/query/x/../cancel',
    '/query/',
    '/query/other',
  ])('never forwards %s', (target) => {
    expect(verdict('GET', target, page)).toBe('local');
    expect(verdict('POST', target, post)).toBe(405);
  });

  it('takes a target that begins with two slashes for no route of its own', () => {
    expect(verdict('GET', '//query/cancel', page)).toBe('local');
    expect(verdict('POST', '//query/cancel', post)).toBe(405);
  });
});

describe('the schema route', () => {
  it('forwards the GET of the page of this server', () => {
    expect(verdict('GET', '/schema', page)).toBe('forward');
    expect(verdict('GET', '/schema', [...page, ['Origin', ORIGIN]])).toBe('forward');
  });

  it.each(['POST', 'HEAD', 'PUT', 'DELETE', 'OPTIONS'])('refuses %s', (method) => {
    expect(verdict(method, '/schema', post)).toBe(405);
  });

  it.each<[string, Headers]>([
    ['another site', set(page, 'Sec-Fetch-Site', 'cross-site')],
    ['no fetch site', without(page, 'Sec-Fetch-Site')],
    ['another origin', set(page, 'Origin', 'http://evil.example')],
    ['another host', set(page, 'Host', 'localhost:5173')],
  ])('refuses a GET from %s', (_, headers) => {
    expect(verdict('GET', '/schema', headers)).toBe(403);
  });

  it.each(['/schema?x', '/schema/', '//schema', '/%73chema', '/Schema', '/./schema'])(
    'never forwards %s',
    (target) => {
      expect(verdict('GET', target, page)).toBe('local');
      expect(verdict('POST', target, post)).toBe(405);
    },
  );
});

describe('the admin routes', () => {
  const measured: Headers = [...post, ['Content-Length', '2']];
  const bare = without(post, 'Content-Type');

  it('forwards the reads and the changes of the page of this server', () => {
    for (const target of [
      '/indexes',
      '/metrics',
      '/index-jobs/0',
      `/index-jobs/${'9'.repeat(20)}`,
    ]) {
      expect(verdict('GET', target, page)).toBe('forward');
    }
    expect(verdict('POST', '/indexes', post)).toBe('forward');
    expect(verdict('DELETE', '/indexes', measured)).toBe('forward');
    expect(verdict('delete', '/indexes', measured)).toBe('forward');
  });

  it.each<[string, string, string]>([
    ['/indexes', 'HEAD', 'PUT'],
    ['/indexes', 'PATCH', 'OPTIONS'],
    ['/metrics', 'POST', 'DELETE'],
    ['/metrics', 'HEAD', 'OPTIONS'],
    ['/index-jobs/7', 'POST', 'DELETE'],
    ['/index-jobs/7', 'HEAD', 'OPTIONS'],
  ])('refuses on %s the methods %s and %s', (target, ...methods) => {
    for (const method of methods) expect(verdict(method, target, measured)).toBe(405);
  });

  it.each<[string, Verdict, Headers]>([
    ['another origin', 403, set(measured, 'Origin', 'http://evil.example')],
    ['no origin', 403, without(measured, 'Origin')],
    ['another site', 403, set(measured, 'Sec-Fetch-Site', 'cross-site')],
    ['no fetch site', 403, without(measured, 'Sec-Fetch-Site')],
    ['another host', 403, set(measured, 'Host', 'localhost:5173')],
    ['no content type', 415, without(measured, 'Content-Type')],
    ['a form', 415, set(measured, 'Content-Type', 'text/plain')],
  ])('refuses a change with %s', (_, expected, headers) => {
    for (const method of ['POST', 'DELETE']) {
      expect(verdict(method, '/indexes', headers)).toBe(expected);
    }
  });

  it('refuses a DELETE whose length is not given', () => {
    expect(verdict('DELETE', '/indexes', post)).toBe(411);
    const chunked: Headers = [...post, ['Transfer-Encoding', 'chunked']];
    expect(verdict('DELETE', '/indexes', chunked)).toBe(411);
  });

  it.each(['/indexes', '/metrics', '/index-jobs/7'])('refuses a GET of %s from elsewhere', (to) => {
    expect(verdict('GET', to, set(page, 'Sec-Fetch-Site', 'same-site'))).toBe(403);
    expect(verdict('GET', to, set(bare, 'Origin', 'http://evil.example'))).toBe(403);
  });

  it.each([
    '/indexes?x',
    '/indexes/',
    '//indexes',
    '/%69ndexes',
    '/indexes/..',
    '/metrics?x',
    '/metrics/',
    '/index-jobs',
    '/index-jobs/',
    `/index-jobs/${'1'.repeat(21)}`,
    '/index-jobs/-1',
    '/index-jobs/1a',
    '/index-jobs/%31',
    '/index-jobs/1/',
    '/index-jobs/1/..',
    '/index-jobs/..',
    '/index-jobs/../query',
    '/index-jobs/1?x',
    '/index-jobs/1#x',
    '/index-jobs/1\n',
    '//index-jobs/1',
  ])('never forwards %j', (target) => {
    expect(verdict('GET', target, page)).toBe('local');
    expect(verdict('POST', target, post)).toBe(405);
    expect(verdict('DELETE', target, measured)).toBe(405);
  });
});
