import { afterEach, describe, expect, it, vi } from 'vitest';
import { cancel } from '../src/cancel.ts';
import { execute } from '../src/execute.ts';
import { request } from '../src/request.ts';
import { readSchema } from '../src/schema.ts';
import { HANDLE } from './harness.ts';

afterEach(() => vi.unstubAllGlobals());

function serve(answer = new Response('{}')) {
  const asked = vi.fn(async (_path: string, _init: RequestInit) => answer);
  vi.stubGlobal('fetch', asked);
  return asked;
}

const signal = () => new AbortController().signal;
/** What goes with every request. */
const always = { cache: 'no-store', redirect: 'error', credentials: 'omit' };

describe('the request function', () => {
  it('sends what it was given, with the three rules, and hands back the answer unread', async () => {
    const answer = new Response('rows');
    const asked = serve(answer);
    const init = { method: 'POST', headers: { Accept: 'a' }, body: 'b', signal: signal() };
    const got = await request('/query', init);
    expect(got).toBe(answer);
    expect(got.bodyUsed).toBe(false);
    expect(asked.mock.calls).toStrictEqual([['/query', { ...init, ...always }]]);
    expect(asked.mock.calls[0]?.[1].signal).toBe(init.signal);
  });

  it.each(['/index-jobs/3', '/auth/sign-in'] as const)('sends to %s', async (path) => {
    const asked = serve();
    await request(path, {});
    expect(asked.mock.calls).toStrictEqual([[path, always]]);
  });

  it('lets no caller change the rules', async () => {
    const asked = serve();
    const init = { cache: 'force-cache', redirect: 'follow', credentials: 'include' } as const;
    await request('/schema', init as object);
    expect(asked.mock.calls).toStrictEqual([['/schema', always]]);
  });

  it.each(['//host/query', '/\\host', '/\t/host', '/', 'https://host/query', 'query'])(
    'refuses, unsent, what is not a path of this origin: %j',
    async (path) => {
      const asked = serve();
      await expect(request(path as `/${string}`, {})).rejects.toThrow(TypeError);
      expect(asked).not.toHaveBeenCalled();
    },
  );
});

describe('each request of the client, with all of its options', () => {
  it('reads the schema so', async () => {
    const asked = serve();
    await readSchema();
    expect(asked.mock.calls).toStrictEqual([
      ['/schema', { signal: expect.any(AbortSignal), ...always }],
    ]);
  });

  it('asks for a cancel so', async () => {
    const asked = serve();
    await cancel(HANDLE, signal());
    expect(asked.mock.calls).toStrictEqual([
      [
        '/query/cancel',
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: `{"format_version":3,"handle":"${HANDLE}","control":{"reserved":{}}}`,
          signal: expect.any(AbortSignal),
          ...always,
        },
      ],
    ]);
  });

  it('sends a statement so, from the worker', async () => {
    const asked = serve();
    const start = { type: 'start', runId: 1, queryHandle: HANDLE, body: 'the body' } as const;
    await execute(start, signal(), () => {});
    expect(asked.mock.calls).toStrictEqual([
      [
        '/query',
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json', Accept: 'application/x-ndjson' },
          body: 'the body',
          signal: expect.any(AbortSignal),
          ...always,
        },
      ],
    ]);
  });
});
