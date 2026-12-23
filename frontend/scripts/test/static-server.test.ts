import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { request } from 'node:http';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { closing } from '../../e2e/closing.ts';
import { staticServer } from '../../e2e/static-server.ts';
import { REPOSITORY } from '../repository.ts';

it('logs of a database request only what was let through, and never its statement', async () => {
  await closing(async ({ listen, later }) => {
    const results = join(REPOSITORY, 'target/frontend/test-results');
    mkdirSync(results, { recursive: true });
    const folder = mkdtempSync(join(results, 'site-'));
    later(async () => rmSync(folder, { recursive: true }));
    writeFileSync(join(folder, 'index.html'), '');
    const upstream = await listen((incoming, answer) => {
      // Its own cache rule, which the test server replaces and does not add to.
      incoming.resume().on('end', () => {
        answer.writeHead(200, { 'Cache-Control': 'max-age=60' }).end('{}');
      });
    });
    const site = await staticServer(folder, upstream);
    later(() => site.close());
    const headers = { accept: 'application/x-ndjson', contentType: 'application/json' };
    const post = async (body: string, origin = site.origin, accept = headers.accept) => {
      const outgoing = request(`${site.origin}/query`, {
        method: 'POST',
        agent: false,
        headers: {
          Origin: origin,
          'Sec-Fetch-Site': 'same-origin',
          'Content-Type': headers.contentType,
          Accept: accept,
        },
      });
      outgoing.end(body);
      const [answer] = await once(outgoing, 'response');
      await once(answer.resume(), 'end');
      return site.log.at(-1)?.sent;
    };
    const cancel = async (body: string) => {
      const answer = await fetch(`${site.origin}/query/cancel`, {
        method: 'POST',
        headers: {
          Origin: site.origin,
          'Sec-Fetch-Site': 'same-origin',
          'Content-Type': headers.contentType,
        },
        body,
      });
      await answer.arrayBuffer();
      return site.log.at(-1)?.sent;
    };
    // Of a cancel: whose it is, by the name it has there, and nothing else it holds.
    const whose = { format_version: 2, handle: 'AAAAAAAAAAAAAAAAAAAAAA', statement: 'secret' };
    expect(await cancel(JSON.stringify(whose))).toEqual({
      // What `fetch` asks for by itself: not a kind that the log knows.
      accept: 'other',
      contentType: 'application/json',
      handle: 'AAAAAAAAAAAAAAAAAAAAAA',
      version: 2,
    });
    expect(await cancel('{"handle":"RETURN secret","format_version":2}')).toMatchObject({
      handle: 'other',
    });
    const body = JSON.stringify({
      query_handle: 'AAAAAAAAAAAAAAAAAAAAAA',
      statement: 'RETURN secret',
      mode: 'read',
      framing: 'ndjson',
      format_version: 2,
    });
    /** What every answer that is not a file says, whoever made it. */
    const notAFile = (headers: Headers) => [
      headers.get('cache-control'),
      headers.get('x-content-type-options'),
      headers.get('cross-origin-resource-policy'),
    ];
    const guarded = ['no-store', 'nosniff', 'same-origin'];
    const asked = (path: string, site_: string) =>
      fetch(`${site.origin}${path}`, { headers: { 'Sec-Fetch-Site': site_ } });
    expect(notAFile((await asked('/health', 'same-origin')).headers)).toEqual(guarded);
    const refused = await asked('/health', 'cross-site');
    expect([refused.status, notAFile(refused.headers)]).toEqual([403, guarded]);
    const gone = await asked('/gone', 'same-origin');
    expect([gone.status, notAFile(gone.headers)]).toEqual([404, guarded]);
    let reached = 0;
    // A database server of the test's own that hangs up before it answers.
    const broken = await listen((incoming) => {
      reached += 1;
      incoming.socket.destroy();
    });
    const nobody = await staticServer(folder, broken);
    later(() => nobody.close());
    const failed = await fetch(`${nobody.origin}/health`, {
      headers: { 'Sec-Fetch-Site': 'same-origin' },
    });
    expect([reached, failed.status, notAFile(failed.headers)]).toEqual([1, 502, guarded]);
    expect(await post(body)).toEqual({
      ...headers,
      handle: 'AAAAAAAAAAAAAAAAAAAAAA',
      mode: 'read',
      framing: 'ndjson',
      version: 2,
    });
    const asking = async (deadline: unknown) =>
      (await post(JSON.stringify({ requested_deadline: deadline })))?.timeoutMs;
    expect(await asking(null)).toBeNull();
    expect(await asking({ timeout_ms: 40_000 })).toBe(40_000);
    for (const unknown of [
      'secret',
      ['secret'],
      { timeout_ms: 'secret' },
      { timeout_ms: 1, statement: 'secret' },
    ]) {
      expect(await asking(unknown)).toBe('other');
    }
    expect(JSON.stringify(site.log)).not.toContain('secret');
    const health = await fetch(`${site.origin}/health`, {
      headers: { 'Sec-Fetch-Site': 'same-origin' },
    });
    expect([health.status, site.log.at(-1)?.sent]).toEqual([200, undefined]);
    expect(await post(body, 'http://elsewhere.test')).toBeUndefined();
    expect(site.log.at(-1)?.status).toBe(403);
    const text = 'RETURN secret';
    const members = (handle: unknown, mode: unknown, framing: unknown, version: unknown) =>
      JSON.stringify({ query_handle: handle, mode, framing, format_version: version });
    const other = { handle: 'other', mode: 'other', framing: 'other', version: 'other' };
    for (const bad of [
      members(text, text, text, text),
      members(['AAAAAAAAAAAAAAAAAAAAAA'], [text], { text }, -1),
      members('AAAAAAAAAAAAAAAAAAAAAB', 'Read', null, 1.5),
      members(null, null, null, 2 ** 32),
    ]) {
      expect(await post(bad)).toStrictEqual({ ...headers, ...other });
    }
    for (const version of [0, 2 ** 32 - 1]) {
      expect(await post(members(undefined, 'auto', 'json', version))).toMatchObject({
        mode: 'auto',
        framing: 'json',
        version,
      });
    }
    // What is too long or no JSON object leaves only the headers.
    for (const unread of [body + ' '.repeat(4 * 1024 * 1024), text, 'null']) {
      expect(await post(unread)).toStrictEqual(headers);
    }
    expect(await post(body, site.origin, `text/${text}`)).toMatchObject({ accept: 'other' });
    expect(JSON.stringify(site.log)).not.toContain('secret');
  });
});
