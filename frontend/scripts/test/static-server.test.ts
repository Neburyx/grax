import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { closing } from '../../e2e/closing.ts';
import { staticServer } from '../../e2e/static-server.ts';

it('logs of a database request only what was let through, and never its statement', async () => {
  await closing(async ({ listen, later }) => {
    const folder = mkdtempSync(join(tmpdir(), 'site-'));
    later(async () => rmSync(folder, { recursive: true }));
    writeFileSync(join(folder, 'index.html'), '');
    const upstream = await listen((incoming, answer) => {
      incoming.resume().on('end', () => answer.end('{}'));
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
    const body = JSON.stringify({
      query_handle: 'AAAAAAAAAAAAAAAAAAAAAA',
      statement: 'RETURN secret',
      mode: 'read',
      framing: 'ndjson',
      format_version: 2,
    });
    expect(await post(body)).toEqual({
      ...headers,
      handle: 'AAAAAAAAAAAAAAAAAAAAAA',
      mode: 'read',
      framing: 'ndjson',
      version: 2,
    });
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
