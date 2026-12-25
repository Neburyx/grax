import { once } from 'node:events';
import { type IncomingMessage, request, type ServerResponse } from 'node:http';
import { PassThrough } from 'node:stream';
import { describe, expect, it, onTestFinished, vi } from 'vitest';
import { altering } from '../../e2e/altering.ts';
import { closing } from '../../e2e/closing.ts';

describe('the altering relay', () => {
  it('drops its own request when whoever asked leaves before the answer', async () => {
    await closing(async ({ listen }) => {
      let arrived = () => {};
      let left = () => {};
      const asked = new Promise<void>((done) => (arrived = done));
      const gone = new Promise<void>((done) => (left = done));
      // Never answers.
      const database = await listen((_, answer) => {
        answer.on('close', left);
        arrived();
      });
      const relay = await listen(altering(database, []));
      const asking = request(`${relay}/query`, { method: 'POST' }).on('error', () => {});
      asking.end('{}');
      await asked;
      asking.destroy();
      await gone;
    }, onTestFinished);
  });

  it('ends no answer it holds, and gives it no length', async () => {
    await closing(async ({ listen }) => {
      const sent = '{"format_version":3}\n';
      const database = await listen((_, answer) => {
        answer.writeHead(200, { 'Content-Length': sent.length }).end(sent);
      });
      const relay = await listen(altering(database, ['answer-held']));
      const asking = request(`${relay}/query`, { method: 'POST' });
      asking.end('{}');
      const [answer] = (await once(asking, 'response')) as [IncomingMessage];
      let ended = false;
      answer.on('end', () => (ended = true)).on('error', () => {});
      const [first] = await once(answer, 'data');
      expect(String(first)).toBe('{"format_version":4}\n');
      expect(answer.headers['content-length']).toBeUndefined();
      // Another round to the relay and back, after which an ending would have been here.
      await (await fetch(`${relay}/other`, { signal: AbortSignal.timeout(10_000) })).text();
      expect(ended).toBe(false);
      asking.destroy();
    }, onTestFinished);
  });

  it('begins no request for one who has left', async () => {
    const incoming = Object.assign(new PassThrough(), { url: '/query', headers: {} });
    const send = vi.fn();
    altering(
      // Never asked.
      'http://database.invalid',
      [],
      send,
    )(incoming as unknown as IncomingMessage, { destroyed: true } as ServerResponse);
    const ended = once(incoming, 'end');
    incoming.end('{}');
    await ended;
    expect(send).not.toHaveBeenCalled();
  });
});
