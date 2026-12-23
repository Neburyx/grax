import { expect, it } from 'vitest';
import { closing } from '../../e2e/closing.ts';

it('closes all that was started, also when the start of something else fails', async () => {
  const origins: string[] = [];
  let closed = false;
  const failed = closing(async ({ listen, later }) => {
    for (const _ of [1, 2]) origins.push(await listen((_, response) => response.end()));
    later(async () => {
      // Not at once: the end has to wait for it.
      await new Promise((done) => setTimeout(done, 20));
      closed = true;
    });
    for (const origin of origins) expect((await fetch(origin)).status).toBe(200);
    throw new Error('no development server');
  });
  await expect(failed).rejects.toThrow('no development server');
  expect(closed).toBe(true);
  expect(origins).toHaveLength(2);
  for (const origin of origins) await expect(fetch(origin)).rejects.toThrow();
});

it.each([
  ['the body succeeds', false],
  ['the body fails', true],
])('waits for every closer and reports each failure when %s', async (_, fails) => {
  let closed = false;
  const body = new Error('the test');
  const failed = closing(async ({ later }) => {
    later(() => {
      throw new Error('at once');
    });
    later(() => Promise.reject(new Error('refused')));
    later(async () => {
      await new Promise((done) => setTimeout(done, 20));
      closed = true;
    });
    if (fails) throw body;
  });
  const error = await failed.then(
    () => expect.unreachable(),
    (reason: AggregateError) => reason,
  );
  expect(closed).toBe(true);
  const said = [...(fails ? ['the test'] : []), 'at once', 'refused'];
  expect(error.errors.map(({ message }) => message)).toEqual(said);
  expect(error.message).toBe(said.map((message) => `Error: ${message}`).join('\n'));
  expect(error.cause).toBe(fails ? body : undefined);
});
