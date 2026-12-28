import { beforeEach, describe, expect, it, vi } from 'vitest';
import { list, serve, settle } from './admin-server.ts';

const asked = { label: 'Person', property: 'name', indexId: 1, generation: 1 };

async function after(answer: () => Response) {
  let now = list(['Person']);
  const sent = serve((request) => (request === 'GET /indexes' ? now : answer()));
  const indexes = await import('../src/state/indexes.ts');
  await indexes.read();
  return {
    indexes,
    sent,
    async reads(next: Response) {
      now = next;
      await indexes.read();
    },
  };
}

beforeEach(() => vi.resetModules());

describe('a drop asked about one index', () => {
  it.each([
    ['gone', list()],
    ['made again', list(['Person', 2, 1])],
    ['of another generation', list(['Person', 1, 2])],
    ['being dropped', list(['Person', 1, 1, 'dropping'])],
  ])('is not sent once the list shows it %s', async (_, next) => {
    const { indexes, sent, reads } = await after(() => list());
    await reads(next);
    expect(indexes.replaced(asked)).toBe(true);
    await indexes.drop(asked);
    await settle();
    expect(sent.filter((request) => request.startsWith('DELETE'))).toEqual([]);
    expect(indexes.getDrop(asked)?.state).toBe('changed');
  });

  it('may still be sent where the list could not be read since', async () => {
    const { indexes, sent, reads } = await after(() => list());
    await reads(new Response('', { status: 500 }));
    expect(indexes.replaced(asked)).toBe(false);
    expect(indexes.lastReadAt()).toBeTypeOf('number');
    await indexes.drop(asked);
    expect(sent).toContain('DELETE /indexes');
  });

  it('is not offered for a name that no request carries', async () => {
    const { indexes } = await after(() => list());
    expect(indexes.sendable(asked)).toBe(true);
    expect(indexes.sendable({ label: 'MATCH', property: 'n' })).toBe(true);
    expect(indexes.sendable({ label: 'two words', property: 'n' })).toBe(false);
    expect(indexes.sendable({ label: 'Person', property: '1st' })).toBe(false);
  });
});
