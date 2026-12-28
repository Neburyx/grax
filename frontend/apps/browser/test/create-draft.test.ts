import { beforeEach, describe, expect, it, vi } from 'vitest';
import { list, refused, schema, serve, settle, taken } from './admin-server.ts';

async function page() {
  let answer: (response: Response) => void = () => {};
  const sent = serve((request) => {
    if (request === 'GET /schema') return schema();
    if (request === 'GET /indexes') return list();
    return new Promise((done) => {
      answer = done;
    });
  });
  const jobs = await import('../src/state/index-jobs.ts');
  jobs.write({ label: 'Person', property: 'name' });
  return {
    jobs,
    sent,
    async create(between: () => void, response: Response) {
      const sending = jobs.create('Person', 'name');
      between();
      answer(response);
      await sending;
      await settle();
    },
  };
}

const reads = (sent: string[]) => sent.filter((request) => request === 'GET /schema').length;

beforeEach(() => vi.resetModules());

describe('a create that was taken', () => {
  it('empties a form that was not touched since, and reads the schema once', async () => {
    const { jobs, sent, create } = await page();
    await create(() => {}, taken(1));
    expect(jobs.get().draft).toEqual({ label: '', property: '' });
    expect(reads(sent)).toBe(1);
  });

  it('leaves what was typed since, though it reads the same', async () => {
    const { jobs, create } = await page();
    await create(() => jobs.write({ label: 'Person ', property: 'name' }), taken(1));
    expect(jobs.get().draft.label).toBe('Person ');
  });
});

describe('a create that was refused', () => {
  it('leaves the form and the schema as they are', async () => {
    const { jobs, sent, create } = await page();
    await create(() => {}, refused());
    expect(jobs.get().draft.label).toBe('Person');
    expect(reads(sent)).toBe(0);
  });
});
