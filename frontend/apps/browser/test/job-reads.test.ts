import { beforeEach, describe, expect, it, vi } from 'vitest';
import { job, serve, settle } from './admin-server.ts';

const answer = { kind: 'accepted', indexId: 1, generation: 1, state: 'building' } as const;

async function following(count: number) {
  /** The reads that wait for their answers, oldest first. */
  const waiting: { id: number; done: (response: Response) => void }[] = [];
  const sent = serve(
    (request) =>
      new Promise((done) => {
        waiting.push({ id: Number(request.split('/').at(-1)), done });
      }),
  );
  const jobs = await import('../src/state/index-jobs.ts');
  for (let id = 0; id < count; id += 1) {
    jobs.follow({ kind: 'create', label: 'L', property: 'name', answer: { ...answer, jobId: id } });
  }
  return {
    jobs,
    sent,
    waiting,
    async end(state: string) {
      const one = waiting.shift();
      one?.done(job(one.id, 'L', state));
      await settle();
    },
  };
}

beforeEach(() => vi.resetModules());

describe('the reads of jobs', () => {
  it('are four at a time at most, and each job once', async () => {
    const { jobs, sent, waiting, end } = await following(10);
    const round = jobs.readJobs();
    await settle();
    expect(waiting).toHaveLength(jobs.MAX_JOB_READS);
    // As after the page is left and opened again, with those still on their way.
    void jobs.readJobs();
    await settle();
    expect(sent).toHaveLength(4);
    while (waiting.length > 0) await end('online');
    await round;
    expect(new Set(sent).size).toBe(10);
    expect(sent).toHaveLength(10);
  });

  it('have no second read of a job on its way, so none ends after a newer one', async () => {
    const { jobs, sent, end } = await following(1);
    const first = jobs.readJobs();
    const second = jobs.readJobs();
    await end('online');
    await Promise.all([first, second]);
    await jobs.readJobs();
    expect(sent).toHaveLength(1);
    expect(jobs.get().jobs[0]?.state).toBe('online');
  });

  it('keep no more than a hundred ended jobs, and every running one', async () => {
    const { jobs } = await following(0);
    for (let id = 0; id < 150; id += 1) {
      const state = id < 30 ? 'building' : 'online';
      jobs.follow({
        kind: 'create',
        label: 'L',
        property: 'name',
        answer: { ...answer, jobId: id, state },
      });
    }
    expect(jobs.get().jobs.filter(jobs.running)).toHaveLength(30);
    expect(jobs.get().jobs).toHaveLength(30 + jobs.MAX_ENDED_JOBS);
  });
});
