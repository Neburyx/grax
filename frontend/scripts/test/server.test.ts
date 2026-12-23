import { type ChildProcess, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import type { RequestListener } from 'node:http';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { closing } from '../../e2e/closing.ts';
import {
  childState,
  freePort,
  health,
  listens,
  type Options,
  startServer,
} from '../../e2e/server.ts';
import { REPOSITORY, WORKSPACE } from '../repository.ts';

const spawned = vi.hoisted((): ChildProcess[] => []);
// Only so that a test can reach the pipes of a child.
vi.mock('node:child_process', async (original) => {
  const real = await original<typeof import('node:child_process')>();
  const spawn = (...args: Parameters<typeof real.spawn>) => {
    spawned.push(real.spawn(...args));
    return spawned.at(-1) as ChildProcess;
  };
  return { ...real, spawn };
});

// Stands in for the database server: its way of running is the argument before the usual two.
const FAKE = `
const { mkdirSync } = require('node:fs');
const [mode, database, address] = process.argv.slice(2);
const [host, port] = address.split(':');
mkdirSync(database);
if (mode === 'fail') { console.error('Error: no good ' + database, require('node:os').homedir()); process.exit(1); }
const server = require('node:http').createServer((_, answer) => answer.end('{}'));
server.on('error', (error) => { console.error('Error: AddrInUse ' + error.code); process.exit(1); });
if (mode !== 'silent') server.listen(Number(port), host);
else setInterval(() => {}, 1000);
if (mode === 'stubborn') process.on('SIGTERM', () => {});
`;

let folder = '';
let fake = '';
beforeAll(() => {
  const results = join(REPOSITORY, 'target/frontend/test-results');
  mkdirSync(results, { recursive: true });
  folder = mkdtempSync(join(results, 'harness-'));
  fake = join(folder, 'fake.cjs');
  writeFileSync(fake, FAKE);
  writeFileSync(join(folder, 'lsof'), '#!/bin/sh\nexec /bin/sleep 30\n', { mode: 0o755 });
});
afterAll(() => {
  if (folder) rmSync(folder, { recursive: true, force: true });
});

const alive = (pid: number) => spawnSync('kill', ['-0', String(pid)]).status === 0;
const databases = () => readdirSync(join(folder, 'db'));
/** Longer than any tool takes, also on a loaded machine: no test is about how fast one is. */
const AMPLE = 60_000;
const LIMITS = { ready: AMPLE, request: AMPLE, stop: 200 };
const start = (mode: string, more: Partial<Options> = {}) =>
  startServer({
    command: [process.execPath, fake, mode],
    parent: join(folder, 'db'),
    limits: LIMITS,
    ...more,
  });
/** Time that passes only when a test says so, or all at once when the harness pauses: one look. */
function clock() {
  let at = 0;
  const pass = (ms: number) => {
    at += ms;
  };
  return { now: () => at, pass, pause: async () => pass(AMPLE) };
}
const RUNNING = 'running (state S, CPU 0:00.01)';

describe('server harness', { timeout: 3 * AMPLE }, () => {
  it.each(['ok', 'stubborn'])(
    'waits for a server (%s) to end before it deletes its database',
    async (mode) => {
      let pid = 0;
      let aliveAtDelete: boolean | undefined;
      const server = await start(mode, {
        remove: (directory) => {
          aliveAtDelete = alive(pid);
          rmSync(directory, { recursive: true });
        },
      });
      pid = server.pid;
      expect(existsSync(join(server.directory, 'db'))).toBe(true);
      await server.stop();
      expect([aliveAtDelete, alive(pid), databases()]).toEqual([false, false, []]);
    },
  );

  it('leaves alone what holds its port, and tries another', async () => {
    const port = await freePort();
    const other = spawn(process.execPath, [
      '-e',
      `require('node:http').createServer((_, a) => a.end('{}')).listen(${port}, '127.0.0.1', () => console.log('up'))`,
    ]);
    try {
      await once(other.stdout, 'data');
      const ports = [port, await freePort()];
      const server = await start('ok', { port: async () => ports.shift() ?? 0 });
      expect(server.origin).not.toContain(`:${port}`);
      await server.stop();
      // Also when it never gets a port of its own.
      await expect(start('ok', { port: async () => port })).rejects.toThrow('AddrInUse');
      expect(alive(other.pid ?? 0)).toBe(true);
      expect((await fetch(`http://127.0.0.1:${port}`)).ok).toBe(true);
      expect(databases()).toEqual([]);
    } finally {
      other.kill();
    }
  });

  it('does not take the answer of another for its own', async () => {
    const port = await freePort();
    const other = spawn(process.execPath, [fake, 'ok', join(folder, 'taken'), `127.0.0.1:${port}`]);
    try {
      await expect
        .poll(() =>
          fetch(`http://127.0.0.1:${port}`).then(
            (a) => a.ok,
            () => false,
          ),
        )
        .toBe(true);
      const one = { port: async () => port, clock: clock() };
      await expect(start('silent', one)).rejects.toThrow('last: not listening;');
      expect([alive(other.pid ?? 0), databases()]).toEqual([true, []]);
    } finally {
      other.kill();
    }
  });

  it('tries once, and deletes, when the server fails for another reason', async () => {
    let tries = 0;
    const port = async () => {
      tries += 1;
      return freePort();
    };
    const { message } = await start('fail', { port }).then(
      () => new Error('started'),
      (error: Error) => error,
    );
    // What the server said is quoted, without the folders it names.
    expect(message).toContain('no good <folder>/db ~');
    expect(message).toContain('child ended with 1');
    expect(message).not.toContain(homedir());
    expect([tries, databases()]).toEqual([1, []]);
  });

  const taken = (directory: string) => writeFileSync(join(directory, 'db'), 'data');
  it.each<[string, Partial<Options>, string]>([
    ['meets a database it did not make', { prepare: taken }, 'there is a database'],
    ['cannot have a port', { port: () => Promise.reject(new Error('no port')) }, 'no port'],
    ['cannot start the server', { command: [''] }, 'file'],
  ])('leaves no folder when it %s', async (_, options, said) => {
    await expect(start('ok', options)).rejects.toThrow(said);
    expect(databases()).toEqual([]);
  });

  it.each<[boolean | undefined, string, string]>([
    [false, '', 'not listening'],
    [undefined, '', 'lsof gave no answer'],
    [true, '/health answered 500', '/health answered 500'],
    [true, '/health failed', '/health failed'],
    [true, '/health gave no answer in time', '/health gave no answer in time'],
  ])('says how long it looked and what it saw last (%s %s)', async (held, unwell, seen) => {
    const given = { owns: () => held, ask: async () => unwell, state: () => RUNNING };
    await expect(start('silent', { ...given, clock: clock() })).rejects.toThrow(
      `not ready in time: waited 60.0 s, 1 probes, last: ${seen}; child ${RUNNING}, stopped in 0.0 s\n`,
    );
    expect(databases()).toEqual([]);
  });

  /** A start looked at once, with what the looks say and how much time each of them takes. */
  async function lookedOnce(
    looks: [took: number, held: boolean][],
    asked: [took: number, unwell: string],
  ) {
    const time = clock();
    const limits = { owns: [] as number[], ask: [] as number[] };
    let looked = 0;
    const owns = (_: number, __: number, limit: number) => {
      limits.owns.push(limit);
      const [took, held] = looks[looked++] ?? [0, false];
      time.pass(took);
      return held;
    };
    const ask = async (_: string, limit: number) => {
      limits.ask.push(limit);
      time.pass(asked[0]);
      return asked[1];
    };
    const { message } = await start('silent', { owns, ask, clock: time }).then(
      () => new Error('started'),
      (error: Error) => error,
    );
    expect(databases()).toEqual([]);
    return { said: message.split('last: ')[1]?.split(';')[0], limits };
  }
  const LATE = 'confirmed only after the time was up';

  it.each<[string, Parameters<typeof lookedOnce>, object]>([
    [
      'does not count a server that lost its port by the time of the answer',
      [
        [
          [1_000, true],
          [0, false],
        ],
        [2_000, ''],
      ],
      {
        said: 'not listening',
        limits: { owns: [AMPLE, AMPLE - 3_000], ask: [AMPLE - 1_000] },
      },
    ],
    [
      'gives a question only the time that is left',
      [[[AMPLE - 500, true]], [500, '/health gave no answer in time']],
      { said: '/health gave no answer in time', limits: { owns: [AMPLE], ask: [500] } },
    ],
    [
      'does not count a server confirmed only after the time is up',
      [
        [
          [0, true],
          [AMPLE, true],
        ],
        [0, ''],
      ],
      { said: LATE, limits: { owns: [AMPLE, AMPLE], ask: [AMPLE] } },
    ],
    [
      'asks no /health with the time all but up',
      [[[AMPLE - 50, true]], [0, '']],
      { said: 'no look finished', limits: { owns: [AMPLE], ask: [] } },
    ],
    [
      'asks no second lsof with the time all but up',
      [[[0, true]], [AMPLE - 50, '']],
      { said: 'no look finished', limits: { owns: [AMPLE], ask: [AMPLE] } },
    ],
  ])('%s', async (_, look, result) => {
    expect(await lookedOnce(...look)).toEqual(result);
  });

  const broken = () => {
    throw new Error('broken look');
  };
  /** The look that is made of a server that was not ready fails: its clock, or its child's state. */
  it.each<[string, () => Partial<Options>]>([
    ['the diagnosis', () => ({ clock: clock(), state: broken })],
    [
      'the clock after it',
      () => {
        const time = clock();
        let armed = false;
        const state = () => {
          armed = true;
          return RUNNING;
        };
        return { clock: { ...time, now: () => (armed ? broken() : time.now()) }, state };
      },
    ],
    [
      'the diagnosis, and the cleanup after it,',
      () => ({
        clock: clock(),
        state: broken,
        remove: (directory: string) => {
          rmSync(directory, { recursive: true });
          throw new Error('no removal');
        },
      }),
    ],
  ])('stops and deletes, and says what failed, when %s fails', async (_, options) => {
    await expect(start('silent', options())).rejects.toThrow('broken look');
    const child = spawned.at(-1) as ChildProcess;
    expect([alive(child.pid ?? 0), databases()]).toEqual([false, []]);
  });

  it('outlives an error of a pipe to the server', async () => {
    const server = await start('ok');
    const { stdout, stderr } = spawned.at(-1) as ChildProcess;
    for (const pipe of [stdout, stderr]) pipe?.emit('error', new Error('broken'));
    await server.stop();
    expect(databases()).toEqual([]);
  });

  const noLook = () => {
    throw new Error('no look');
  };
  it.each([
    ['no longer holds its port', () => false],
    ['no look', noLook],
  ])('stops and deletes, and says %s, when stopping', async (said, atStop) => {
    let stopping = false;
    const limits: number[] = [];
    const owns = (_: number, __: number, limit: number) => {
      if (!stopping) return true;
      limits.push(limit);
      return atStop();
    };
    const server = await start('ok', { owns });
    stopping = true;
    await expect(server.stop()).rejects.toThrow(said);
    expect(limits).toEqual([LIMITS.stop + LIMITS.request]);
    expect([alive(server.pid), databases()]).toEqual([false, []]);
  });

  it('says that the server ended by itself, and still deletes', async () => {
    const server = await start('ok');
    process.kill(server.pid, 'SIGKILL');
    await expect.poll(() => alive(server.pid)).toBe(false);
    await expect(server.stop()).rejects.toThrow('ended by itself');
    expect(databases()).toEqual([]);
  });

  it('stops and deletes when lsof is not there', async () => {
    const { PATH } = process.env;
    process.env.PATH = '';
    try {
      await expect(start('ok')).rejects.toThrow('lsof is needed');
    } finally {
      process.env.PATH = PATH;
    }
    expect(databases()).toEqual([]);
  });

  it.each([
    ['SIGINT', ''],
    ['SIGTERM', ''],
    ['exit', 'process.exit(0);'],
  ])('stops the server on %s, deleting only after it has gone', async (way, last) => {
    const script = `
      import { startServer } from ${JSON.stringify(join(WORKSPACE, 'e2e/server.ts'))};
      const server = await startServer(${JSON.stringify({
        command: [process.execPath, fake, 'stubborn'],
        parent: join(folder, 'db'),
        limits: LIMITS,
      })});
      console.log(server.pid);
      setTimeout(() => { ${last} }, 100);
    `;
    const runner = spawn(process.execPath, ['--input-type=module-typescript', '-e', script]);
    const exit = once(runner, 'exit');
    const [line] = await once(runner.stdout, 'data');
    if (!last) runner.kill(way as NodeJS.Signals);
    const [, signal] = await exit;
    await expect.poll(() => alive(Number(line))).toBe(false);
    // An abrupt end cannot wait for the server, so its folder stays.
    expect([signal, databases().length]).toEqual(last ? [null, 1] : [way, 0]);
    for (const left of databases()) rmSync(join(folder, 'db', left), { recursive: true });
  });
});

/** The looks themselves, with the real tools and the real clock. */
describe('looks', { timeout: 3 * AMPLE }, () => {
  it('finds by lsof who is listening, and who is not', async () => {
    await closing(async ({ listen }) => {
      const port = Number(new URL(await listen((_, answer) => answer.end())).port);
      expect(listens(port, process.pid, AMPLE)).toBe(true);
      expect(listens(port, process.ppid, AMPLE)).toBe(false);
    });
  });

  it('says nothing of an lsof that does not answer in its time', () => {
    const { PATH } = process.env;
    // Stands in for lsof with one that sleeps far past the limit.
    process.env.PATH = folder;
    try {
      expect(listens(1, process.pid, 200)).toBeUndefined();
    } finally {
      process.env.PATH = PATH;
    }
  });

  it('sees by ps a child that runs, and by itself one that has ended', async () => {
    const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)']);
    const gone = once(child, 'close');
    try {
      expect(childState(child, AMPLE)).toMatch(/^running \(state \S+, CPU [\d:.]+\)$/);
    } finally {
      child.kill('SIGKILL');
      await gone;
    }
    expect(childState(child)).toBe('ended with SIGKILL');
  });

  it.each<[string, RequestListener, number, string]>([
    ['well', (_, answer) => answer.end('{}'), AMPLE, ''],
    ['unwell', (_, answer) => answer.writeHead(500).end(), AMPLE, '/health answered 500'],
    ['dropping', (_, answer) => answer.destroy(), AMPLE, '/health failed'],
    // Never answered, so that the limit is over however fast the machine is.
    ['silent', () => {}, 200, '/health gave no answer in time'],
  ])('asks a %s server for its health', async (_, listener, limit, said) => {
    await closing(async ({ listen }) => {
      expect(await health(await listen(listener), limit)).toBe(said);
    });
  });
});
