import { type ChildProcess, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { freePort, type Options, startServer } from '../../e2e/server.ts';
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
const server = require('node:http').createServer((_, answer) => {
  if (mode === 'slow') return setTimeout(() => answer.end('{}'), 8000);
  // Gives up its port once it has answered, and stays alive.
  if (mode === 'leaves') return answer.end('{}', () => server.close(() => setInterval(() => {}, 1000)));
  if (mode === 'drops') return answer.destroy();
  answer.statusCode = mode === 'unwell' ? 500 : 200;
  answer.end('{}');
});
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
const start = (mode: string, more: Partial<Options> = {}) =>
  startServer({
    command: [process.execPath, fake, mode],
    parent: join(folder, 'db'),
    limits: { ready: 20_000, request: 2_000, stop: 200 },
    ...more,
  });

describe('server harness', { timeout: 60_000 }, () => {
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
      const limits = { ready: 500, request: 200, stop: 200 };
      await expect(start('silent', { port: async () => port, limits })).rejects.toThrow(
        'not ready',
      );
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

  const SHORT = { ready: 1_500, request: 5_000, stop: 200 };
  const taken = (directory: string) => writeFileSync(join(directory, 'db'), 'data');
  it.each<[string, string, Partial<Options>, string]>([
    ['meets a database it did not make', 'ok', { prepare: taken }, 'there is a database'],
    ['cannot have a port', 'ok', { port: () => Promise.reject(new Error('no port')) }, 'no port'],
    ['cannot start the server', 'ok', { command: [''] }, 'file'],
    ['loses its port by the time of the answer', 'leaves', { limits: SHORT }, 'not ready'],
  ])('leaves no folder when it %s', async (_, mode, options, said) => {
    await expect(start(mode, options)).rejects.toThrow(said);
    expect(databases()).toEqual([]);
  });

  it.each([
    ['silent', 'not listening'],
    ['unwell', '/health answered 500'],
    ['drops', '/health failed'],
    ['slow', '/health gave no answer in time'],
  ])('says of a %s server how long it looked and what it saw last', async (mode, seen) => {
    const said = new RegExp(
      `not ready in time: waited \\d+\\.\\d s, [1-9]\\d* probes, last: ${seen}; ` +
        'child running \\(state \\S+, CPU [\\d:.]+\\), stopped in \\d+\\.\\d s\n',
    );
    await expect(start(mode, { limits: SHORT })).rejects.toThrow(said);
    expect(databases()).toEqual([]);
  });

  it('cuts a question short when the time to be ready is up', async () => {
    const began = Date.now();
    await expect(start('slow', { limits: SHORT })).rejects.toThrow('not ready');
    expect(Date.now() - began).toBeLessThan(4_000);
  });

  it('does not count a server confirmed as its own only after the time is up', async () => {
    vi.stubGlobal('fetch', async () => ({ ok: true }));
    let asked = 0;
    const owns = () => {
      asked += 1;
      if (asked === 2) Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 2_000);
      return true;
    };
    try {
      await expect(start('ok', { owns, limits: SHORT })).rejects.toThrow('not ready');
    } finally {
      vi.unstubAllGlobals();
    }
  });

  const wait = (ms: number) => Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, ms);
  it.each<[string, 'lsof' | 'health', number[], string]>([
    ['no /health', 'lsof', [1, 0], 'no look finished'],
    ['no second lsof', 'health', [1, 1], 'no look finished'],
  ])('asks %s with the time all but up', async (_, slow, asked, last) => {
    let looks = 0;
    const owns = () => {
      looks += 1;
      if (slow === 'lsof') wait(SHORT.ready - 50);
      return true;
    };
    const fetched = vi.fn(async () => {
      if (slow === 'health') wait(SHORT.ready - 50);
      return { ok: true };
    });
    vi.stubGlobal('fetch', fetched);
    try {
      await expect(start('ok', { owns, limits: SHORT })).rejects.toThrow(`last: ${last};`);
    } finally {
      vi.unstubAllGlobals();
    }
    expect([looks, fetched.mock.calls.length]).toEqual(asked);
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
    const server = await start('ok', { owns: () => !stopping || atStop() });
    stopping = true;
    await expect(server.stop()).rejects.toThrow(said);
    expect([alive(server.pid), databases()]).toEqual([false, []]);
  });

  it('says that the server ended by itself, and still deletes', async () => {
    const server = await start('ok');
    process.kill(server.pid, 'SIGKILL');
    await expect.poll(() => alive(server.pid)).toBe(false);
    await expect(server.stop()).rejects.toThrow('ended by itself');
    expect(databases()).toEqual([]);
  });

  it.each([
    ['is not there', () => '', 'lsof is needed'],
    ['does not answer', () => folder, '1 probes, last: lsof gave no answer'],
  ])('stops and deletes when lsof %s', async (_, path, said) => {
    const { PATH } = process.env;
    process.env.PATH = path();
    const began = Date.now();
    try {
      await expect(start('ok', { limits: SHORT })).rejects.toThrow(said);
    } finally {
      process.env.PATH = PATH;
    }
    expect(Date.now() - began).toBeLessThan(4_000);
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
        limits: { ready: 20_000, request: 2_000, stop: 200 },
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
