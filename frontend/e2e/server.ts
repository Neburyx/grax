/**
 * The database server of a browser test: built from this checkout, started on a database made for
 * it, and stopped and deleted afterwards. It stops and deletes only what it made.
 */
import { type ChildProcess, type ChildProcessByStdio, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { copyFileSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { type AddressInfo, createServer } from 'node:net';
import { homedir } from 'node:os';
import { join } from 'node:path';
import type { Readable } from 'node:stream';

const BUILD = ['build', '--locked', '-p', 'grax-server', '--example', 'serve'];
const ATTEMPTS = 3;
/** No look is begun with less than this left: it could not be answered, and would hide the last. */
const LEAST = 100;

/** Builds the server and returns the program cargo says it made. */
export function buildServer(repository: string, target: string): string {
  const done = spawnSync('cargo', [...BUILD, '--message-format=json-render-diagnostics'], {
    cwd: repository,
    env: { ...process.env, CARGO_TARGET_DIR: target },
    encoding: 'utf8',
    maxBuffer: 1 << 27,
  });
  if (done.error) throw new Error(`cargo is needed to build the server: ${done.error.message}`);
  if (done.status !== 0) throw new Error(`the server did not build\n${done.stderr}`);
  const made = done.stdout
    .split('\n')
    .filter((line) => line.startsWith('{'))
    .map((line) => JSON.parse(line))
    .find(({ reason, target: built }) => reason === 'compiler-artifact' && built.name === 'serve');
  if (!made?.executable) throw new Error('cargo built no server program');
  return made.executable;
}

/** Names the copy of the server that the browser stage made for its run. */
export const SERVER_COPY = 'GRAX_BROWSER_SERVER';

/**
 * The program a test starts: the stage's copy, else the one built here. A copy is taken only when
 * it is the program just built, so that nothing can name another.
 */
export function serverProgram(repository: string, target: string, build = buildServer): string {
  const built = build(repository, target);
  const copy = process.env[SERVER_COPY];
  if (!copy) return built;
  if (!readFileSync(copy).equals(readFileSync(built))) {
    throw new Error('the copy of the server is not the program just built');
  }
  return copy;
}

/**
 * Runs `body` with a copy of the program in a folder of its own, removed afterwards, after a
 * failure and an interrupt too. Measured on a loaded Mac whose build is on an external drive: after
 * a pause the program took 9 to 30 s to start from there, and its copy on the internal disk under
 * 1 s.
 */
export async function withCopy<T>(
  program: string,
  parent: string,
  body: (copy: string) => T | Promise<T>,
): Promise<T> {
  const folder = mkdtempSync(join(parent, 'grax-browser-test-server-'));
  const remove = () => rmSync(folder, { recursive: true, force: true });
  // A listener, so that a signal does not end this process while it waits for the tests with the
  // loop held. One sent to the group ends the tests too. One sent to this process alone takes effect
  // only when the tests have ended.
  const interrupted = (signal: NodeJS.Signals) => {
    remove();
    if (process.listenerCount(signal) === 0) process.kill(process.pid, signal);
  };
  process.once('exit', remove);
  process.once('SIGINT', interrupted);
  process.once('SIGTERM', interrupted);
  try {
    const copy = join(folder, 'serve');
    copyFileSync(program, copy);
    return await body(copy);
  } finally {
    // A signal that came while the loop was held is handed over now, to a listener still there. Two
    // turns: the first may come before the loop has looked for signals again.
    for (let turn = 0; turn < 2; turn++) await new Promise((done) => setImmediate(done));
    remove();
    process.off('exit', remove);
    process.off('SIGINT', interrupted);
    process.off('SIGTERM', interrupted);
  }
}

export async function freePort(): Promise<number> {
  const probe = createServer().listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise((done) => probe.close(done));
  return port;
}

/** Whether this process, and not some other, is the one listening; nothing if lsof did not say. */
export function listens(port: number, pid: number, limit: number): boolean | undefined {
  const done = spawnSync('lsof', ['-nP', `-iTCP:${port}`, '-sTCP:LISTEN', '-t'], {
    encoding: 'utf8',
    timeout: Math.max(1, limit),
    killSignal: 'SIGKILL',
  });
  if ((done.error as NodeJS.ErrnoException | undefined)?.code === 'ETIMEDOUT') return undefined;
  if (done.error) throw new Error(`lsof is needed to find the server: ${done.error.message}`);
  return done.stdout.split('\n').includes(String(pid));
}

/**
 * Nothing if the server says it is well, else what came of asking. The answer is read to its end
 * within the limit, and a redirect is not followed.
 */
export async function health(origin: string, limit: number): Promise<string> {
  try {
    const signal = AbortSignal.timeout(limit);
    const answer = await fetch(`${origin}/health`, { redirect: 'manual', signal });
    await answer.arrayBuffer();
    return answer.ok ? '' : `/health answered ${answer.status}`;
  } catch (error) {
    const late = (error as Error).name === 'TimeoutError';
    return late ? '/health gave no answer in time' : '/health failed';
  }
}

/** What the child is doing, by its own account or else by that of `ps`. */
export function childState(child: ChildProcess, limit = 2_000): string {
  const { exitCode, signalCode, pid } = child;
  if (exitCode !== null || signalCode !== null) return `ended with ${signalCode ?? exitCode}`;
  const done = spawnSync('ps', ['-o', 'state=,time=', '-p', String(pid)], {
    encoding: 'utf8',
    timeout: limit,
    killSignal: 'SIGKILL',
  });
  const [state, time] = done.stdout?.trim().split(/\s+/) ?? [];
  return time ? `running (state ${state}, CPU ${time})` : 'not seen by ps';
}

/** Why a look did not find the child listening. */
const unheld = (held: false | undefined) =>
  held === false ? 'not listening' : 'lsof gave no answer';

const CLOCK = {
  now: () => Date.now(),
  pause: (ms: number) => new Promise((done) => setTimeout(done, ms)),
};

export interface Options {
  /** The server program and any arguments before the database path and the address. */
  command: string[];
  /** Where the folder for the database is made. */
  parent: string;
  port?: () => Promise<number>;
  /** Lets a test put something into the folder made for the database. */
  prepare?: (directory: string) => void;
  remove?: (directory: string) => void;
  // How the server is looked at, and by what time: a test gives its own, to depend on no speed.
  owns?: typeof listens;
  ask?: typeof health;
  state?: typeof childState;
  clock?: typeof CLOCK;
  limits?: { ready: number; request: number; stop: number };
}

export async function startServer(options: Options) {
  const { command, parent, port: pick = freePort, owns = listens } = options;
  const { ask = health, state: seen = childState, clock = CLOCK } = options;
  const { ready, request, stop } = options.limits ?? { ready: 30_000, request: 2_000, stop: 5_000 };
  const remove = options.remove ?? ((path) => rmSync(path, { recursive: true, force: true }));
  mkdirSync(parent, { recursive: true });

  for (let attempt = 1; ; attempt++) {
    // Before the folder is made: a failure here leaves nothing behind.
    const port = await pick();
    const directory = mkdtempSync(join(parent, 'grax-browser-test-db-'));
    let child: ChildProcessByStdio<null, Readable, Readable>;
    try {
      options.prepare?.(directory);
      const database = join(directory, 'db');
      // The server opens what exists, so a database it did not make is refused. The folder around
      // it was made just now, and goes.
      if (existsSync(database)) throw new Error(`there is a database already: ${database}`);
      const [program = '', ...before] = command;
      child = spawn(program, [...before, database, `127.0.0.1:${port}`], {
        stdio: ['ignore', 'pipe', 'pipe'],
      });
    } catch (error) {
      remove(directory);
      throw error;
    }
    // Bytes, read once: a character that two pieces share stays whole.
    let output = Buffer.alloc(0);
    // What an error quotes names no folder of the user's.
    const quoted = () => `${output}`.replaceAll(directory, '<folder>').replaceAll(homedir(), '~');
    const keep = (part: Buffer) => {
      output = Buffer.concat([output, part]).subarray(-4_000);
    };
    // An error of the child or of a pipe to it is quoted with what it said, and ends nothing.
    const failed = (error: NodeJS.ErrnoException) => keep(Buffer.from(`${error.code}`));
    child.on('error', failed);
    for (const pipe of [child.stdout, child.stderr]) pipe.on('data', keep).on('error', failed);
    const end = ended(child, stop);
    const { close, begun } = guardAgainstInterrupt(child, directory, remove, end);
    const over = () => child.exitCode !== null || child.signalCode !== null;
    const stopServer = async () => {
      let lost = '';
      try {
        // Only for the first stop of a server that nothing has told to go.
        if (!begun()) {
          if (over()) lost = 'ended by itself';
          else if (!owns(port, child.pid ?? 0, stop + request))
            lost = 'no longer holds its port, or lsof did not say';
        }
      } catch (error) {
        await close().catch(() => {});
        throw error;
      }
      await close();
      if (lost) throw new Error(`the server ${lost}\n${quoted()}`);
    };

    const origin = `http://127.0.0.1:${port}`;
    // Whatever throws from here on, the diagnosis and the clock too, ends in the same cleanup.
    try {
      const began = clock.now();
      const deadline = began + ready;
      let probes = 0;
      let last = 'no look finished';
      const timeLeft = () => deadline - clock.now() > LEAST;
      const holds = (pid: number) => owns(port, pid, deadline - clock.now());
      // The time is looked at before every question; without it, what was last seen stays.
      while (!over() && timeLeft()) {
        probes += 1;
        const { pid = 0 } = child;
        const held = pid ? holds(pid) : false;
        if (!held) last = unheld(held);
        else if (timeLeft()) {
          const unwell = await ask(origin, Math.min(request, deadline - clock.now()));
          if (unwell) last = unwell;
          else if (timeLeft()) {
            // Whoever answered: by the child only if it holds the port still, which also says
            // that it lives. The time is looked at last, after all that can take some.
            const still = holds(pid);
            if (still && clock.now() < deadline) {
              return { origin, directory, pid, stop: stopServer };
            }
            last = still ? 'confirmed only after the time was up' : unheld(still);
          }
        }
        await clock.pause(50);
      }
      const exited = over();
      // Seen before it is stopped.
      const waited = ((clock.now() - began) / 1_000).toFixed(1);
      const state = seen(child);
      const stopping = clock.now();
      await close();
      const stopped = ((clock.now() - stopping) / 1_000).toFixed(1);
      // Only a port taken between the probe and the start is worth another try.
      if (!exited || !output.includes('AddrInUse') || attempt === ATTEMPTS) {
        const how = exited ? 'ended' : 'was not ready in time';
        throw new Error(
          `the server ${how}: waited ${waited} s, ${probes} probes, last: ${last}; ` +
            `child ${state}, stopped in ${stopped} s\n${quoted()}`,
        );
      }
    } catch (error) {
      // The first error is the one reported, also when the cleanup fails after it.
      await close().catch(() => {});
      throw error;
    }
  }
}

/** Much longer than a start takes: the first one of a new program has been seen to take 30 s. */
const FIRST = { ready: 300_000, request: 2_000, stop: 5_000 };

/**
 * Starts the server once and stops it before any test runs, so that one that does not come up fails
 * here, and no test is the first to start it. Says how long that took when it was long.
 */
export async function firstStart(options: Options, say: (line: string) => void) {
  const { clock = CLOCK, limits = FIRST } = options;
  const began = clock.now();
  const server = await startServer({ ...options, limits });
  const took = clock.now() - began;
  await server.stop();
  if (took > 5_000) say(`the server's first start took ${(took / 1_000).toFixed(1)} s`);
}

/** Stops the child, harder if it does not go, and waits until it has gone. */
function ended(child: ChildProcess, limit: number): () => Promise<void> {
  const gone = new Promise<void>((done) => child.once('close', () => done()));
  return async () => {
    child.kill('SIGTERM');
    const harder = setTimeout(() => child.kill('SIGKILL'), limit);
    await gone;
    clearTimeout(harder);
  };
}

/** Returns the way to stop and delete, which also runs when this process is told to stop. */
function guardAgainstInterrupt(
  child: ChildProcess,
  directory: string,
  remove: (directory: string) => void,
  end: () => Promise<void>,
): { close: () => Promise<void>; begun: () => boolean } {
  let closing: Promise<void> | undefined;
  // Nothing can be awaited on the way out, and a folder whose server may still write is left.
  const last = () => child.kill('SIGKILL');
  const interrupted = async (signal: NodeJS.Signals) => {
    await close();
    // With no one else to decide, end as the signal asked.
    if (process.listenerCount(signal) === 0) process.kill(process.pid, signal);
  };
  const close = () => {
    closing ??= end().then(() => {
      process.off('exit', last);
      process.off('SIGINT', interrupted);
      process.off('SIGTERM', interrupted);
      // Only once the child has gone: it may still be writing.
      remove(directory);
    });
    return closing;
  };
  process.once('exit', last);
  process.once('SIGINT', interrupted);
  process.once('SIGTERM', interrupted);
  return { close, begun: () => closing !== undefined };
}
