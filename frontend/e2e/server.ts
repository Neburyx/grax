/**
 * The database server of a browser test: built from this checkout, started on a database made for
 * it, and stopped and deleted afterwards. It stops and deletes only what it made.
 */
import { type ChildProcess, type ChildProcessByStdio, spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { type AddressInfo, createServer } from 'node:net';
import { join } from 'node:path';
import type { Readable } from 'node:stream';

const BUILD = ['build', '--locked', '-p', 'grax-server', '--example', 'serve'];
const ATTEMPTS = 3;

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

export async function freePort(): Promise<number> {
  const probe = createServer().listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise((done) => probe.close(done));
  return port;
}

/** Whether this process, and not some other, is the one listening. No answer in time is a no. */
function listens(port: number, pid: number, limit: number): boolean {
  const done = spawnSync('lsof', ['-nP', `-iTCP:${port}`, '-sTCP:LISTEN', '-t'], {
    encoding: 'utf8',
    timeout: Math.max(1, limit),
    killSignal: 'SIGKILL',
  });
  if ((done.error as NodeJS.ErrnoException | undefined)?.code === 'ETIMEDOUT') return false;
  if (done.error) throw new Error(`lsof is needed to find the server: ${done.error.message}`);
  return done.stdout.split('\n').includes(String(pid));
}

const pause = (ms: number) => new Promise((done) => setTimeout(done, ms));

export interface Options {
  /** The server program and any arguments before the database path and the address. */
  command: string[];
  /** Where the database folder is made. */
  parent: string;
  port?: () => Promise<number>;
  /** Lets a test put something into the folder made for the database. */
  prepare?: (directory: string) => void;
  remove?: (directory: string) => void;
  owns?: typeof listens;
  limits?: { ready: number; request: number; stop: number };
}

export async function startServer(options: Options) {
  const { command, parent, port: pick = freePort, owns = listens } = options;
  const { ready, request, stop } = options.limits ?? { ready: 30_000, request: 2_000, stop: 5_000 };
  const remove = options.remove ?? ((path) => rmSync(path, { recursive: true, force: true }));
  mkdirSync(parent, { recursive: true });

  for (let attempt = 1; ; attempt++) {
    // Before the folder is made: a failure here leaves nothing behind.
    const port = await pick();
    const directory = mkdtempSync(join(parent, 'db-'));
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
    let output = '';
    const keep = (part: Buffer) => {
      output = `${output}${part}`.slice(-4_000);
    };
    child.stdout.on('data', keep);
    child.stderr.on('data', keep);
    child.on('error', (error) => keep(Buffer.from(error.message)));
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
      } finally {
        await close();
      }
      if (lost) throw new Error(`the server ${lost}\n${output}`);
    };

    const origin = `http://127.0.0.1:${port}`;
    const deadline = Date.now() + ready;
    const holds = (pid: number) => owns(port, pid, deadline - Date.now());
    try {
      while (!over() && Date.now() < deadline) {
        if (child.pid && holds(child.pid)) {
          const left = Math.max(1, Math.min(request, deadline - Date.now()));
          const answer = await fetch(`${origin}/health`, { signal: AbortSignal.timeout(left) })
            .then((response) => response.ok)
            .catch(() => false);
          // Whoever answered: by the child only if it holds the port still, which also says
          // that it lives. The time is looked at last, after all that can take some.
          if (answer && holds(child.pid) && Date.now() < deadline) {
            return { origin, directory, pid: child.pid, stop: stopServer };
          }
        }
        await pause(50);
      }
    } catch (error) {
      await close();
      throw error;
    }
    const exited = over();
    await close();
    // Only a port taken between the probe and the start is worth another try.
    if (!exited || !output.includes('AddrInUse') || attempt === ATTEMPTS) {
      throw new Error(`the server ${exited ? 'ended' : 'was not ready in time'}\n${output}`);
    }
  }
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
