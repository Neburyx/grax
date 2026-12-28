/** What the Overview reads of the server, and what it then says. */
import { createElement } from 'react';
import { renderToStaticMarkup } from 'react-dom/server';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';

/** A health document as the server writes it, of a server with nothing wrong. */
const health = (over: Record<string, unknown> = {}) =>
  JSON.stringify({
    format_version: 3,
    state: 'running',
    active_reads: 1,
    active_writes: 2,
    read_queue_depth: 3,
    reserved_bytes: 4096,
    scheduler_id: 7,
    config_fingerprint: 9,
    storage_engine: 'rocksdb',
    schema_version: 5,
    build_version: '0.1.0',
    storage_health: { state: 'healthy' },
    memory_pressure: 'clear',
    readiness: 'ready',
    reasons: [],
    generation: 1,
    holds: [],
    ...over,
  });

/** Every read asked for, each answered when the case says. */
let reads: { path: string; answer: (response: Response) => void }[] = [];

beforeEach(() => {
  reads = [];
  vi.resetModules();
  vi.stubGlobal(
    'fetch',
    (path: string) => new Promise<Response>((done) => reads.push({ path, answer: done })),
  );
});
afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllGlobals();
});

/** Has every answer from here on come at this second of one minute, in the machine's own zone. */
function answeredAt(second: number) {
  vi.useFakeTimers({ toFake: ['Date'] });
  vi.setSystemTime(new Date(2026, 0, 1, 12, 0, second));
}

interface Answers {
  health?: string;
  metrics?: string;
  /** The status of the health answer. */
  status?: number;
}

async function page() {
  const store = await import('../src/state/overview.ts');
  const { AdminOverview } = await import('../src/views/admin-overview.tsx');
  const answer = (at: number, body: string, status = 200) =>
    reads[at]?.answer(new Response(body, { status }));
  /** One whole read, answered with these. */
  async function read({ health: document = health(), metrics = '', status = 200 }: Answers = {}) {
    const from = reads.length;
    const done = store.read();
    answer(from, document, status);
    answer(from + 1, metrics);
    return done;
  }
  const markup = () => renderToStaticMarkup(createElement(AdminOverview));
  /** What stands under a name in the lists, as text; `undefined` without such a row. */
  const fact = (name: string) =>
    new RegExp(`<dt>${name}</dt><dd>(.*?)</dd>`)
      .exec(markup())?.[1]
      ?.replace(/<span class="why">/, ' | ')
      .replace(/<[^>]*>/g, '');
  return { store, answer, read, markup, fact };
}

const ERROR = JSON.stringify({ format_version: 3, code: 'INTERNAL', message: 'no' });
const metrics = (...lines: string[]) => lines.map((line) => `${line}\n`).join('');
const disk = (value: string) => `store_disk_free_bytes ${value}`;

/** Every reason the server can give, most severe first. */
const REASONS = [
  'lifecycle_failed',
  'stopped',
  'stopping',
  'draining',
  'storage_failed',
  'write_unavailable',
  'write_check_failing',
  'read_check_failing',
  'storage_unknown',
  'maintenance',
  'writer_stopped',
  'scheduler_stopped',
  'stalled',
  'memory_pressure',
  'scheduler_failing',
];

describe('the two sources', () => {
  it.each([
    ['health', { health: ERROR, status: 500, metrics: metrics(disk('7')) }, 'metrics'],
    ['metrics', { metrics: 'cut off' }, 'health'],
  ] as const)('keeps the other where %s cannot be read', async (lost, answers, kept) => {
    const { store, read } = await page();
    expect(await read(answers)).not.toBe(false);
    expect(store.get()[lost].state).toBe('failed');
    expect(store.get()[kept].state).toBe('read');
  });

  it('drops what was shown before when a read fails', async () => {
    const { read, fact, markup } = await page();
    await read({ metrics: metrics(disk('7')) });
    expect([fact('Free on this disk'), fact('Version')]).toEqual(['7 B', '0.1.0']);
    expect(await read({ health: ERROR, status: 500, metrics: 'x'.repeat((1 << 20) + 1) })).toBe(
      false,
    );
    for (const name of ['Free on this disk', 'Version', 'Reads open']) {
      expect(fact(name)).toMatch(/^Unavailable \| .+ could not be read\./);
    }
    expect(markup()).toContain('Readiness unknown');
    expect(markup()).not.toContain('>Ready');
  });

  it('takes nothing from an older read that ends after a newer one', async () => {
    const { store, answer } = await page();
    const older = store.read();
    const newer = store.read();
    answer(2, health({ build_version: 'new' }));
    answer(3, metrics(disk('2')));
    await newer;
    const shown = store.get();
    answer(0, health({ build_version: 'old' }));
    answer(1, metrics(disk('1')));
    expect(await older).toBe(false);
    expect(store.get()).toBe(shown);
  });

  it.each(['/health', '/metrics'])(
    'asks nothing more once %s answers in another version',
    async (path) => {
      const { store, answer } = await page();
      const admin = await import('../src/state/admin.ts');
      let stale = false;
      const outdate = vi.fn(() => {
        stale = true;
      });
      vi.stubGlobal('window', new EventTarget());
      vi.stubGlobal('document', new EventTarget());
      admin.watch({
        get: () => ({ stale }) as never,
        subscribe: () => () => {},
        outdate,
      });
      const done = store.read();
      const other = JSON.stringify({ format_version: 4, code: 'UNSUPPORTED_VERSION', message: '' });
      reads.forEach((each, at) => {
        if (each.path === path) answer(at, other, 400);
        else answer(at, each.path === '/health' ? health() : '');
      });
      await done;
      expect(outdate).toHaveBeenCalled();
      const again = store.read();
      expect(reads).toHaveLength(2);
      expect(await again).toBe(false);
    },
  );
});

describe('a figure', () => {
  it('that the server has no value for is never 0, and one it has no name for has no row', async () => {
    const { read, fact } = await page();
    await read({
      metrics: metrics(
        disk('1.5'),
        'store_wal_bytes -1',
        'store_metric_unavailable{metric="store_physical_bytes",series="",reason="timed_out"} 1',
        'store_metric_unavailable{metric="store_index_generations",series="state=failed",reason="new_code"} 1',
      ),
    });
    expect(fact('Free on this disk')).toBe(
      'Unavailable | The server gave a figure that is not a whole number.',
    );
    expect(fact('Write-ahead log')).toMatch(/^Unavailable/);
    expect(fact('On disk')).toBe('Unavailable | The read did not finish in time.');
    expect(fact('Failed')).toBe('Unavailable | The server gives this reason: new_code.');
    expect(fact('Being built')).toBeUndefined();
    expect(fact('Live data')).toBeUndefined();
  });

  it.each([
    ['0', '0 B'],
    ['1023', '1023 B'],
    ['1024', '1.0 KiB (1,024 bytes)'],
    ['10188', '9.9 KiB (10,188 bytes)'],
    ['10240', '10 KiB (10,240 bytes)'],
    ['1048063', '1023 KiB (1,048,063 bytes)'],
    ['1048064', '1.0 MiB (1,048,064 bytes)'],
    ['18446744073709551615', '16 EiB (18,446,744,073,709,551,615 bytes)'],
  ])('of %s bytes is written %s', async (bytes, written) => {
    const { read, fact } = await page();
    await read({ metrics: metrics(disk(bytes)) });
    // The short form and, for a screen reader, the exact one.
    const [short = '', exact] = written.split(' (');
    expect(fact('Free on this disk')).toBe(exact ? `${short} (${exact}` : short);
  });

  it('keeps a count past 2^53 in exact digits', async () => {
    const { read, fact } = await page();
    await read({ metrics: metrics('store_index_generations{state="building"} 9007199254740993') });
    expect(fact('Being built')).toBe('9,007,199,254,740,993');
  });

  it('is marked partial, an estimate, and from 10 s of age on with its time', async () => {
    const { read, fact } = await page();
    answeredAt(30);
    await read({
      metrics: metrics(
        'store_live_data_bytes_estimate 5',
        'store_physical_bytes 6',
        disk('7'),
        'store_metric_partial{metric="store_physical_bytes",series=""} 1',
        'store_sample_age_seconds{group="engine"} 9.999',
        'store_sample_age_seconds{group="files"} 10.000',
      ),
    });
    // Counted back from when the answer came, not from when it is looked at.
    answeredAt(50);
    expect(fact('Live data')).toBe('5 B | Estimate, of table files only');
    expect(fact('On disk')).toBe('6 B | Partial: something is left uncounted · As of 12:00:20');
    expect(fact('Free on this disk')).toBe('7 B | As of 12:00:20');
  });

  it('of health that the server cannot tell is "Unavailable", and an old reading has its time', async () => {
    const { read, fact } = await page();
    await read({
      health: health({
        storage_health: { state: 'unknown' },
        memory_pressure: 'unknown',
      }),
    });
    for (const name of ['Storage', 'Storage errors in the background', 'Memory pressure']) {
      expect(fact(name)).toMatch(/^Unavailable \| ./);
    }
    const old = { state: 'healthy', observed_state: 'healthy', observed_age_ms: 10_000 };
    answeredAt(30);
    await read({ health: health({ storage_health: { ...old, background_errors: 0 } }) });
    answeredAt(50);
    expect(fact('Storage')).toBe('Healthy | As of 12:00:20');
    expect(fact('Storage errors in the background')).toBe('0 | As of 12:00:20');
  });
});

describe('the state band', () => {
  const title = (markup: string) => /id="verdict-title">.*?<\/svg>([^<]*)</.exec(markup)?.[1];
  const notReady = (reasons: string[], holds: unknown[] = []) =>
    health({ readiness: 'not_ready', reasons, holds });

  it('says "Ready" only for a server that says it is', async () => {
    const { read, markup } = await page();
    expect(title(markup())).toBe('Reading…');
    const said = async (document: string) => {
      await read({ health: document });
      return title(markup());
    };
    expect(await said(health())).toBe('Ready');
    const degraded = health({ readiness: 'degraded', reasons: ['scheduler_failing'] });
    expect(await said(degraded)).toBe('Ready, with a problem');
    expect(await said(notReady(['storage_failed']))).toBe('Not ready');
    expect(markup()).toContain('verdict fail');
    expect(await said(notReady(['maintenance']))).toBe('Not ready');
    expect(markup()).toContain('verdict warn');
    expect(await said('{}')).toBe('Readiness unknown');
  });

  it('has words for every reason', async () => {
    const { read, markup } = await page();
    await read({ health: notReady(REASONS) });
    const named = [...markup().matchAll(/<li><b>([^<]+)<\/b> <code>([^<]+)<\/code><p>[^<]+<\/p>/g)];
    expect(named.map(([, , reason]) => reason)).toEqual(REASONS);
  });

  it('says of a held reason what it still waited for when health was read', async () => {
    const { read, markup } = await page();
    const holds = [
      { reason: 'stalled', condition_observed: 'absent', remaining_ms: 1_001 },
      { reason: 'memory_pressure', condition_observed: 'unknown', remaining_ms: 1 },
    ];
    answeredAt(30);
    await read({ health: notReady(['stalled', 'memory_pressure'], holds) });
    answeredAt(50);
    expect(markup()).toContain('stalled · held');
    const said = markup();
    expect(said).toMatch(/At 12:00:30 it had recovered\..* about 2 seconds later/);
    expect(said).toMatch(/At 12:00:30 the server could not tell .* at least 1 more second\./);
  });
});
