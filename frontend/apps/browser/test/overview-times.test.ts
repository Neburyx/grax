import { describe, expect, it, vi } from 'vitest';
import { reply, serve, settle } from './admin-server.ts';

const HEALTH =
  '{"format_version":3,"state":"running","active_reads":1,"active_writes":0,"read_queue_depth":2,"reserved_bytes":4096,"scheduler_id":7,"config_fingerprint":3735928559,"capabilities":{"format_version":3,"entries":[]},"storage_engine":"rocksdb","schema_version":5,"build_version":"0.1.0","storage_health":{"state":"unknown"},"memory_pressure":"unknown","readiness":"not_ready","reasons":["storage_unknown","memory_pressure"],"generation":1,"holds":[]}';

describe('the Overview', () => {
  it('dates each source by its own answer, and is as old as the older', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(1_000);
    let metrics: (response: Response) => void = () => {};
    serve((request) =>
      request === 'GET /health'
        ? reply(HEALTH)
        : new Promise((done) => {
            metrics = done;
          }),
    );
    const overview = await import('../src/state/overview.ts');
    const round = overview.read();
    await settle();
    vi.setSystemTime(10_000);
    metrics(reply('# HELP a b\n# TYPE a gauge\na 1\n'));
    const at = await round;
    const { health, metrics: figures } = overview.get();
    expect(health).toMatchObject({ state: 'read', at: 1_000 });
    expect(figures).toMatchObject({ state: 'read', at: 10_000 });
    expect(at).toBe(1_000);
    vi.useRealTimers();
  });
});
