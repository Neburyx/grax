import { describe, expect, it } from 'vitest';
import { encodeRequest, type StatementRequest } from '../src/index.ts';

const good: StatementRequest = {
  queryHandle: 'ABEiM0RVZneImaq7zN3u_w',
  statement: 'RETURN 1 AS n',
  mode: 'read',
};

describe('request', () => {
  it.each(['read', 'write', 'auto'] as const)('is spelled as the canonical one (%s)', (mode) => {
    expect(encodeRequest({ ...good, mode })).toBe(
      `{"query_handle":"ABEiM0RVZneImaq7zN3u_w","requested_deadline":null,"statement":"RETURN 1 AS n","params":{},"mode":"${mode}","framing":"ndjson","format_version":2}`,
    );
  });

  it.each<[string, Partial<StatementRequest>]>([
    ['a short handle', { queryHandle: 'ABEiM0RVZneImaq7zN3u_' }],
    ['a handle that is not canonical', { queryHandle: 'ABEiM0RVZneImaq7zN3u_x' }],
    ['a handle in an array', { queryHandle: ['ABEiM0RVZneImaq7zN3u_w'] as never }],
    ['another mode', { mode: 'all' as 'read' }],
    ['half a surrogate pair', { statement: "RETURN '\ud800'" }],
    ['a body over the cap', { statement: 'é'.repeat(2 * 1024 * 1024) }],
  ])('refuses %s, saying nothing of the statement', (_, change) => {
    expect(() => encodeRequest({ ...good, ...change })).toThrow(/^wire: [a-z-]+$/);
  });

  it('takes a whole surrogate pair', () => {
    expect(encodeRequest({ ...good, statement: "RETURN '😀'" })).toContain('😀');
  });
});
