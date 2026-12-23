import { describe, expect, it } from 'vitest';
import { probeShape, WireError } from '../src/index.ts';

describe('the shape of an answer', () => {
  it.each([
    ['{"kind":"header"}', 'stream'],
    ['{"values":[9007199254740993],"kind":"row"}', 'stream'],
    ['{"ki\\u006ed":"term\\u0069nal"}', 'terminal'],
    ['{"kind":"rows","code":1}', 'error'],
    ['{"kind":1,"co\\u0064e":null}', 'error'],
    ['{"format_version":3}', 'response'],
    ['[]', 'response'],
    // The last of a name decides; the decoder then refuses the line.
    ['{"kind":"terminal","kind":"row"}', 'stream'],
    ['{"kind":"row","kind":"x"}', 'response'],
  ])('of %s is %s', (line, shape) => {
    expect(probeShape(line)).toBe(shape);
  });

  it.each([
    ['null', 'invalid-member'],
    ['1', 'invalid-member'],
    ['"row"', 'invalid-member'],
    ['{"kind":"row"', 'syntax'],
    ['', 'syntax'],
    ['{} {}', 'syntax'],
  ] as const)('of %s is refused as %s', (line, kind) => {
    expect(() => probeShape(line)).toThrow(new WireError(kind));
  });
});
