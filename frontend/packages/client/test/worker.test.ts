import { expect, it, vi } from 'vitest';
import { execute } from '../src/execute.ts';

vi.mock('../src/execute.ts', () => ({
  execute: vi.fn(() => Promise.reject(new Error('RETURN secret'))),
}));

const postMessage = vi.fn();
const scope = { postMessage } as Record<string, (event?: unknown) => unknown>;
const start = { type: 'start', runId: 1, queryHandle: 'h', body: 'b' };

it('tells the page of its own failures without a word of them', async () => {
  vi.stubGlobal('self', scope);
  await import('../src/worker.ts');
  await scope.onmessage?.({ data: start });
  expect(scope.onerror?.()).toBe(true);
  const preventDefault = vi.fn();
  scope.onunhandledrejection?.({ preventDefault });
  expect(preventDefault).toHaveBeenCalled();
  expect(postMessage.mock.calls).toEqual([[null], [null], [null]]);
});

it.each<[string, object]>([
  ['of another type', { ...start, runId: 2, type: 'more' }],
  ['without a run number', { ...start, runId: '2' }],
  ['without a handle', { ...start, runId: 2, queryHandle: 1 }],
  ['without a body', { ...start, runId: 2, body: undefined }],
  ['with a deadline that is no whole number', { ...start, runId: 2, deadlineMs: '20000' }],
])('starts nothing for a message %s', async (_, data) => {
  vi.mocked(execute).mockClear();
  postMessage.mockClear();
  await scope.onmessage?.({ data });
  expect(execute).not.toHaveBeenCalled();
  expect(postMessage.mock.calls).toEqual([[null]]);
});

it('starts a run number once, and stops that run when told', async () => {
  vi.mocked(execute).mockClear();
  postMessage.mockClear();
  // The first is left running, so that its number is taken.
  vi.mocked(execute).mockReturnValueOnce(new Promise(() => {}));
  scope.onmessage?.({ data: { ...start, runId: 9 } });
  await scope.onmessage?.({ data: { ...start, runId: 9 } });
  expect(execute).toHaveBeenCalledOnce();
  await scope.onmessage?.({ data: { type: 'abort', runId: 9 } });
  expect(vi.mocked(execute).mock.calls[0]?.[1].aborted).toBe(true);
  expect(postMessage.mock.calls).toEqual([[null]]);
});

it('hands a stop to the run it names, and reports one that is not well formed', async () => {
  vi.mocked(execute).mockClear();
  postMessage.mockClear();
  const stop = vi.fn();
  vi.mocked(execute).mockImplementationOnce((_start, _signal, _post, hand) => {
    hand?.(stop);
    return new Promise(() => {});
  });
  scope.onmessage?.({ data: { ...start, runId: 11 } });
  await scope.onmessage?.({ data: { type: 'stop', runId: 11, askedAt: 5 } });
  await scope.onmessage?.({ data: { type: 'stop', runId: 12, askedAt: 5 } });
  expect([stop.mock.calls, postMessage.mock.calls]).toEqual([[[5]], []]);
  await scope.onmessage?.({ data: { type: 'stop', runId: '11', askedAt: 5 } });
  await scope.onmessage?.({ data: { type: 'stop', runId: 11, askedAt: Number.NaN } });
  expect([stop.mock.calls.length, postMessage.mock.calls]).toEqual([1, [[null], [null]]]);
});
