/** The worker: one abortable run for each `start`. */
import { execute } from './execute.ts';
import type { FromWorker, ToWorker } from './protocol.ts';

const runs = new Map<number, AbortController>();
const post = (message: FromWorker) => self.postMessage(message);

/**
 * Something here went wrong that no run can account for. The page is told by a message that is none,
 * and nothing of the error is written or passed on.
 */
const report = () => {
  self.postMessage(null);
  return true;
};
self.onerror = report;
self.onunhandledrejection = (event) => {
  event.preventDefault();
  report();
};

self.onmessage = async ({ data }: MessageEvent<ToWorker>) => {
  try {
    if (data.type === 'abort') {
      runs.get(data.runId)?.abort();
      return;
    }
    const { type, runId, queryHandle, body } = data;
    const texts = typeof queryHandle === 'string' && typeof body === 'string';
    if (type !== 'start' || !texts || !Number.isSafeInteger(runId) || runs.has(runId)) {
      report();
      return;
    }
    const controller = new AbortController();
    runs.set(data.runId, controller);
    await execute(data, controller.signal, post);
    runs.delete(data.runId);
  } catch {
    report();
  }
};
