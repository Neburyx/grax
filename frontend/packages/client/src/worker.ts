/** The worker: one abortable run for each `start`. */
import { execute } from './execute.ts';
import type { FromWorker, ToWorker } from './protocol.ts';

interface Running {
  controller: AbortController;
  stop?: (askedAt: number) => void;
}

const runs = new Map<number, Running>();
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
      runs.get(data.runId)?.controller.abort();
      return;
    }
    if (data.type === 'stop') {
      if (!Number.isSafeInteger(data.runId) || !Number.isFinite(data.askedAt)) report();
      else runs.get(data.runId)?.stop?.(data.askedAt);
      return;
    }
    const { type, runId, queryHandle, body, deadlineMs } = data;
    const texts = typeof queryHandle === 'string' && typeof body === 'string';
    const timed = deadlineMs === undefined || Number.isSafeInteger(deadlineMs);
    if (type !== 'start' || !texts || !timed || !Number.isSafeInteger(runId) || runs.has(runId)) {
      report();
      return;
    }
    const run: Running = { controller: new AbortController() };
    runs.set(data.runId, run);
    await execute(data, run.controller.signal, post, (stop) => {
      run.stop = stop;
    });
    runs.delete(data.runId);
  } catch {
    report();
  }
};
