/**
 * What the admin pages share: the one clock that reads for them, and what they ask of the console.
 * All of it is memory only.
 */
import type { Controller } from './controller.ts';
import { createRefresh } from './refresh.ts';

/** How long after a read of a page's figures has ended it is made again. */
export const EVERY_MS = 10_000;
/** Said wherever a change is off for Read-only. */
export const READ_ONLY_SAID = 'Read-only is on. Turn it off in the console to change indexes.';

export const clock = createRefresh({
  now: () => Date.now(),
  monotonic: () => performance.now(),
  visible: () => document.visibilityState === 'visible',
  later(run, ms) {
    const timer = setTimeout(run, ms);
    return () => clearTimeout(timer);
  },
});

type Console = Pick<Controller, 'get' | 'subscribe' | 'outdate'>;
let runs: Console | undefined;

export const subscribeConsole = (listener: () => void): (() => void) =>
  runs?.subscribe(listener) ?? (() => {});
/** The server speaks another wire version: nothing is asked of it again. */
export const isStale = (): boolean => runs?.get().stale === true;
/** To be asked again at the press that sends a change, not only when its button was drawn. */
export const isReadOnly = (): boolean => runs?.get().readOnly === true;
/** For every answer of another version. */
export const outdate = (): void => runs?.outdate();

/**
 * Takes the console's state, and tells the clock of input and of the page being hidden or shown.
 * To be called once, when the page starts: the press that opens Admin is itself input.
 */
export function watch(controller: Console): void {
  runs = controller;
  const input = () => clock.input();
  // Before anything on the page can stop the event.
  for (const kind of ['pointerdown', 'pointermove', 'keydown', 'wheel']) {
    window.addEventListener(kind, input, { capture: true, passive: true });
  }
  const seen = () => clock.visibility();
  document.addEventListener('visibilitychange', seen);
  window.addEventListener('focus', seen);
  window.addEventListener('pageshow', seen);
}
