import type { Controller, Entry } from '../state/controller.ts';

/** Pins a result, which has ended, and releases it. */
export function CardPin(_: { entry: Entry; controller: Controller }) {
  return null;
}
