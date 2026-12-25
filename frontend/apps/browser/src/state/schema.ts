/** The schema of the database, for completion and its drawer. It is not read yet. */
import type { Schema } from '@grax/wire';
import type { Controller } from './controller.ts';

export type Read =
  { readonly state: 'unread' | 'failed' } | ({ readonly state: 'read' } & Readonly<Schema>);

const UNREAD: Read = Object.freeze({ state: 'unread' });

/** What there is now; the same object until it changes. */
export const get = (): Read => UNREAD;

export function subscribe(_listener: () => void): () => void {
  return () => {};
}

/** Asks for it again. */
export function reload(): void {}

/**
 * Reads it at page start and again after the runs that may have changed it. To be called once,
 * before any run.
 */
export function watch(_controller: Pick<Controller, 'get' | 'subscribe' | 'outdate'>): () => void {
  return () => {};
}

const NONE: readonly string[] = [];
const NAMES = Object.freeze({ labels: NONE, relationshipTypes: NONE, propertyKeys: NONE });
/** What completion may offer. */
export const names = () => NAMES;
