/** The parameters of the next run, as typed. Held in memory only: a reload empties them. */
import type { Cell } from '@grax/wire';
import { type ParamRow, readParams } from '../format/params.ts';

/** One parameter; `id` tells it from the others however they are changed. */
export interface Row extends ParamRow {
  readonly id: number;
  /** What was typed before the row became a choice of two, to be given back when it no longer is. */
  readonly kept?: string;
}

/** The field that the last reading found at fault, by the row's `id`. */
export interface Fault {
  readonly id: number;
  readonly field: 'name' | 'value';
}

/** The parameters to send, in a map of their own, or why nothing is to be sent. */
export type Read =
  | { readonly params?: Map<string, Cell>; readonly problem?: never }
  | { readonly problem: string; readonly params?: never };

const listeners = new Set<() => void>();
let rows: readonly Row[] = [];
let fault: Fault | undefined;
let made = 0;

/** One notice for both, whichever has changed. */
function publish(next: readonly Row[], at: Fault | undefined): void {
  rows = next;
  fault = at;
  for (const listener of listeners) listener();
}

/** What there is now; the same list until it changes. */
export const get = (): readonly Row[] => rows;

export const getFault = (): Fault | undefined => fault;

export function subscribe(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

/** The `id` of the row that was added. */
export function add(): number {
  made++;
  publish([...rows, { id: made, name: '', type: 'integer', value: '' }], fault);
  return made;
}

/**
 * What was found wrong with a row is not said of it once it is changed. Nor is a fault of a name once
 * any name is changed or gone: of two alike it marks one, and the next reading finds what is left.
 */
const faultWithout = (id: number, namesChanged: boolean) =>
  fault?.id === id || (namesChanged && fault?.field === 'name') ? undefined : fault;

export function change(id: number, changes: Partial<ParamRow>): void {
  publish(
    rows.map((row) => {
      if (row.id !== id) return row;
      const next = { ...row, ...changes };
      if (next.type === 'boolean') {
        // A choice of two shows one of them, which is then what is sent.
        const chosen = next.value === 'true' || next.value === 'false';
        return chosen ? next : { ...next, value: 'true', kept: next.value };
      }
      const { kept, ...typed } = next;
      return kept === undefined ? next : { ...typed, value: kept };
    }),
    faultWithout(id, changes.name !== undefined),
  );
}

export function remove(id: number): void {
  publish(
    rows.filter((row) => row.id !== id),
    faultWithout(id, true),
  );
}

/** As they are at this moment; the field at fault, if one is, is kept for the controls. */
export function read(): Read {
  if (rows.length === 0) return {};
  const taken = readParams(rows);
  const found = 'problem' in taken ? taken.problem : undefined;
  const id = found && rows[found.row]?.id;
  const at = found && id !== undefined ? { id, field: found.field } : undefined;
  if (at?.id !== fault?.id || at?.field !== fault?.field) publish(rows, at);
  return 'problem' in taken ? { problem: taken.problem.message } : taken;
}
