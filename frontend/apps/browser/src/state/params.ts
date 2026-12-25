/** The parameters of the next run, held in memory only. There are none yet. */
import type { Cell } from '@grax/wire';

/** The parameters to send, in a map of their own, or why nothing is to be sent. */
export type Read =
  | { readonly params?: Map<string, Cell>; readonly problem?: never }
  | { readonly problem: string; readonly params?: never };

/** As they are at this moment. */
export const read = (): Read => ({});
