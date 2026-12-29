/** The statement that is sent for a plan of what is in the editor. */
import { begins, profiles } from './profile.ts';

export type Prefix = 'EXPLAIN' | 'PROFILE';

/** Whether a statement's first word is `EXPLAIN`, which runs nothing. */
export const explains = (statement: string) => begins(statement, 'explain');

const FIRST: Record<Prefix, (statement: string) => boolean> = {
  EXPLAIN: explains,
  PROFILE: profiles,
};

/** The statement with `prefix` before it, unless that is its first word already. */
export function prefixed(statement: string, prefix: Prefix): string {
  return FIRST[prefix](statement) ? statement : `${prefix} ${statement}`;
}
