/** The statement that is sent for a plan of what is in the editor. */
import { profiles } from './profile.ts';

export type Prefix = 'EXPLAIN' | 'PROFILE';

// `EXPLAIN` in any case, after any white space the server's lexer skips, as `profiles` reads `PROFILE`.
const EXPLAINS = /^\p{White_Space}*explain(?![A-Za-z0-9_])/iu;

/** Whether a statement's first word is `EXPLAIN`, which runs nothing. */
export const explains = (statement: string) => EXPLAINS.test(statement);

const FIRST: Record<Prefix, (statement: string) => boolean> = {
  EXPLAIN: explains,
  PROFILE: profiles,
};

/** The statement with `prefix` before it, unless that is its first word already. */
export function prefixed(statement: string, prefix: Prefix): string {
  return FIRST[prefix](statement) ? statement : `${prefix} ${statement}`;
}
