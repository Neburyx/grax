import { blankEnd } from '@grax/language';

/**
 * Whether a statement's first word is this one: in any case, after any white space and comments,
 * which the server's lexer skips.
 */
export function begins(statement: string, word: 'explain' | 'profile'): boolean {
  const at = blankEnd(statement);
  const end = at + word.length;
  return (
    statement.slice(at, end).toLowerCase() === word && !/[A-Za-z0-9_]/.test(statement.charAt(end))
  );
}

/** Whether a statement's first word is `PROFILE`, which runs it. */
export const profiles = (statement: string) => begins(statement, 'profile');
