/**
 * Whether a statement's first word is `PROFILE`, which runs it: in any case, after any white space
 * the server's lexer skips.
 */
export const profiles = (statement: string) =>
  /^\p{White_Space}*profile(?![A-Za-z0-9_])/iu.test(statement);
