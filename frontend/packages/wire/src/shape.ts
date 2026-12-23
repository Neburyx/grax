import { WireError } from './error.ts';
import { readDocument, stringOf } from './reader.ts';

export type AnswerShape = 'stream' | 'terminal' | 'error' | 'response';

/**
 * What the first line of an answer says the body is. Only the names of its members and the value of
 * `kind` are looked at, and no number is evaluated; each line is then decoded strictly.
 */
export function probeShape(line: string): AnswerShape {
  const root = readDocument(line);
  if (root.kind !== 'object' && root.kind !== 'array') throw new WireError('invalid-member');
  // Of a repeated name the last one decides; the decoder then refuses the repetition.
  const members = new Map(
    root.kind === 'object'
      ? root.members.map(([name, value]) => [stringOf(line, name), value] as const)
      : [],
  );
  const written = members.get('kind');
  const kind = written?.kind === 'string' ? stringOf(line, written) : undefined;
  if (kind === 'terminal') return 'terminal';
  // Any other `kind` is read as a document, whose version is judged before all else about it.
  if (kind === 'header' || kind === 'row') return 'stream';
  return members.has('code') ? 'error' : 'response';
}
