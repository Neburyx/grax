import { type Cell, cellAt } from './cells.ts';
import { checkVersion, itemsOf, member, objectOf, only, soleMember, stringIn } from './document.ts';
import { WireError, type WireErrorKind } from './error.ts';
import { readDocument } from './reader.ts';
import { type Terminal, terminalOf } from './terminal.ts';

export type StreamRecord =
  | { kind: 'header'; columns: string[] }
  | { kind: 'row'; values: Cell[] }
  | ({ kind: 'terminal' } & Terminal);

/**
 * A stream that ended as the server meant it to; `body.kind` says how. Only `clean` is a complete
 * result: after `reason` the delivered rows are good, but rows may be missing.
 */
export type StreamEnd = Terminal & {
  /** The rows that came before the terminal. */
  delivered: number;
  /** The terminal was the whole answer, with no header. */
  lone: boolean;
};

/** Decodes one line of a stream, without its newline, strictly. */
export function decodeRecord(line: string): StreamRecord {
  const root = readDocument(line);
  // The kind alone says whether the record has a version, which is judged before its members.
  const kind = stringIn(line, soleMember(line, root, 'kind'));
  switch (kind) {
    case 'header': {
      checkVersion(line, root);
      const members = only(objectOf(line, root), 'kind', 'format_version', 'columns');
      const columns = itemsOf(member(members, 'columns')).map((name) => stringIn(line, name));
      return { kind, columns };
    }
    case 'row': {
      const members = only(objectOf(line, root), 'kind', 'values');
      const values = itemsOf(member(members, 'values')).map((cell) => cellAt(line, cell));
      return { kind, values };
    }
    case 'terminal':
      checkVersion(line, root);
      return { kind, ...terminalOf(line, objectOf(line, root), 'kind') };
    default:
      throw new WireError('invalid-member');
  }
}

/**
 * Follows the grammar `header, row*, terminal`, or one lone terminal that is not clean. It keeps
 * the width and the count, never a row. A refusal is final: the stream is broken.
 */
export function createStreamFold() {
  let width: number | undefined;
  let delivered = 0;
  let end: StreamEnd | undefined;
  let broken: WireErrorKind | undefined;

  const refuse = (kind: WireErrorKind) => {
    broken ??= kind;
    return new WireError(broken);
  };

  return {
    push(record: StreamRecord): void {
      if (broken) throw refuse(broken);
      if (end) throw refuse('trailing-record');
      if (record.kind === 'header') {
        if (width !== undefined) throw refuse('duplicate-header');
        width = record.columns.length;
      } else if (record.kind === 'row') {
        if (width === undefined) throw refuse('missing-header');
        if (record.values.length !== width) throw refuse('row-shape');
        delivered++;
      } else {
        const { kind: _, ...terminal } = record;
        const lone = width === undefined;
        if (lone && terminal.body.kind === 'clean') throw refuse('missing-header');
        end = { ...terminal, delivered, lone };
      }
    },

    /** The end of input. */
    end(): StreamEnd {
      if (broken) throw refuse(broken);
      if (!end) throw refuse(width === undefined ? 'missing-header' : 'missing-terminal');
      const { body } = end;
      // Judged only here, so that a record after the terminal is reported as such.
      if (body.kind !== 'error' && body.rowsReturned !== BigInt(end.delivered)) {
        throw refuse('row-shape');
      }
      return end;
    },
  };
}
