/** Lines out of pieces of bytes, however they are cut, without ever holding more than allowed. */
import { WireError } from '@grax/wire';

export interface Line {
  /** Without the newline. Valid until the next line is taken. */
  bytes: Uint8Array;
  /** As received, the newline included if there was one. */
  length: number;
  ended: boolean;
}

/**
 * `bound` says how long the line in hand may be, newline included; it is asked again for every
 * line. 0 says that nothing may follow.
 */
export function createSplitter(bound: () => number) {
  let held = new Uint8Array(0);
  let size = 0;

  /** Appends by doubling, so that a line in many pieces is not copied over and over. */
  const keep = (part: Uint8Array, max: number) => {
    if (size + part.length > held.length) {
      const room = Math.min(max, Math.max(size + part.length, held.length * 2));
      const grown = new Uint8Array(room);
      grown.set(held.subarray(0, size));
      held = grown;
    }
    held.set(part, size);
    size += part.length;
  };
  const release = () => {
    const bytes = held.subarray(0, size);
    held = new Uint8Array(0);
    size = 0;
    return bytes;
  };

  return {
    *push(piece: Uint8Array): Generator<Line> {
      let from = 0;
      while (from < piece.length) {
        const at = piece.indexOf(10, from);
        const part = piece.subarray(from, at < 0 ? piece.length : at);
        // Refused before it is kept: nothing beyond a bound is ever held.
        const max = bound();
        const length = size + part.length + (at < 0 ? 0 : 1);
        if (length > max) throw new WireError(max === 0 ? 'trailing-record' : 'too-large');
        if (at < 0) return keep(part, max);
        let bytes = part;
        if (size > 0) {
          keep(part, max);
          bytes = release();
        }
        yield { bytes, length, ended: true };
        from = at + 1;
      }
    },
    /** What the end of input leaves without a newline. */
    end(): Line | undefined {
      const bytes = release();
      return bytes.length > 0 ? { bytes, length: bytes.length, ended: false } : undefined;
    },
  };
}
