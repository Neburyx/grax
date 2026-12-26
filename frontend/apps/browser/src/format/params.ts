/** The parameters of a statement, read from what was typed: each row a name, a type and a value. */
import { type Cell, decodeCell, encodeCell, WireError, type WireErrorKind } from '@grax/wire';

export const PARAM_TYPES = [
  'null',
  'boolean',
  'integer',
  'float',
  'string',
  'bytes',
  'list',
  'map',
] as const;
export type ParamType = (typeof PARAM_TYPES)[number];

export interface ParamRow {
  readonly name: string;
  readonly type: ParamType;
  /** As typed. A null takes none. */
  readonly value: string;
}

/** The first thing wrong, in row order. The message holds nothing that was typed. */
export interface ParamProblem {
  /** Counted from 0; the message counts from 1. */
  row: number;
  field: 'name' | 'value';
  message: string;
}

export type ParamsRead = { params: Map<string, Cell> } | { problem: ParamProblem };

const NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const INTEGER = /^(0|-?[1-9][0-9]*)$/;
const NUMBER = /^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/;
const NEGATIVE_ZERO = /^-0(\.0+)?([eE][+-]?[0-9]+)?$/;
const I64 = 1n << 63n;
/** No name or number longer than this is looked through. */
const LONGEST = 1 << 20;

/** Why a value is not taken, in words for the person who typed it. */
class Refused extends Error {}

const NOT_AN_INTEGER = 'an integer is digits, from -9223372036854775808 to 9223372036854775807.';
const NOT_A_FLOAT = 'a float is a number such as 1.5 or 1e3, or nan, inf, -inf or -0.';

const OUT_OF_RANGE = 'a number is too large or too small for a float.';

/** For the kinds that typed text can lead to; any other is said as not sendable. */
const WHY: Partial<Record<WireErrorKind, string>> = {
  'too-large': 'the value is over 1 MiB.',
  'nesting-too-deep': 'the value is nested too deeply.',
  'invalid-entity': 'a node, relationship or path cannot be sent.',
  'invalid-base64': 'bytes are written in base64, with padding.',
  syntax: 'the value is not valid JSON.',
  'duplicate-key': 'a key is there twice.',
  'invalid-int':
    'an integer is from -9223372036854775808 to 9223372036854775807; one beyond 2^53 either way is ' +
    'written {"$grax":"int","v":"…"}, any other as digits.',
  'invalid-envelope':
    'a "$grax" value is not as the wire writes it (-0 is {"$grax":"f64","v":"-0"}).',
  'unknown-tag': 'the "$grax" tag is not known.',
  'map-escape-required': 'a map with a key that begins "$grax" is written {"$grax":"map","v":{…}}.',
};

function integer(text: string): Cell {
  // The length first: `BigInt` is slow on a very long run of digits.
  if (text.length > 20 || !INTEGER.test(text)) throw new Refused(NOT_AN_INTEGER);
  const value = BigInt(text);
  if (value < -I64 || value >= I64) throw new Refused(NOT_AN_INTEGER);
  return { type: 'int', value };
}

/** It has a digit that is not zero, and is held as zero: it would arrive as another value. */
const underflows = (text: string) =>
  Number(text) === 0 && /[1-9]/.test(text.split(/[eE]/, 1)[0] ?? '');

/** The same of any float in a list or a map, which is as deep as the decoder has bounded. */
function refuseUnderflow(cell: Cell): void {
  if (cell === null || typeof cell !== 'object') return;
  if (Array.isArray(cell)) cell.forEach(refuseUnderflow);
  else if (cell.type === 'map') cell.entries.forEach(refuseUnderflow);
  else if (cell.type === 'float' && underflows(cell.text)) throw new Refused(OUT_OF_RANGE);
}

/** The decoder calls a number past every float a fault of syntax; JSON itself reads it. */
function overflows(json: string): boolean {
  let found = false;
  try {
    JSON.parse(json, (_, value) => {
      if (typeof value === 'number' && !Number.isFinite(value)) found = true;
      return value;
    });
  } catch {
    return false;
  }
  return found;
}

function collection(text: string): Cell {
  try {
    const cell = decodeCell(text);
    refuseUnderflow(cell);
    return cell;
  } catch (error) {
    if (error instanceof WireError && error.kind === 'syntax' && overflows(text)) {
      throw new Refused(OUT_OF_RANGE);
    }
    throw error;
  }
}

/** Spelled as typed, but for what the wire would take for another type or refuse to carry. */
function float(text: string): Cell {
  if (['nan', 'inf', '-inf', '-0'].includes(text)) return { type: 'float', text };
  if (text.length > LONGEST) throw new Refused(WHY['too-large']);
  if (!NUMBER.test(text)) throw new Refused(NOT_A_FLOAT);
  if (!Number.isFinite(Number(text)) || underflows(text)) throw new Refused(OUT_OF_RANGE);
  if (NEGATIVE_ZERO.test(text)) return { type: 'float', text: '-0' };
  return { type: 'float', text: /[.eE]/.test(text) ? text : `${text}.0` };
}

function cellOf({ type, value }: ParamRow): Cell {
  switch (type) {
    case 'null':
      return null;
    case 'boolean':
      if (value !== 'true' && value !== 'false') throw new Refused('a boolean is true or false.');
      return value === 'true';
    case 'integer':
      return integer(value);
    case 'float':
      return float(value);
    case 'string':
      // A text field gives its line breaks in more than one way; they are sent as one.
      return value.replace(/\r\n?/g, '\n');
    case 'bytes':
      // The decoder would say this of the JSON around it, which nobody typed.
      if (/\p{Surrogate}/u.test(value)) throw new Refused(WHY['invalid-base64']);
      return decodeCell(`{"$grax":"bytes","v":${JSON.stringify(value)}}`);
    case 'list':
    case 'map':
      return collection(value);
    default: {
      throw new Error('unknown parameter type', { cause: type satisfies never });
    }
  }
}

const isMap = (cell: Cell) =>
  cell !== null && typeof cell === 'object' && !Array.isArray(cell) && cell.type === 'map';

/** The value of one row, checked by itself, so that the row at fault can be named. */
function checked(row: ParamRow): Cell {
  const cell = cellOf(row);
  // Before the type is looked at: an entity is said to be one.
  encodeCell(cell);
  if (row.type === 'list' && !Array.isArray(cell)) throw new Refused('a list is written [ … ].');
  if (row.type === 'map' && !isMap(cell)) throw new Refused('a map is written { … }.');
  return cell;
}

/**
 * The parameters as they are now: what is returned holds nothing of the rows that a later edit could
 * change. The limit of the whole request is not judged here.
 */
export function readParams(rows: readonly ParamRow[]): ParamsRead {
  const params = new Map<string, Cell>();
  for (const [at, row] of rows.entries()) {
    const problem = (field: ParamProblem['field'], why: string): ParamsRead => ({
      problem: { row: at, field, message: `Parameter ${at + 1}: ${why}` },
    });
    if (row.name === '') return problem('name', 'it has no name.');
    if (row.name.length > LONGEST) return problem('name', 'the name is too long.');
    if (!NAME.test(row.name)) {
      return problem('name', 'a name is letters, digits and _, and does not begin with a digit.');
    }
    if (params.has(row.name)) return problem('name', 'an earlier parameter has this name.');
    try {
      params.set(row.name, checked(row));
    } catch (error) {
      if (error instanceof Refused) return problem('value', error.message);
      if (!(error instanceof WireError)) throw error;
      return problem('value', WHY[error.kind] ?? 'the value cannot be sent.');
    }
  }
  return { params };
}
