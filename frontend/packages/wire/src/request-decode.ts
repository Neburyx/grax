/** Reads parameters as they are written, and a whole request as the server's corpus holds one. */
import { type Cell, cellAt } from './cells.ts';
import {
  known,
  member,
  objectOf,
  only,
  stringIn,
  U64_MAX,
  unsigned,
  versioned,
} from './document.ts';
import { WireError } from './error.ts';
import { utf8Length } from './health.ts';
import { type Node, readDocument } from './reader.ts';
import { MAX_BODY, type StatementRequest } from './request.ts';
import { handleOf } from './response.ts';

function refuseEntities(cell: Cell): void {
  if (cell === null || typeof cell !== 'object') return;
  if (!Array.isArray(cell) && cell.type !== 'map') {
    if (['node', 'edge', 'path'].includes(cell.type)) throw new WireError('invalid-entity');
    return;
  }
  for (const each of Array.isArray(cell) ? cell : cell.entries.values()) refuseEntities(each);
}

function bounded(text: string): void {
  // The length first: a unit is at least a byte.
  if (text.length > MAX_BODY || utf8Length(text) > MAX_BODY) throw new WireError('too-large');
}

/** A parameter object: each value is a cell of its own, under the limits of one. */
function paramsAt(text: string, node: Node): Map<string, Cell> {
  const params = new Map<string, Cell>();
  for (const [name, each] of objectOf(text, node)) {
    const cell = cellAt(text, each);
    refuseEntities(cell);
    params.set(name, cell);
  }
  return params;
}

/** Parameters written by themselves; the whole of them is under the limit of a request body. */
export function decodeParams(text: string): Map<string, Cell> {
  bounded(text);
  return paramsAt(text, readDocument(text));
}

export function decodeRequest(text: string): Required<StatementRequest> {
  bounded(text);
  const names = ['query_handle', 'requested_deadline', 'statement', 'params', 'mode', 'framing'];
  const members = versioned(text, ...names);
  const at = (name: string) => member(members, name);
  const deadline = members.get('requested_deadline');
  const timeoutMs = () => {
    const inner = only(objectOf(text, at('requested_deadline')), 'timeout_ms');
    return unsigned(text, member(inner, 'timeout_ms'), U64_MAX);
  };
  const params = paramsAt(text, at('params'));
  return {
    queryHandle: handleOf(text, at('query_handle')),
    requestedDeadline: deadline && deadline.kind !== 'null' ? { timeoutMs: timeoutMs() } : null,
    statement: stringIn(text, at('statement')),
    params,
    mode: known(text, at('mode'), ['auto', 'read', 'write']),
    framing: known(text, at('framing'), ['json', 'ndjson']),
  };
}
