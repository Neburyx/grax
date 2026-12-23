/**
 * What the page writes for what it received. Each kind of value has its own spelling, so that none
 * passes for another: only a string is in quotes.
 */
import type { RunEnd, RunResult } from '@grax/client';
import type { Cell } from '@grax/wire';

/** What would not be seen, or would change how its neighbours are. */
const UNSEEN = /[\p{Cc}\p{Cf}\p{Zl}\p{Zp}\p{Default_Ignorable_Code_Point}]|(?! )\p{Zs}/gu;
const escaped = (unit: string) => `\\u${unit.charCodeAt(0).toString(16).padStart(4, '0')}`;

/** A string or a name, as JSON spells it, with what would not be seen written out. */
export const quoted = (text: string) =>
  JSON.stringify(text).replace(UNSEEN, (found) => found.split('').map(escaped).join(''));

const list = (items: string[]) => `[${items.join(',')}]`;
const entries = (map: Map<string, Cell>) =>
  list(Array.from(map, ([name, value]) => list([quoted(name), shown(value)])));

export function shown(cell: Cell): string {
  if (cell === null || typeof cell === 'boolean') return `${cell}`;
  if (typeof cell === 'string') return quoted(cell);
  if (Array.isArray(cell)) return list(cell.map(shown));
  switch (cell.type) {
    case 'int':
      return `${cell.value}`;
    // As it was spelled: `1.0` stays apart from the integer `1`, and `-0` from `0`.
    case 'float':
      return cell.text;
    case 'bytes':
      return `bytes[hex:${Array.from(cell.value, (b) => b.toString(16).padStart(2, '0')).join('')}]`;
    case 'map':
      return `map${entries(cell.entries)}`;
    case 'node':
      return `node{db:${quoted(cell.db)},id:${quoted(cell.id)},labels:${list(cell.labels.map(quoted))},props:${entries(cell.props)}}`;
    case 'edge':
      return `edge{db:${quoted(cell.db)},id:${quoted(cell.id)},type:${quoted(cell.relationshipType)},src:${quoted(cell.src)},dst:${quoted(cell.dst)},props:${entries(cell.props)}}`;
    case 'path':
      return `path{db:${quoted(cell.db)},nodes:${list(cell.nodes.map(quoted))},edges:${list(cell.edges.map(quoted))}}`;
  }
}

/** The lines of an answer that came whole in one document; a stream's lines came as it did. */
export function linesOf(end: RunEnd): string[][] {
  if (end.kind !== 'response' || !('rows' in end.response.body)) return [];
  const { columns, rows } = end.response.body;
  return [columns.map(quoted), ...rows.map((row) => row.map(shown))];
}

/** The end in words. Anything but a whole answer says so before all else. */
export function words(end: RunResult): string {
  if (end.state !== 'unknown') return told(end);
  return `unknown, ${end.text ?? 'the statement may have run'}: ${detail(end)}`;
}

/** What is known of an end whose outcome is not, without a word on how the statement fared. */
function detail(end: RunResult): string {
  const partial = 'any rows shown may not be all';
  switch (end.kind) {
    case 'stream':
    case 'terminal': {
      const { body } = end.end;
      if (body.kind === 'reason') return body.reason;
      return body.kind === 'error' ? body.code : end.kind;
    }
    case 'refused':
      return end.error.code;
    case 'failure':
      return `${end.failure}, ${partial}`;
    case 'version-mismatch':
      return `version-mismatch (${end.source}), ${partial}`;
    case 'response':
      return end.kind;
  }
}

function told(end: RunResult): string {
  switch (end.kind) {
    case 'response': {
      const { body } = end.response;
      if (body.kind === 'ddl') {
        return `complete: index job ${body.jobId}, index ${body.indexId}, generation ${body.generation}, ${body.state}`;
      }
      if (body.kind === 'plan') return 'complete: a plan, which this page does not show';
      return body.kind === 'committed' ? 'complete: committed' : 'complete';
    }
    case 'stream':
    case 'terminal': {
      if (end.state === 'complete') return 'complete';
      const { body } = end.end;
      const rows = end.kind === 'stream' ? 'rows shown may not be all' : 'no rows came';
      if (body.kind === 'reason') return `ended early, ${rows}: ${body.reason}`;
      return `failed, ${rows}: ${body.kind === 'error' ? body.code : end.kind}`;
    }
    case 'refused': {
      const plan = end.error.partialPlan
        ? ', with a partial plan, which this page does not show'
        : '';
      return `refused: ${end.error.code}${plan}`;
    }
    case 'failure':
      return `failed, any rows shown may not be all: ${end.failure}`;
    case 'version-mismatch':
      return `failed, any rows shown may not be all: version-mismatch (${end.source})`;
  }
}
