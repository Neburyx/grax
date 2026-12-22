import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { describe, expect, it } from 'vitest';
import {
  type Cell,
  decodeCell,
  decodeResponse,
  type PlanNode,
  WireError,
  type WireErrorKind,
  type WireResponse,
} from '../../src/index.ts';
import { corpusFiles, type Entry, manifest, partitionProblems, textOf } from './corpus.ts';

const int = (value: number | bigint) => ({ type: 'int', value }) as const;
const float = (text: string) => ({ type: 'float', text }) as const;
const bytes = (...value: number[]) => ({ type: 'bytes', value: new Uint8Array(value) }) as const;
const map = (...entries: [string, Cell][]) => ({ type: 'map', entries: new Map(entries) }) as const;

let depth64: Cell = int(1);
for (let level = 0; level < 64; level++) depth64 = [depth64];

const db = '00000000000000000000000000001234';
const node = (id: string, labels: string[], ...props: [string, Cell][]) =>
  ({ type: 'node', db, id, labels, props: new Map(props) }) as const;
const path = (nodes: string[], edges: string[]) => ({ type: 'path', db, nodes, edges }) as const;

// Written from the wire specification and the values the server's fixture producer encodes.
const CELLS: Record<string, Cell> = {
  'cell.bytes': bytes(0, 1, 2, 255),
  'cell.collect_node': [
    node('42', ['Person'], ['name', 'Ada']),
    node('43', ['Person'], ['name', 'Grace']),
  ],
  'cell.database_uuid': { ...node('1', []), db: 'fedcba98765432100123456789abcdef' },
  'cell.edge': {
    type: 'edge',
    db,
    id: '5',
    relationshipType: 'KNOWS',
    src: '42',
    dst: '43',
    props: new Map([['since', int(2026)]]),
  },
  'cell.node': node('42', ['Person'], ['age', int(36)], ['name', 'Ada']),
  'cell.path': path(['42', '43'], ['5']),
  'cell.path_single_node': path(['42'], []),
  'cell.float_nan': float('nan'),
  'cell.float_neg_zero': float('-0'),
  'cell.int_unsafe': int(9007199254740992n),
  'cell.map_escape': map(['$grax-user', 'literal'], ['plain', int(1)]),
  'cell.str_lookalike': '9007199254740992',
  'control.bound_cell_depth_exact': depth64,
  'value.bool': true,
  'value.float': float('1.5'),
  'value.float_zero': float('0.0'),
  'value.int_max_safe': int(9007199254740991),
  'value.int_min_safe': int(-9007199254740991),
  'value.list': [int(1), 'two', null],
  'value.map': map(['a', map(['b', [true]])], ['k', int(3)]),
  'value.null': null,
  'value.string': 'text',
  'value.refuse_bytes': bytes(0),
  'value.refuse_inf': float('inf'),
  'value.refuse_neg_zero': float('-0'),
  'value.refuse_nested_neg_zero': [float('-0')],
  'value.refuse_reserved_key': map(['$grax-user', int(1)]),
  'value.refuse_unsafe_int': int(9007199254740992n),
};

const REFUSED: Record<string, WireErrorKind> = {
  'control.bound_cell_depth_one_over': 'nesting-too-deep',
  'control.non_canonical_base64_trailing_bits': 'invalid-base64',
  'control.non_canonical_base64_unpadded': 'invalid-base64',
  'control.non_canonical_f64_spelling': 'invalid-envelope',
  'control.non_canonical_id_leading_zero': 'invalid-entity',
  'control.non_canonical_int_native_unsafe': 'invalid-int',
  'control.non_canonical_int_tag_leading_zero': 'invalid-int',
  'control.non_canonical_int_tag_safe': 'invalid-int',
  'control.non_canonical_map_escape_unreserved': 'invalid-envelope',
  'control.non_canonical_uuid_uppercase': 'invalid-entity',
};

const handle = 'AAAAAAAAAAAAAAAAAAAAAA';
const answer = (body: WireResponse['body'], with_: string | null = handle): WireResponse => ({
  handle: with_,
  effectiveDeadline: null,
  body,
});
const table = (kind: 'rows' | 'write', column: string) =>
  answer({ kind, columns: [column], rows: [[int(1)]] });
const operator = (id: bigint, name: string, timeCoarse: string, ...children: PlanNode[]) => ({
  id,
  name,
  args: [],
  children,
  profile: { rows: 1n, work: 0n, timeCoarse },
});

const RESPONSES: Record<string, WireResponse> = {
  'response.committed': answer({ kind: 'committed' }),
  'response.ddl': answer(
    { kind: 'ddl', jobId: 0, indexId: 0, generation: 0, state: 'building' },
    null,
  ),
  'response.plan': answer({
    kind: 'plan',
    plan: { segments: [operator(0n, 'Create', '294750', operator(1n, 'Unit', '458'))] },
  }),
  'response.rows': table('rows', 'n'),
  'response.write': table('write', 'created'),
};

/** Cases that wait for their decoder, by family. */
const PENDING = Object.entries({
  admin: 'index_ddl_request index_job index_list schema',
  control: `bound_capability_entries_exact bound_capability_entries_one_over cancel_request
    cancel_response capability_advertisement deadline_clamped deadline_effective
    deadline_requested query_handle
    stream_clean stream_empty_rows stream_mid_stream_error stream_reason_administrative_termination
    stream_reason_cancelled stream_reason_commit_critical stream_reason_deadline
    stream_reason_disconnect terminal_clean terminal_error
    terminal_reason_administrative_termination terminal_reason_cancelled
    terminal_reason_commit_critical terminal_reason_deadline terminal_reason_disconnect
    unsupported_version_cancel_request unsupported_version_capability_advertisement
    unsupported_version_error_response unsupported_version_health_response
    unsupported_version_index_ddl_request unsupported_version_index_job
    unsupported_version_index_list unsupported_version_ndjson_header
    unsupported_version_ndjson_terminal unsupported_version_request
    unsupported_version_schema_response unsupported_version_terminal_envelope`,
  error: `already_serving arithmetic_overflow busy cancelled capacity_error codec_error corruption
    database_busy ddl_requires_auto_commit deadline_exceeded edge_not_found index_already_exists
    index_encoding_error index_job_not_found index_not_found internal_error invalid_argument
    invalid_configuration invalid_query io_error migration_required missing_endpoint
    node_has_edges node_not_found request_too_large resource_limit response_buffer_overflow
    scheduler_already_running scheduler_panicked scheduler_stopped syntax_error type_error
    undefined_variable unknown_function unknown_parameter unsupported_file unsupported_statement
    unsupported_version write_too_large`,
  health: 'capability_default capability_populated',
  ndjson: 'header row terminal_clean',
  request: 'framing_ndjson mode_auto mode_read mode_write params requested_deadline',
}).flatMap(([family, names]) => names.split(/\s+/).map((name) => `${family}.${name}`));

/** Every decoder with the cases it owns. The tests and `HANDLED` both come from this list. */
const DECODERS = [
  { decode: decodeCell, expected: CELLS, refused: REFUSED },
  {
    decode: decodeResponse,
    expected: RESPONSES,
    refused: { 'control.unsupported_version_response': 'version-mismatch' as const },
  },
];
const ACCEPTED = DECODERS.flatMap(({ decode, expected }) =>
  Object.entries(expected).map(([id, value]) => [id, value, decode] as const),
);
const REFUSALS = DECODERS.flatMap(({ decode, refused }) =>
  Object.entries(refused).map(([id, kind]) => [id, kind, decode] as const),
);
const HANDLED = [...ACCEPTED, ...REFUSALS].map(([id]) => id);
const entries = manifest();
const source = (id: string) => textOf(entries.find((entry) => entry.id === id)?.path ?? '');

/** Whether the value needs no envelope and no escape (`grax-wire`'s native value model). */
function isNative(cell: Cell): boolean {
  if (cell === null || typeof cell !== 'object') return true;
  if (Array.isArray(cell)) return cell.every(isNative);
  if (cell.type === 'int') return typeof cell.value === 'number';
  if (cell.type === 'float') return !['nan', 'inf', '-inf', '-0'].includes(cell.text);
  if (cell.type !== 'map') return false;
  return [...cell.entries].every(([key, value]) => !key.startsWith('$grax') && isNative(value));
}

describe('fixture cells', () => {
  it('reads nothing the walk did not find', () => {
    expect(() => textOf('cell/../manifest.json')).toThrow('not a file of the corpus');
  });

  it.each(['cell/manifest.json', 'cell'])('refuses a link to %s', (target) => {
    const root = mkdtempSync(join(tmpdir(), 'corpus-'));
    try {
      mkdirSync(join(root, 'cell/empty'), { recursive: true });
      writeFileSync(join(root, 'cell/manifest.json'), '1');
      expect(corpusFiles(root)).toEqual(['cell/manifest.json']);
      symlinkSync(join(root, target), join(root, 'cell/link'));
      expect(() => corpusFiles(root)).toThrow('neither a file nor a folder: cell/link');
    } finally {
      rmSync(root, { recursive: true });
    }
  });

  it('lists every file, and every JSON case as handled or pending', () => {
    expect(partitionProblems(entries, corpusFiles(), HANDLED, PENDING)).toEqual([]);
    expect([HANDLED.length, PENDING.length]).toEqual([44, 90]);
  });

  it.each(ACCEPTED)('decodes %s', (id, expected, decode) => {
    expect(decode(source(id))).toEqual(expected);
  });

  it.each(REFUSALS)('refuses %s as %s', (id, kind, decode) => {
    expect(() => decode(source(id))).toThrow(new WireError(kind));
  });

  it.each(Object.keys(CELLS).filter((id) => id.startsWith('value.')))(
    'classifies %s by its name',
    (id) => {
      expect(isNative(decodeCell(source(id)))).toBe(!id.startsWith('value.refuse_'));
    },
  );
});

describe('partition', () => {
  const entry = { id: 'cell.a', path: 'cell/a.json', family: 'cell', encoding: 'json' };
  const twin = { id: 'cell.b.protobuf', path: 'cell/b.pb', family: 'cell', encoding: 'protobuf' };
  const good: [Entry[], string[], string[], string[]] = [
    [entry, twin],
    [entry.path, twin.path],
    ['cell.a'],
    [],
  ];
  const listed = (change: Partial<Entry>): Partial<typeof good> => [
    [{ ...entry, ...change }, twin],
  ];

  it('accepts a closed corpus', () => {
    expect(partitionProblems(...good)).toEqual([]);
  });

  it.each<[string, Partial<typeof good>]>([
    ['empty manifest', [[], [], [], []]],
    ['nothing is handled', [undefined, undefined, [], ['cell.a']]],
    ['duplicate id', [[entry, twin, entry]]],
    ['duplicate path', [[entry, { ...twin, path: entry.path }], [entry.path]]],
    ['claimed twice', [undefined, undefined, undefined, ['cell.a']]],
    ['missing file', [undefined, [twin.path]]],
    ['unlisted file', [undefined, [entry.path, twin.path, 'cell/c.json']]],
    ['neither handled nor pending', [undefined, undefined, ['cell.b']]],
    ['not a case of the manifest', [undefined, undefined, undefined, ['cell.b']]],
    ['misnamed', listed({ family: 'new' })],
    ['misnamed', listed({ id: 'value.a' })],
    ['misnamed', listed({ path: 'value/a.json' })],
    ['misnamed', listed({ path: 'cell/other.json' })],
    ['misnamed', listed({ encoding: 'cbor' })],
    ['misnamed', listed({ encoding: 'protobuf' })],
    ['misnamed', [[entry, { ...twin, path: 'cell/b.json' }]]],
  ])('reports %s', (problem, change) => {
    const [a, b, c, d] = good.map((kept, at) => change[at] ?? kept) as typeof good;
    expect(partitionProblems(a, b, c, d).join('\n')).toContain(problem);
  });
});
