/** The two views of a result's rows, and the tabs that choose between them. */
import type { KeyboardEvent } from 'react';
import type { Lines, Table } from '../format/json.ts';
import { JsonView } from './json-view.tsx';
import type { Tone } from './mark.tsx';
import { TableView } from './table-view.tsx';

export type View = 'table' | 'json';

const TABS: [View, string][] = [
  ['table', 'Table'],
  ['json', 'JSON'],
];

interface Props {
  id: number;
  table: Table;
  count: number;
  lines: Lines;
  view: View;
  onView: (view: View) => void;
  /** The first column of the table's page. */
  from: number;
  onFrom: (from: number) => void;
  /** The tone of the line under a table that is not the whole answer. */
  short?: Tone;
}

export function Views(props: Props) {
  const { id, table, count, lines, view, onView, from, onFrom, short } = props;
  /** Either arrow goes to the other of the two, which is chosen at once. */
  const turn = (event: KeyboardEvent<HTMLDivElement>) => {
    // With a key held that gives an arrow another meaning, it keeps it.
    if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
    event.preventDefault();
    const other = view === 'table' ? 'json' : 'table';
    onView(other);
    event.currentTarget.querySelector<HTMLElement>(`#tab-${id}-${other}`)?.focus();
  };
  return (
    <>
      <div className="tabs" role="tablist" aria-label={`View of result ${id}`} onKeyDown={turn}>
        {TABS.map(([each, label]) => (
          <button
            key={each}
            type="button"
            role="tab"
            id={`tab-${id}-${each}`}
            aria-selected={view === each}
            aria-controls={`view-${id}`}
            tabIndex={view === each ? 0 : -1}
            onClick={() => onView(each)}
          >
            {label}
          </button>
        ))}
      </div>
      <div role="tabpanel" id={`view-${id}`} aria-labelledby={`tab-${id}-${view}`}>
        {view === 'table' ? (
          <TableView
            id={id}
            table={table}
            count={count}
            from={from}
            onFrom={onFrom}
            short={short}
          />
        ) : (
          <JsonView id={id} {...lines} />
        )}
      </div>
    </>
  );
}
