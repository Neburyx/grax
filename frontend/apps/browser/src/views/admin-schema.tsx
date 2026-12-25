/**
 * The Schema page, under its head: every label, relationship type and property key, each list with
 * its count and a page at a time. The names are those of the schema store, which the console's
 * drawer and completion read too, so that a label has one colour everywhere.
 */
import { useId, useState, useSyncExternalStore } from 'react';
import { COLUMNS, page } from '../format/window.ts';
import { labelSlot } from '../state/label-colours.ts';
import { get, reload, subscribe } from '../state/schema.ts';
import { DbText } from './db-text.tsx';
import { useRead } from './fresh.tsx';

/** A name draws no more than this. */
const DRAWN = 200;

const read = () => reload().then((outcome) => outcome === 'changed' || outcome === 'same');

const count = (n: number) => n.toLocaleString('en-US');

interface Props {
  title: string;
  names: readonly string[];
  /** Each name as a chip in its label's colour. */
  coloured?: boolean;
}

/** One kind of name. There may be tens of thousands. */
function Names({ title, names, coloured }: Props) {
  const heading = useId();
  const [from, setFrom] = useState(0);
  // A list that got shorter under a later page shows its last one.
  const last = Math.max(0, Math.floor((names.length - 1) / COLUMNS) * COLUMNS);
  const [start, end] = page(Math.min(from, last), names.length);
  const kind = title.toLowerCase();
  return (
    <section>
      <h2 id={heading}>
        {title} <span className="quiet">{count(names.length)}</span>
      </h2>
      {names.length > COLUMNS && (
        <div className="names-pages">
          {/* Not `disabled`, which would drop the focus at an end. */}
          <button
            type="button"
            aria-label={`Previous ${kind}`}
            aria-disabled={start === 0}
            onClick={() => setFrom(Math.max(0, start - COLUMNS))}
          >
            Previous
          </button>
          <span role="status">
            {count(start + 1)}–{count(end)} of {count(names.length)}
          </span>
          <button
            type="button"
            aria-label={`Next ${kind}`}
            aria-disabled={end === names.length}
            onClick={() => setFrom(Math.min(last, start + COLUMNS))}
          >
            Next
          </button>
        </div>
      )}
      {names.length === 0 ? (
        <p className="none">None yet.</p>
      ) : (
        <ul className="names" aria-labelledby={heading}>
          {names.slice(start, end).map((name) => (
            <li key={name}>
              <span className={coloured ? `name-label graph-n${labelSlot(name)}` : 'name-plain'}>
                <DbText text={name} limit={DRAWN} />
              </span>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

export function AdminSchema() {
  useRead(read);
  const schema = useSyncExternalStore(subscribe, get, get);
  if (schema.state !== 'read') {
    return (
      <p className="none" role="status">
        {schema.state === 'unread'
          ? 'Reading the names.'
          : 'The names could not be read. Refresh to try again.'}
      </p>
    );
  }
  return (
    <div className="cols three">
      <Names title="Labels" names={schema.labels} coloured />
      <Names title="Relationship types" names={schema.relationshipTypes} />
      <Names title="Property keys" names={schema.propertyKeys} />
    </div>
  );
}
