/** What the colours and signs of a drawing stand for. */
import { DbText } from './db-text.tsx';

/** A label of the drawing: `undefined` for nodes with none, which have no sign. */
export interface LegendEntry {
  label: string | undefined;
  /** Written inside each of its nodes: colour is not the only sign. */
  sign: string;
  /** Its colour, 1 to 6 by its name; 0 is grey, for no label. */
  slot: number;
  count: number;
  /** How many there are, where some are hidden. */
  all?: number;
}

/** No more labels are listed than this. */
const MOST = 12;
const NAME = 40;

interface Props {
  id: number;
  entries: readonly LegendEntry[];
  /** The nodes known by their id alone, which are drawn as rings. */
  idOnly: number;
}

export function GraphLegend({ id, entries, idOnly }: Props) {
  const more = entries.length - MOST;
  return (
    <ul className="graph-legend" aria-label={`Labels in the drawing of result ${id}`}>
      {entries.slice(0, MOST).map(({ label, sign, slot, count, all }) => (
        <li key={label ?? ''}>
          <span className={`graph-mark graph-n${slot}`} aria-hidden="true">
            {sign}
          </span>
          {label === undefined ? 'No label' : <DbText text={label} limit={NAME} />}{' '}
          {count.toLocaleString('en-US')}
          {all !== undefined && all !== count && ` of ${all.toLocaleString('en-US')}`}
        </li>
      ))}
      {more > 0 && <li>and {more.toLocaleString('en-US')} more labels</li>}
      {idOnly > 0 && (
        <li>
          <svg className="graph-mark" viewBox="0 0 18 18" aria-hidden="true">
            <circle cx="9" cy="9" r="7.5" />
          </svg>
          Id only {idOnly.toLocaleString('en-US')}
        </li>
      )}
    </ul>
  );
}
