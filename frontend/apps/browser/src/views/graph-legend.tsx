/** What the colours of a drawing stand for. */
import { middle, shorten } from '../shorten.ts';
import type { Kind } from '../state/label-colours.ts';
import { DbText } from './db-text.tsx';
import { tinted, useStyles } from './style-panel.tsx';

/** A label of the drawing: `undefined` for nodes with none, which have no sign. */
export interface LegendEntry {
  label: string | undefined;
  /** Two letters of its own. Not drawn. */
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
  /** Asks how a label is to look, at its chip. */
  onStyle: (kind: Kind, name: string, chip: HTMLElement) => void;
}

export function GraphLegend({ id, entries, idOnly, onStyle }: Props) {
  const chosen = useStyles();
  const more = entries.length - MOST;
  return (
    <ul className="graph-legend" aria-label={`Labels in the drawing of result ${id}`}>
      {entries.slice(0, MOST).map(({ label, slot, count, all }) => (
        <li key={label ?? ''}>
          {(() => {
            const many = `${count.toLocaleString('en-US')}${
              all !== undefined && all !== count ? ` of ${all.toLocaleString('en-US')}` : ''
            }`;
            const body = (
              <>
                <span
                  ref={tinted(label === undefined ? undefined : chosen.label.get(label)?.colour)}
                  className={`graph-mark graph-n${slot}`}
                  aria-hidden="true"
                />
                {label === undefined ? (
                  'No label'
                ) : (
                  <DbText text={middle(label, NAME)} limit={2 * NAME} />
                )}{' '}
                ({many})
              </>
            );
            if (label === undefined) return body;
            return (
              <button
                type="button"
                className="graph-key"
                aria-haspopup="dialog"
                aria-label={`Style ${shorten(label, NAME)} (${many})`}
                onClick={(event) => onStyle('label', label, event.currentTarget)}
              >
                {body}
              </button>
            );
          })()}
        </li>
      ))}
      {more > 0 && <li>and {more.toLocaleString('en-US')} more labels</li>}
      {idOnly > 0 && (
        <li>
          <svg className="graph-mark" viewBox="0 0 18 18" aria-hidden="true">
            <circle cx="9" cy="9" r="7.5" />
          </svg>
          Id only ({idOnly.toLocaleString('en-US')})
        </li>
      )}
    </ul>
  );
}
