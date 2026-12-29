/** The panel beside a drawing: what it holds, or what one chosen node or relationship is. */
import { type Styled, shownLine, shownName } from '@grax/graph-view';
import type { Cell } from '@grax/wire';
import { useRef, useState } from 'react';
import { cellShown, cellText } from '../format/value.ts';
import { middle, shorten } from '../shorten.ts';
import { type Kind, labelSlot, type Styles } from '../state/label-colours.ts';
import { DbText, DrawnJson, DrawnText } from './db-text.tsx';
import { Details } from './details.tsx';
import { Icon } from './icon.tsx';
import { tinted, useStyles } from './style-panel.tsx';

/** A name, a label, a type or a key draws no more than this, and a panel no more rows or chips. */
const NAME = 200;
/** The panel's heading draws less: it stands above all else. */
const HEADING = 80;
const MOST = 100;

export type Tally = { drawn: number; all: number };

interface Named {
  id: string;
  /** A node's name, whole; a relationship's type. */
  whole?: string;
  caption?: string;
  entity: {
    labels?: string[];
    relationshipType?: string;
    props: Map<string, Cell>;
  } | null;
}

export interface Chosen {
  /** Set for a node. */
  node?: Named;
  /** Set for a relationship, with its ends. */
  edge?: Named & { source: Named; target: Named };
}

interface Props {
  id: number;
  chosen: Chosen | undefined;
  /** What the reader has chosen to stand in circles and on lines. */
  styled?: Styled | undefined;
  labels: Map<string | undefined, Tally>;
  types: Map<string, Tally>;
  /** Nodes and relationships known by their id alone. */
  idOnly: { nodes: number; edges: number };
  /** All nodes and relationships, for the headings. */
  total: { nodes: Tally; edges: Tally };
  onClose: () => void;
  /** Asks how a label or a type is to look, at its chip. */
  onStyle: (kind: Kind, name: string, chip: HTMLElement) => void;
  /** Asks for the menu of the chosen one, at its button. */
  onMore: (button: HTMLElement) => void;
}

type Counts = Pick<Props, 'labels' | 'types' | 'idOnly' | 'total' | 'onStyle'>;

const count = ({ drawn, all }: Tally) =>
  drawn === all
    ? all.toLocaleString('en-US')
    : `${drawn.toLocaleString('en-US')} of ${all.toLocaleString('en-US')}`;

interface ChipsProps<K> {
  entries: [K, Tally][];
  chip: (key: K) => string;
  kind: Kind;
  chosen: Styles;
  onStyle: Props['onStyle'];
}

/** A name in a chip or a tag: a very long one as its start and its end. */
function Cut({ name }: { name: string }) {
  const text = middle(name, NAME);
  return <DbText text={text} limit={text.length} />;
}

/** A chip with a name is a button, which asks how that name is to look. */
function Chips<K>({ entries, chip, kind, chosen, onStyle }: ChipsProps<K>) {
  return entries.slice(0, MOST).map(([key, tally]) => {
    const body = (
      <>
        <Cut name={key === undefined ? 'No label' : String(key)} /> <span>({count(tally)})</span>
      </>
    );
    return (
      <li key={String(key)}>
        {key === undefined ? (
          <span className={`graph-chip ${chip(key)}`}>{body}</span>
        ) : (
          <button
            ref={tinted(chosen[kind].get(String(key))?.colour)}
            type="button"
            className={`graph-chip ${chip(key)}`}
            aria-haspopup="dialog"
            aria-label={`Style ${said(String(key))} (${count(tally)})`}
            onClick={(event) => onStyle(kind, String(key), event.currentTarget)}
          >
            {body}
          </button>
        )}
      </li>
    );
  });
}

function Overview({ labels, types, idOnly, total, onStyle }: Counts) {
  const chosen = useStyles();
  const byId = (many: number) =>
    many > 0 && (
      <li className="graph-chip graph-by-id">Id only ({many.toLocaleString('en-US')})</li>
    );
  return (
    <>
      <h4>Nodes ({count(total.nodes)})</h4>
      <ul className="graph-chips">
        <Chips
          kind="label"
          chosen={chosen}
          onStyle={onStyle}
          entries={[...labels]}
          chip={(label) => `graph-solid graph-n${labelSlot(label)}`}
        />
        {byId(idOnly.nodes)}
      </ul>
      {(types.size > 0 || idOnly.edges > 0) && (
        <>
          <h4>Relationships ({count(total.edges)})</h4>
          <ul className="graph-chips">
            <Chips
              kind="type"
              chosen={chosen}
              onStyle={onStyle}
              entries={[...types]}
              chip={() => 'graph-neutral'}
            />
            {byId(idOnly.edges)}
          </ul>
        </>
      )}
    </>
  );
}

/** A name as a control is called by it: cut, and what cannot be seen as its escape. */
const said = (name: string) => shorten(name, NAME);

interface ValueProps {
  name: string;
  value: Cell;
  onWhole: (button: HTMLButtonElement) => void;
}

/** One property's value, as the table writes it, and a way to the whole of a long one. */
function Value({ name, value, onWhole }: ValueProps) {
  const { shown, more, quoted } = cellShown([value], 0);
  const Drawn = quoted ? DrawnJson : DrawnText;
  const kind =
    typeof value === 'string'
      ? 'graph-string'
      : typeof value === 'number' || (value as { type?: string } | null)?.type?.match(/int|float/)
        ? 'graph-number'
        : undefined;
  return (
    <dd className={kind}>
      <Drawn shown={shown} more={more} />
      {more > 0 && (
        <button
          type="button"
          className="graph-whole"
          aria-label={`Show whole: ${said(name)}`}
          onClick={(event) => onWhole(event.currentTarget)}
        >
          Show whole
        </button>
      )}
    </dd>
  );
}

function Properties({ id, props }: { id: number; props: Map<string, Cell> }) {
  /** The key whose whole value is shown. */
  const [open, setOpen] = useState<string>();
  const closer = useRef<HTMLButtonElement>(null);
  /** The button that opened it, which the focus returns to. */
  const opener = useRef<HTMLButtonElement>(null);
  const whole = open === undefined ? undefined : cellText(props.get(open) ?? null);
  const all = [...props];
  return (
    <>
      <h4>Properties</h4>
      {all.length === 0 && <p className="graph-quiet">None</p>}
      <dl>
        {all.slice(0, MOST).map(([key, value]) => (
          <div key={key}>
            <dt>
              <DbText text={key} limit={NAME} />
            </dt>
            <Value
              name={key}
              value={value}
              onWhole={(button) => {
                opener.current = button;
                setOpen(key);
              }}
            />
          </div>
        ))}
      </dl>
      {all.length > MOST && (
        <p className="graph-quiet">
          and {(all.length - MOST).toLocaleString('en-US')} more: the Table view holds them
        </p>
      )}
      {open !== undefined && whole && (
        <Details
          key={open}
          id={id}
          title={open}
          text={whole.text}
          plain={!whole.quoted}
          onClose={() => {
            setOpen(undefined);
            opener.current?.focus();
          }}
          closer={closer}
        />
      )}
    </>
  );
}

/** A row of the facts: an id, or an end of a relationship. */
function Fact({ name, value, also }: { name: string; value: string; also?: string }) {
  return (
    <div>
      <dt>{name}</dt>
      <dd>
        <DbText text={value} limit={NAME} />
        {also !== undefined && also !== value && (
          <>
            {' '}
            <DbText text={also} limit={NAME} />
          </>
        )}
      </dd>
    </div>
  );
}

export function GraphDetails(props: Props) {
  const { id, chosen, styled, labels, types, idOnly, onClose, onMore } = props;
  const { node, edge } = chosen ?? {};
  const item = node ?? edge;
  const styles = useStyles();
  /** An end's name, beside its id: nothing where the name says no more than that. */
  const beside = (end: Named) => {
    const name = shownName(end, styled);
    return name === `id ${end.id}` ? undefined : name;
  };
  return (
    <aside
      className="graph-panel"
      aria-label={`Details of the drawing of result ${id}`}
      // biome-ignore lint/a11y/noNoninteractiveTabindex: a box that scrolls is scrolled by keys too.
      tabIndex={0}
    >
      <header>
        <h3 aria-live="polite">
          <DbText
            text={node ? shownName(node, styled) : edge ? shownLine(edge, styled) : 'Overview'}
            limit={HEADING}
          />
        </h3>
        <button
          type="button"
          className="graph-close"
          aria-label={`Close details: result ${id}`}
          onClick={onClose}
        >
          ×
        </button>
      </header>
      {!item && (
        <Overview
          labels={labels}
          types={types}
          idOnly={idOnly}
          total={props.total}
          onStyle={props.onStyle}
        />
      )}
      {item && (
        <div className="graph-who">
          <div className="graph-tags">
            {node?.entity?.labels?.slice(0, MOST).map((label) => (
              <span key={label} className="graph-tag">
                <span
                  ref={tinted(styles.label.get(label)?.colour)}
                  className={`graph-dot graph-n${labelSlot(label)}`}
                  aria-hidden="true"
                />
                <Cut name={label} />
              </span>
            ))}
            {edge && <span className="graph-tag">Relationship</span>}
          </div>
          <button
            type="button"
            className="graph-more"
            aria-haspopup="menu"
            aria-label={`More for the chosen one: result ${id}`}
            title="More"
            onClick={(event) => onMore(event.currentTarget)}
          >
            <Icon name="dots" />
          </button>
        </div>
      )}
      {(node?.entity?.labels?.length ?? 0) > MOST && (
        <p className="graph-quiet">
          and {((node?.entity?.labels?.length ?? 0) - MOST).toLocaleString('en-US')} more labels:
          the Table view holds them
        </p>
      )}
      {item && !item.entity && (
        <p className="graph-quiet">
          The statement did not return this {node ? 'node' : 'relationship'}: only its id is in the
          result.
        </p>
      )}
      {item && (
        <dl>
          <Fact name="id" value={item.id} />
          {edge && (
            <>
              <Fact name="from" value={edge.source.id} also={beside(edge.source)} />
              <Fact name="to" value={edge.target.id} also={beside(edge.target)} />
            </>
          )}
        </dl>
      )}
      {item?.entity && (
        <Properties key={`${node ? 'n' : 'e'}${item.id}`} id={id} props={item.entity.props} />
      )}
    </aside>
  );
}
