/**
 * "All indexes" on the Indexes page: the list as the server gives it, and Drop, which asks first.
 * After a refusal or a lost answer it says what the list holds, never how the request went.
 */
import type { IndexDescriptor } from '@grax/wire';
import { useEffect, useRef, useState, useSyncExternalStore } from 'react';
import { COLUMNS, page } from '../format/window.ts';
import { middle, shorten } from '../shorten.ts';
import { isReadOnly, isStale, READ_ONLY_SAID, subscribeConsole } from '../state/admin.ts';
import {
  type Asked,
  type Drop,
  dismissDrop,
  drop,
  get,
  getDrop,
  getDrops,
  getLost,
  type IndexList,
  lastReadAt,
  read,
  replaced,
  sameIndex,
  sendable,
  subscribe,
  type Target,
  withdraw,
} from '../state/indexes.ts';
import { DbText } from './db-text.tsx';
import { Dialog } from './dialog.tsx';
import { timeOf, useRead } from './fresh.tsx';
import { EndMark } from './mark.tsx';

/** A name draws no more than this many characters in the list, its start and its end. */
const DRAWN = 200;
/** And this in the question and its title; a longer one is also given whole, in a box of its own. */
const TITLED = 60;

const STATES: Record<
  IndexDescriptor['state'],
  { mark: 'Running' | 'Complete' | 'Failed'; label: string; said: string }
> = {
  online: { mark: 'Complete', label: 'Online', said: 'online' },
  building: { mark: 'Running', label: 'Building', said: 'building' },
  failed: { mark: 'Failed', label: 'Failed', said: 'failed' },
  dropping: { mark: 'Running', label: 'Being dropped', said: 'being dropped' },
};

/** A name in a plain text: its controls as escapes, and no more than its two ends. */
const plain = (name: string) => shorten(name, TITLED).replaceAll('\n', ' ');

/** The same, where it is seen among other words: its direction its own. */
const isolated = (name: string) => `\u2068${plain(name)}\u2069`;

/** A name cut to `most` characters, drawn: a character may take two units. */
const Cut = ({ name, most }: { name: string; most: number }) => (
  <DbText text={middle(name, most)} limit={2 * most} />
);

const Index = ({ label, property }: Target) => (
  <code className="ix" dir="ltr">
    :<Cut name={label} most={DRAWN} />(<Cut name={property} most={DRAWN} />)
  </code>
);

/** What the list holds of this index, from a read asked for after the answer. */
function Holds({
  of,
  list,
  stale,
}: {
  of: Drop & { after: number };
  list: IndexList;
  stale: boolean;
}) {
  if (list.state === 'unread' || list.read <= of.after) {
    return stale ? 'This page can no longer read the list.' : 'Reading the list again.';
  }
  if (list.state === 'failed') {
    return 'The list could not be read, so what it holds now is not known.';
  }
  const found = list.indexes.find((each) => sameIndex(each, of));
  return (
    <>
      <Index label={of.label} property={of.property} />{' '}
      {found ? `is in the list, ${STATES[found.state].said}.` : 'is not in the list.'}
    </>
  );
}

/** The tone, the title and the text of what there is to say of a drop. */
function said(of: Drop, list: IndexList, stale: boolean) {
  const name = <Index label={of.label} property={of.property} />;
  switch (of.state) {
    case 'held':
      return ['warn', <>Nothing was sent for {name}</>, READ_ONLY_SAID] as const;
    case 'unsendable':
      return [
        'warn',
        <>Nothing was sent for {name}</>,
        'This page cannot send this name.',
      ] as const;
    case 'changed':
      return [
        'warn',
        <>Nothing was sent for {name}</>,
        'The list no longer holds the index that was asked about. It may have been dropped, or dropped and created again.',
      ] as const;
    case 'refused':
      return [
        'warn',
        <>The server answered the drop of {name} with a refusal</>,
        <>
          <code>{of.code}</code> A browser can send a request twice, so this alone does not say what
          became of the index. <Holds of={of} list={list} stale={stale} />
        </>,
      ] as const;
    case 'unknown':
      return [
        'unk',
        <>Outcome unknown: the drop of {name}</>,
        <>
          No clear answer came. The change may still be waiting on the server, so the list can still
          change. <Holds of={of} list={list} stale={stale} />
        </>,
      ] as const;
    default:
      return undefined;
  }
}

function Notice({
  of,
  list,
  stale,
  onDismiss,
}: {
  of: Drop;
  list: IndexList;
  stale: boolean;
  onDismiss: () => void;
}) {
  const note = said(of, list, stale);
  if (!note) return null;
  const [tone, title, text] = note;
  return (
    <div className={`note ${tone}`}>
      <b>{title}</b>
      <p>{text}</p>
      <button
        type="button"
        aria-label={`Dismiss the note on the drop of ${plain(of.label)}, ${plain(of.property)}`}
        onClick={({ detail }) => {
          if (detail <= 1) onDismiss();
        }}
      >
        Dismiss
      </button>
    </div>
  );
}

export function AdminIndexes() {
  useRead(read);
  const list = useSyncExternalStore(subscribe, get, get);
  const drops = useSyncExternalStore(subscribe, getDrops, getDrops);
  const lost = useSyncExternalStore(subscribe, getLost, getLost);
  const readOnly = useSyncExternalStore(subscribeConsole, isReadOnly, isReadOnly);
  const stale = useSyncExternalStore(subscribeConsole, isStale, isStale);
  /** The index the question is about, as it was at the press. */
  const [asked, setAsked] = useState<Asked>();
  const [from, setFrom] = useState(0);
  const cancel = useRef<HTMLButtonElement>(null);
  const heading = useRef<HTMLHeadingElement>(null);
  const after = useRef<'open' | 'sent' | undefined>(undefined);

  // After the dialog has given the focus back to its button: that button may be gone, or be about
  // to go with its row.
  useEffect(() => {
    if (asked || !after.current) return;
    if (after.current === 'sent' || document.activeElement === document.body) {
      heading.current?.focus();
    }
    after.current = undefined;
  }, [asked]);

  // After the dialog has opened: the box of long names would otherwise take the focus.
  useEffect(() => {
    if (asked) cancel.current?.focus();
  }, [asked]);

  // A list read while the question is open may show its index gone, or another in its place.
  useEffect(() => {
    if (!asked || list.state !== 'read' || !replaced(asked)) return;
    after.current = 'sent';
    setAsked(undefined);
    withdraw(asked);
  }, [asked, list]);

  const off = readOnly ? 'drop-off' : stale ? 'stale' : undefined;
  const indexes = list.state === 'read' ? list.indexes : [];
  // A list that got shorter under a later page shows its last one.
  const last = Math.max(0, Math.floor((indexes.length - 1) / COLUMNS) * COLUMNS);
  const [start, end] = page(Math.min(from, last), indexes.length);
  const readSince = lastReadAt();
  const long = asked && (asked.label.length > TITLED || asked.property.length > TITLED);

  return (
    <section className="indexes">
      <h2 id="indexes-title" ref={heading} tabIndex={-1}>
        All indexes{' '}
        {list.state === 'read' && (
          <span className="quiet">{indexes.length.toLocaleString('en-US')}</span>
        )}
      </h2>
      {readOnly && (
        <p id="drop-off" className="quiet">
          {READ_ONLY_SAID}
        </p>
      )}
      <div role="status">
        {lost > 0 && (
          <p className="quiet">
            {lost.toLocaleString('en-US')} older notes on drops with no known outcome are no longer
            kept.
          </p>
        )}
        {drops.map((each) => (
          <Notice
            key={JSON.stringify([each.label, each.property])}
            of={each}
            list={list}
            stale={stale}
            onDismiss={() => {
              dismissDrop(each);
              heading.current?.focus();
            }}
          />
        ))}
      </div>
      {list.state !== 'read' ? (
        <p className="none">
          {list.state === 'unread'
            ? 'Reading the list.'
            : 'The list could not be read. Refresh to try again.'}
        </p>
      ) : indexes.length === 0 ? (
        <p className="none">
          No indexes yet. Statements that look up a value read every node of the label.
        </p>
      ) : (
        <div className="tw">
          {indexes.length > COLUMNS && (
            <div className="schema-pages">
              {/* Not `disabled`, which would drop the focus at an end. */}
              <button
                type="button"
                className="plain"
                aria-label="Previous indexes"
                aria-disabled={start === 0}
                onClick={() => setFrom(Math.max(0, start - COLUMNS))}
              >
                Previous
              </button>
              <span role="status">
                {(start + 1).toLocaleString('en-US')}–{end.toLocaleString('en-US')} of{' '}
                {indexes.length.toLocaleString('en-US')}
              </span>
              <button
                type="button"
                className="plain"
                aria-label="Next indexes"
                aria-disabled={end === indexes.length}
                onClick={() => setFrom(Math.min(last, start + COLUMNS))}
              >
                Next
              </button>
            </div>
          )}
          <table className="list" aria-labelledby="indexes-title">
            <thead>
              <tr>
                <th scope="col">Index</th>
                <th scope="col">State</th>
                <th scope="col">
                  <span className="sr">Actions</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {indexes.slice(start, end).map((index) => {
                const { label, property, state, indexId, generation } = index;
                const sending = getDrop(index)?.state === 'sending';
                return (
                  <tr key={JSON.stringify([label, property])}>
                    <td>
                      <Index label={label} property={property} />
                    </td>
                    <td>
                      <EndMark mark={STATES[state].mark} label={STATES[state].label} />
                      {state === 'failed' && (
                        <span className="why">
                          Statements do not use it. The list does not give the reason.
                        </span>
                      )}
                      {state !== 'dropping' && !sendable(index) && (
                        <span className="why">
                          This page cannot drop it: it sends only names of the letters A to Z,
                          digits and _ that do not start with a digit.
                        </span>
                      )}
                    </td>
                    <td className="r">
                      {state !== 'dropping' && sendable(index) && (
                        <button
                          type="button"
                          aria-label={`${sending ? 'Sending the drop of the' : 'Drop'} index on ${plain(label)}, ${plain(property)}`}
                          // Not `disabled`, which would drop the focus.
                          aria-disabled={sending || off !== undefined}
                          aria-describedby={off}
                          onClick={({ detail }) => {
                            if (detail > 1 || sending || off) return;
                            after.current = 'open';
                            setAsked({ label, property, indexId, generation });
                          }}
                          // A held key would answer the question as soon as it is asked.
                          onKeyDown={(event) => {
                            if (event.repeat && event.key === 'Enter') event.preventDefault();
                          }}
                        >
                          {sending ? 'Sending' : 'Drop'}
                        </button>
                      )}
                    </td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        </div>
      )}
      <Dialog
        open={asked !== undefined}
        title={
          asked ? `Drop the index on :${isolated(asked.label)}(${isolated(asked.property)})?` : ''
        }
        onClose={() => setAsked(undefined)}
        said={
          asked && (
            <div className="drop-said">
              <p>
                Statements that look up{' '}
                <b>
                  <Cut name={asked.label} most={TITLED} />
                </b>{' '}
                nodes by{' '}
                <b>
                  <Cut name={asked.property} most={TITLED} />
                </b>{' '}
                still work, but read every <Cut name={asked.label} most={TITLED} /> node instead. No
                data is deleted.
              </p>
              {long && (
                // Reached by key, so that the keys can scroll it.
                // biome-ignore lint/a11y/useSemanticElements: a `fieldset` is for the controls of a form.
                <div
                  className="drop-names"
                  role="group"
                  aria-label="The whole label and property"
                  // biome-ignore lint/a11y/noNoninteractiveTabindex: it scrolls.
                  tabIndex={0}
                >
                  <p>
                    Label <DbText text={asked.label} limit={asked.label.length} />
                  </p>
                  <p>
                    Property <DbText text={asked.property} limit={asked.property.length} />
                  </p>
                </div>
              )}
              <p>To get the index back it must be built again.</p>
              {list.state === 'failed' && readSince !== undefined && (
                <p>
                  The list could not be read since {timeOf(readSince)}. The index may have changed
                  after that.
                </p>
              )}
            </div>
          )
        }
      >
        <div className="actions">
          {/* First, so that it has the focus when the dialog opens. */}
          <button ref={cancel} type="button" onClick={() => setAsked(undefined)}>
            Cancel
          </button>
          <button
            type="button"
            className="danger"
            // The second click of a pair on Drop may land here: it is no answer.
            onClick={({ detail }) => {
              if (detail > 1 || !asked) return;
              after.current = 'sent';
              setAsked(undefined);
              void drop(asked);
            }}
            onKeyDown={(event) => {
              if (event.repeat && event.key === 'Enter') event.preventDefault();
            }}
          >
            Drop index
          </button>
        </div>
      </Dialog>
    </section>
  );
}
