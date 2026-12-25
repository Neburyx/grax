/**
 * "All indexes" on the Indexes page: the list as the server gives it, and Drop, which asks first.
 * After a refusal or a lost answer it says what the list holds, never how the request went.
 */
import type { IndexDescriptor } from '@grax/wire';
import { useEffect, useRef, useState, useSyncExternalStore } from 'react';
import { bounded, pieces } from '../format/text.ts';
import { isReadOnly, isStale, READ_ONLY_SAID, subscribeConsole } from '../state/admin.ts';
import {
  type Drop,
  drop,
  get,
  getDrops,
  type IndexList,
  read,
  sameIndex,
  subscribe,
  type Target,
} from '../state/indexes.ts';
import { DbText } from './db-text.tsx';
import { Dialog } from './dialog.tsx';
import { useRead } from './fresh.tsx';
import { EndMark } from './mark.tsx';

/** A name draws no more than this in the list, and this in the question. */
const DRAWN = 200;
const ASKED = 2000;
/** And this in the question's title, which is one text. */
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

/** A name in a plain text: its controls as escapes, and only its beginning. */
const plain = (name: string) => {
  const { shown, more } = bounded(name, TITLED);
  const drawn = pieces(shown)
    .map((piece) => piece.text)
    .join('')
    .replaceAll('\n', ' ');
  return more ? `${drawn}…` : drawn;
};

/** The same, where it is seen among other words: its direction its own. */
const isolated = (name: string) => `\u2068${plain(name)}\u2069`;

const Index = ({ label, property }: Target) => (
  <code className="ix" dir="ltr">
    :<DbText text={label} limit={DRAWN} />(<DbText text={property} limit={DRAWN} />)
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

function Notice({ of, list, stale }: { of: Drop; list: IndexList; stale: boolean }) {
  const name = <Index label={of.label} property={of.property} />;
  switch (of.state) {
    case 'held':
      return (
        <div className="note warn">
          <b>Nothing was sent for {name}</b>
          <p>{READ_ONLY_SAID}</p>
        </div>
      );
    case 'unsendable':
      return (
        <div className="note warn">
          <b>Nothing was sent for {name}</b>
          <p>This page cannot send this name.</p>
        </div>
      );
    case 'refused':
      return (
        <div className="note warn">
          <b>The server answered the drop of {name} with a refusal</b>
          <p>
            <code>{of.code}</code> A browser can send a request twice, so this alone does not say
            what became of the index. <Holds of={of} list={list} stale={stale} />
          </p>
        </div>
      );
    case 'unknown':
      return (
        <div className="note unk">
          <b>Outcome unknown: the drop of {name}</b>
          <p>
            No clear answer came. The change may still be waiting on the server, so the list can
            still change. <Holds of={of} list={list} stale={stale} />
          </p>
        </div>
      );
    default:
      return null;
  }
}

export function AdminIndexes() {
  useRead(read);
  const list = useSyncExternalStore(subscribe, get, get);
  const drops = useSyncExternalStore(subscribe, getDrops, getDrops);
  const readOnly = useSyncExternalStore(subscribeConsole, isReadOnly, isReadOnly);
  const stale = useSyncExternalStore(subscribeConsole, isStale, isStale);
  /** The index the question is about, as it was at the press. */
  const [asked, setAsked] = useState<Target>();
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

  const off = readOnly ? 'drop-off' : stale ? 'stale' : undefined;
  const indexes = list.state === 'read' ? list.indexes : [];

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
        {drops.map((each) => (
          <Notice
            key={JSON.stringify([each.label, each.property])}
            of={each}
            list={list}
            stale={stale}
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
              {indexes.map((index) => {
                const { label, property, state } = index;
                const sending = drops.some(
                  (each) => each.state === 'sending' && sameIndex(each, index),
                );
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
                    </td>
                    <td className="r">
                      {state !== 'dropping' && (
                        <button
                          type="button"
                          aria-label={`${sending ? 'Sending the drop of the' : 'Drop'} index on ${plain(label)}, ${plain(property)}`}
                          // Not `disabled`, which would drop the focus.
                          aria-disabled={sending || off !== undefined}
                          aria-describedby={off}
                          onClick={({ detail }) => {
                            if (detail > 1 || sending || off) return;
                            after.current = 'open';
                            setAsked({ label, property });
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
                  <DbText text={asked.label} limit={ASKED} />
                </b>{' '}
                nodes by{' '}
                <b>
                  <DbText text={asked.property} limit={ASKED} />
                </b>{' '}
                still work, but read every <DbText text={asked.label} limit={ASKED} /> node instead.
                No data is deleted.
              </p>
              <p>To get the index back it must be built again.</p>
            </div>
          )
        }
      >
        <div className="actions">
          {/* First, so that it has the focus when the dialog opens. */}
          <button type="button" onClick={() => setAsked(undefined)}>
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
