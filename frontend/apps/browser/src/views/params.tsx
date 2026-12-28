/** The controls of a statement's parameters: a button, and the rows it opens. */
import { memo, type ReactNode, useRef, useState, useSyncExternalStore } from 'react';
import { PARAM_TYPES, type ParamType } from '../format/params.ts';
import { add, change, get, getFault, type Row, remove, subscribe } from '../state/params.ts';
import { Icon, IconButton } from './icon.tsx';

/** The types whose values are written over as many lines as they take. */
const OF_LINES: readonly ParamType[] = ['string', 'list', 'map'];
const HINTS: Partial<Record<ParamType, string>> = {
  integer: 'digits',
  float: '1.5, 1e3, nan, inf, -inf or -0',
  bytes: 'base64',
  list: '[1, "two"]',
  map: '{"key": 1}',
};
/** What a field of lines does not do as it may be expected to. */
const SAID: Partial<Record<ParamType, string>> = {
  string: 'Line breaks are sent as LF. A CR cannot be typed here.',
  list: 'Line breaks inside a string are typed as \\n. A CR in one is typed as \\r.',
  map: 'Line breaks inside a string are typed as \\n. A CR in one is typed as \\r.',
};

/** What is typed is not to be kept by the browser, nor corrected by it. */
const TYPED = {
  autoComplete: 'off',
  autoCorrect: 'off',
  autoCapitalize: 'off',
  spellCheck: false,
} as const;

interface ValueProps {
  row: Row;
  at: number;
  invalid: boolean;
}

/**
 * The field of a row's value, to be made anew when the row's type changes. Drawn again only for its
 * own row: a long value is not gone through at every key press in another.
 */
export const Value = memo(function Value({ row, at, invalid }: ValueProps) {
  // A one-line field would hold line breaks and not show them. Chosen once, so that the field is
  // not exchanged while it is typed in.
  const [ofLines] = useState(() => OF_LINES.includes(row.type) || row.value.includes('\n'));
  const label = `Value of parameter ${at}`;
  if (row.type === 'null') return null;
  if (row.type === 'boolean') {
    return (
      <select
        aria-label={label}
        value={row.value}
        onChange={(event) => change(row.id, { value: event.target.value })}
      >
        <option value="true">true</option>
        <option value="false">false</option>
      </select>
    );
  }
  const typed = {
    ...TYPED,
    className: 'value',
    'aria-label': label,
    'aria-invalid': invalid,
    placeholder: HINTS[row.type],
    value: row.value,
    onChange: (event: { target: { value: string } }) =>
      change(row.id, { value: event.target.value }),
  };
  if (!ofLines) return <input type="text" {...typed} />;
  const said = SAID[row.type];
  const saidBy = said === undefined ? undefined : `params-said-${row.id}`;
  return (
    <>
      {/* From one line to six, and past that it scrolls. */}
      <textarea {...typed} rows={row.value.split('\n', 6).length} aria-describedby={saidBy} />
      {/* Always its field's description; seen once there is a line break, when it matters. */}
      {saidBy && (
        <small id={saidBy} className={row.value.includes('\n') ? undefined : 'unseen'}>
          {said}
        </small>
      )}
    </>
  );
});

interface Props {
  /** What stands before the button, and after it, in the group at the right. */
  before?: ReactNode;
  children?: ReactNode;
}

export function Params({ before, children }: Props) {
  const rows = useSyncExternalStore(subscribe, get, get);
  const fault = useSyncExternalStore(subscribe, getFault, getFault);
  const [open, setOpen] = useState(false);
  /** The row just added, whose name is to take the focus once it is drawn. */
  const added = useRef<number>(undefined);
  const adder = useRef<HTMLButtonElement>(null);
  return (
    <>
      {/* Together, so that in a narrow window they go to a next line as one. */}
      <div className="tools-end">
        {before}
        <button
          type="button"
          className="btn plain"
          aria-expanded={open}
          aria-controls={open ? 'params' : undefined}
          // Neither the second click of a pair nor a held key shuts what was just opened.
          onClick={({ detail }) => {
            if (detail <= 1) setOpen(!open);
          }}
          onKeyDown={(event) => {
            if (event.repeat && event.key === 'Enter') event.preventDefault();
          }}
        >
          <Icon name="params" />
          {/* The number says that there are some, also while they are shut. */}
          Parameters{rows.length > 0 && ` ${rows.length}`}
        </button>
        {children}
      </div>
      {open && (
        <section id="params" className="params" aria-label="Statement parameters">
          {rows.length > 0 && (
            <table>
              <thead>
                <tr>
                  <th scope="col">
                    <span className="unseen">Row</span>
                  </th>
                  <th scope="col">Name</th>
                  <th scope="col">Type</th>
                  <th scope="col">Value</th>
                  <td />
                </tr>
              </thead>
              <tbody>
                {rows.map((row, n) => (
                  <tr key={row.id}>
                    <th scope="row">
                      <span className="unseen">{n + 1}</span>
                    </th>
                    <td>
                      <span className="dollar" aria-hidden="true">
                        $
                      </span>
                      <input
                        {...TYPED}
                        type="text"
                        // A focus also scrolls the row into sight.
                        ref={(input) => {
                          if (!input || added.current !== row.id) return;
                          added.current = undefined;
                          input.focus();
                        }}
                        aria-label={`Name of parameter ${n + 1}`}
                        aria-invalid={fault?.id === row.id && fault.field === 'name'}
                        value={row.name}
                        onChange={(event) => change(row.id, { name: event.target.value })}
                      />
                    </td>
                    <td>
                      <select
                        aria-label={`Type of parameter ${n + 1}`}
                        value={row.type}
                        onChange={(event) =>
                          change(row.id, { type: event.target.value as ParamType })
                        }
                      >
                        {PARAM_TYPES.map((type) => (
                          <option key={type} value={type}>
                            {type}
                          </option>
                        ))}
                      </select>
                    </td>
                    <td>
                      <Value
                        key={row.type}
                        row={row}
                        at={n + 1}
                        invalid={fault?.id === row.id && fault.field === 'value'}
                      />
                    </td>
                    <td>
                      <IconButton
                        icon="trash"
                        label={`Remove parameter ${n + 1}`}
                        tip="Remove"
                        // The second click of a pair lands on the row that moved up.
                        onClick={({ currentTarget, detail }) => {
                          if (detail > 1) return;
                          // The focus would go with the row: to the next one's button, or to Add.
                          const next = currentTarget.closest('tr')?.nextElementSibling;
                          (next?.querySelector('button') ?? adder.current)?.focus();
                          remove(row.id);
                        }}
                        // A held key removes one row.
                        onKeyDown={(event) => {
                          if (event.repeat && event.key === 'Enter') event.preventDefault();
                        }}
                      />
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
          <div className="params-more">
            <button
              ref={adder}
              type="button"
              className="btn plain"
              onClick={({ detail }) => {
                if (detail <= 1) added.current = add();
              }}
              onKeyDown={(event) => {
                if (event.repeat && event.key === 'Enter') event.preventDefault();
              }}
            >
              <Icon name="plus" />
              Add parameter
            </button>
            <p>Held in this page only, never stored.</p>
          </div>
        </section>
      )}
    </>
  );
}
