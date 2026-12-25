/** The controls of a statement's parameters: a button, and the rows it opens. */
import { memo, useRef, useState, useSyncExternalStore } from 'react';
import { PARAM_TYPES, type ParamType } from '../format/params.ts';
import { add, change, get, getFault, type Row, remove, subscribe } from '../state/params.ts';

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
      {/* From two lines to six, and past that it scrolls. */}
      <textarea
        {...typed}
        rows={Math.max(2, row.value.split('\n', 6).length)}
        aria-describedby={saidBy}
      />
      {saidBy && <small id={saidBy}>{said}</small>}
    </>
  );
});

export function Params() {
  const rows = useSyncExternalStore(subscribe, get, get);
  const fault = useSyncExternalStore(subscribe, getFault, getFault);
  const [open, setOpen] = useState(false);
  /** The row just added, whose name is to take the focus once it is drawn. */
  const added = useRef<number>(undefined);
  const adder = useRef<HTMLButtonElement>(null);
  return (
    <>
      <button
        type="button"
        // The name stays as it is; the number says that there are some, also while they are shut.
        aria-label="Parameters"
        aria-describedby={rows.length > 0 ? 'params-count' : undefined}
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
        Parameters{rows.length > 0 && ` ${rows.length}`}
      </button>
      {rows.length > 0 && (
        <span id="params-count" hidden>
          {rows.length === 1 ? '1 parameter' : `${rows.length} parameters`}
        </span>
      )}
      {open && (
        <section id="params" className="params" aria-label="Statement parameters">
          {rows.length > 0 && (
            <table>
              <thead>
                <tr>
                  <th scope="col">Row</th>
                  <th scope="col">Name</th>
                  <th scope="col">Type</th>
                  <th scope="col">Value</th>
                  <td />
                </tr>
              </thead>
              <tbody>
                {rows.map((row, n) => (
                  <tr key={row.id}>
                    <th scope="row">{n + 1}</th>
                    <td>
                      <span aria-hidden="true">$</span>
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
                      <button
                        type="button"
                        aria-label={`Remove parameter ${n + 1}`}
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
                      >
                        Remove
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          )}
          <div>
            <button
              ref={adder}
              type="button"
              onClick={({ detail }) => {
                if (detail <= 1) added.current = add();
              }}
              onKeyDown={(event) => {
                if (event.repeat && event.key === 'Enter') event.preventDefault();
              }}
            >
              Add parameter
            </button>
            <p>Held in this page only, never stored.</p>
          </div>
        </section>
      )}
    </>
  );
}
