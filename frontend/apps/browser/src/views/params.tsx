/** The controls of a statement's parameters: a button, and the rows it opens. */
import { useRef, useState, useSyncExternalStore } from 'react';
import type { ParamType } from '../format/params.ts';
import { add, change, get, getFault, type Row, remove, subscribe } from '../state/params.ts';

/** The types that can be chosen. */
const TYPES: readonly ParamType[] = ['null', 'boolean', 'integer', 'float'];
const HINTS: Partial<Record<ParamType, string>> = {
  integer: 'digits',
  float: '1.5, 1e3, nan, inf, -inf or -0',
};

/** What is typed is not to be kept by the browser, nor corrected by it. */
const TYPED = {
  type: 'text',
  autoComplete: 'off',
  autoCorrect: 'off',
  autoCapitalize: 'off',
  spellCheck: false,
} as const;

function Value({ row, at, invalid }: { row: Row; at: number; invalid: boolean }) {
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
  return (
    <input
      {...TYPED}
      className="value"
      aria-label={label}
      aria-invalid={invalid}
      placeholder={HINTS[row.type]}
      value={row.value}
      onChange={(event) => change(row.id, { value: event.target.value })}
    />
  );
}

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
                        {TYPES.map((type) => (
                          <option key={type} value={type}>
                            {type}
                          </option>
                        ))}
                      </select>
                    </td>
                    <td>
                      <Value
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
