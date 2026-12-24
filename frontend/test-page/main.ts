import { createClient, type Released, type Run, RunRefused } from '@grax/client';
import { decodeParams } from '@grax/wire';
import { linesOf, quoted, shown, words } from './show.ts';
import { tally } from './tally.ts';

const client = createClient();
const element = <T extends HTMLElement>(id: string) => document.getElementById(id) as T;
const table = element<HTMLTableElement>('result');
const outcome = element('outcome');
const button = element<HTMLButtonElement>('run');
const stop = element<HTMLButtonElement>('stop');
/** The run that Stop would end. */
let current: Run | undefined;
/** The run whose release the outcome still speaks of. */
let latest: Run | undefined;
stop.addEventListener('click', () => current?.stop());
// Spaces within a value are part of it.
table.style.whiteSpace = 'pre-wrap';

function add(cells: string[]) {
  const line = table.insertRow();
  // As text only: nothing from the database is ever read as markup.
  for (const cell of cells) line.insertCell().textContent = cell;
}

/** What a run is asked with: what the fields hold. */
function fields() {
  const written = element<HTMLTextAreaElement>('params').value;
  const deadline = element<HTMLInputElement>('deadline').value;
  return {
    statement: element<HTMLTextAreaElement>('statement').value,
    mode: element<HTMLSelectElement>('mode').value as 'read' | 'write' | 'auto',
    params: written ? decodeParams(written) : undefined,
    // A word gives `NaN`, which the client refuses like any other bad deadline.
    deadlineMs: deadline ? Number(deadline) : undefined,
  };
}

const notSent = (error: unknown) =>
  error instanceof RunRefused ? `not sent: ${error.reason}` : 'not sent';

/** Says on an element that nothing of the run is outstanding any more. */
const release = (on: HTMLElement) => (released: Released) => {
  on.dataset.released = JSON.stringify(released);
};

// Runs beside the one of the form, which alone is shown in the table: of these only the end is told.
element('alongside').addEventListener('click', () => {
  const item = element<HTMLOListElement>('others').appendChild(document.createElement('li'));
  const text = item.appendChild(document.createElement('span'));
  try {
    const run = client.start(fields(), { header: () => {}, rows: () => {} });
    text.textContent = 'running';
    const close = item.appendChild(document.createElement('button'));
    close.type = 'button';
    close.textContent = 'Close';
    const stopIt = () => run.close();
    close.addEventListener('click', stopIt);
    void run.done.then((end) => {
      text.textContent = words(end);
      item.dataset.state = end.state;
    });
    void run.released.then((released) => {
      // With its listener: nothing keeps the run, and its answer with it, any longer.
      close.removeEventListener('click', stopIt);
      close.remove();
      release(item)(released);
    });
  } catch (error) {
    text.textContent = notSent(error);
  }
});

element('form').addEventListener('submit', async (event) => {
  event.preventDefault();
  // One run at a time: two would write into the same table.
  if (button.disabled) return;
  button.disabled = true;
  table.replaceChildren();
  outcome.textContent = 'running';
  delete outcome.dataset.kind;
  delete outcome.dataset.status;
  delete outcome.dataset.state;
  delete outcome.dataset.tally;
  delete outcome.dataset.released;
  latest = undefined;
  // In place of drawing, for measuring a large answer.
  const counted = element<HTMLInputElement>('tally').checked ? tally() : undefined;
  try {
    let run: Run;
    try {
      run = client.start(
        fields(),
        counted?.sink ?? {
          header: (columns) => add(columns.map(quoted)),
          rows: (rows) => {
            for (const row of rows) add(row.map(shown));
          },
        },
      );
    } catch (error) {
      outcome.textContent = notSent(error);
      return;
    }
    current = latest = run;
    void run.released.then((released) => {
      if (latest !== run) return;
      latest = undefined;
      release(outcome)(released);
    });
    stop.disabled = false;
    const end = await run.done;
    for (const line of linesOf(end)) add(line);
    outcome.textContent = words(end);
    // For the browser tests: how the client told it, and what was counted.
    if (counted) outcome.dataset.tally = JSON.stringify(counted.result());
    outcome.dataset.kind = end.kind;
    outcome.dataset.status = String(end.status);
    outcome.dataset.state = end.state;
  } finally {
    // Not kept: a run holds what the server answered.
    current = undefined;
    stop.disabled = true;
    button.disabled = false;
  }
});
// Tells the size stage that the first load is over.
document.documentElement.dataset.ready = '';
