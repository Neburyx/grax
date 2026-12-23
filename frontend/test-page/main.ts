import { createClient, type Run } from '@grax/client';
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
stop.addEventListener('click', () => current?.close());
// Spaces within a value are part of it.
table.style.whiteSpace = 'pre-wrap';

function add(cells: string[]) {
  const line = table.insertRow();
  // As text only: nothing from the database is ever read as markup.
  for (const cell of cells) line.insertCell().textContent = cell;
}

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
  // In place of drawing, for measuring a large answer.
  const counted = element<HTMLInputElement>('tally').checked ? tally() : undefined;
  const statement = element<HTMLTextAreaElement>('statement').value;
  const mode = element<HTMLSelectElement>('mode').value as 'read' | 'write' | 'auto';
  const written = element<HTMLTextAreaElement>('params').value;
  try {
    let run: Run;
    try {
      run = client.start(
        { statement, mode, params: written ? decodeParams(written) : undefined },
        counted?.sink ?? {
          header: (columns) => add(columns.map(quoted)),
          rows: (rows) => {
            for (const row of rows) add(row.map(shown));
          },
        },
      );
    } catch {
      outcome.textContent = 'not sent';
      return;
    }
    current = run;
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
