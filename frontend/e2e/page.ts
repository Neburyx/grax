/** What the specs do on the built page, and read from it. */
import { expect, type Page } from '@playwright/test';

/** Puts a statement into the page and runs it; a long one is not typed. */
export function submit(
  page: Page,
  statement: string,
  mode: 'read' | 'write' | 'auto',
  params = '',
) {
  return page.evaluate(
    ([statement = '', mode = '', params = '']) => {
      (document.getElementById('statement') as HTMLTextAreaElement).value = statement;
      (document.getElementById('params') as HTMLTextAreaElement).value = params;
      (document.querySelector('select') as HTMLSelectElement).value = mode;
      document.querySelector('form')?.requestSubmit();
    },
    [statement, mode, params],
  );
}

export const rows = (page: Page) =>
  page.evaluate(() =>
    Array.from(document.querySelectorAll<HTMLTableRowElement>('#result tr'), (row) =>
      Array.from(row.cells, (cell) => cell.textContent ?? ''),
    ),
  );

/** How the client told it, in the page's words and by its own names. */
export async function ended(
  page: Page,
  kind: string,
  status: number | RegExp,
  words: string | RegExp,
  state: string,
  /** What is left of the caller's own time limit, in place of the usual ones. */
  left?: () => number,
) {
  const outcome = page.locator('#outcome');
  const within = () => (left ? { timeout: left() } : {});
  await expect(outcome).toHaveText(words, { timeout: left?.() ?? 30_000 });
  await expect(outcome).toHaveAttribute('data-state', state, within());
  await expect(outcome).toHaveAttribute('data-kind', kind, within());
  await expect(outcome).toHaveAttribute(
    'data-status',
    typeof status === 'number' ? `${status}` : status,
    within(),
  );
  await expect(page.getByRole('button', { name: 'Run' })).toBeEnabled(within());
  await expect(page.getByRole('button', { name: 'Stop' })).toBeDisabled(within());
}

/**
 * Presses Stop and says after how many milliseconds, by the page's own clock, the page told an end.
 * `Infinity` if it told none within `bound`, which is at most 10 s.
 *
 * The exact wait is proven by the unit cases with a fake clock. Bounds on this only show a wait of
 * that order end to end: a lower one can miss a fault on a machine that stalls, never fail wrongly.
 */
export const stopTimed = (page: Page, bound = 10_000) =>
  page.evaluate(
    (ms) =>
      new Promise<number>((done) => {
        const outcome = document.getElementById('outcome') as HTMLElement;
        const asked = performance.now();
        const finish = (took: number) => {
          watch.disconnect();
          clearTimeout(timer);
          done(took);
        };
        const watch = new MutationObserver(() => {
          if (outcome.dataset.state) finish(performance.now() - asked);
        });
        watch.observe(outcome, { attributes: true });
        const timer = setTimeout(finish, ms, Number.POSITIVE_INFINITY);
        (document.getElementById('stop') as HTMLButtonElement).click();
      }),
    Math.min(bound, 10_000),
  );

/**
 * Presses a button and says after how many milliseconds, by the page's own clock, an element told an
 * end. `Infinity` if it told none within 40 s. The element need not be there yet.
 */
export const endTimed = (page: Page, button: string, outcome: string) =>
  page.evaluate(
    ([pressed, told]) =>
      new Promise<number>((done) => {
        const asked = performance.now();
        const finish = (took: number) => {
          watch.disconnect();
          clearTimeout(timer);
          done(took);
        };
        const watch = new MutationObserver(() => {
          if (document.querySelector(told)?.getAttribute('data-state')) {
            finish(performance.now() - asked);
          }
        });
        watch.observe(document.body, { attributes: true, childList: true, subtree: true });
        const timer = setTimeout(finish, 40_000, Number.POSITIVE_INFINITY);
        document.querySelector<HTMLButtonElement>(pressed)?.click();
      }),
    [button, outcome] as const,
  );
