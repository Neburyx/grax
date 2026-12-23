/** What the specs do on the built page, and read from it. */
import { expect, type Page } from '@playwright/test';

/** Puts a statement into the page and runs it; a long one is not typed. */
export function submit(page: Page, statement: string, mode: 'read' | 'write', params = '') {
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
) {
  const outcome = page.locator('#outcome');
  await expect(outcome).toHaveText(words, { timeout: 30_000 });
  await expect(outcome).toHaveAttribute('data-state', state);
  await expect(outcome).toHaveAttribute('data-kind', kind);
  await expect(outcome).toHaveAttribute(
    'data-status',
    typeof status === 'number' ? `${status}` : status,
  );
  await expect(page.getByRole('button', { name: 'Run' })).toBeEnabled();
  await expect(page.getByRole('button', { name: 'Stop' })).toBeDisabled();
}
