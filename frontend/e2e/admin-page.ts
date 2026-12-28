/** The admin pages in the application, on a clock that a case can move. */
import type { Page } from '@playwright/test';
import { test as app } from './app-page.ts';

/** The application with a database server behind it; `page.clock` runs as ever until moved. */
export const test = app.extend({
  page: async ({ page }, use) => {
    await page.clock.install();
    await use(page);
  },
});

export const rail = (page: Page, name: string) =>
  page.getByRole('navigation', { name: 'Main' }).getByRole('button', { name, exact: true });
export const adminNav = (page: Page, name: string) =>
  page.getByRole('navigation', { name: 'Admin' }).getByRole('button', { name, exact: true });
export const heading = (page: Page, name: string) =>
  page.getByRole('heading', { level: 1, name, exact: true });
export const refresh = (page: Page) =>
  page.locator('.admin-page > .ph').getByRole('button', { name: 'Refresh' });
/** When the page was read, or why it is not. */
export const said = (page: Page) => page.locator('.fresh span');
/** What stands under a name in the Overview's lists. */
export const fact = (page: Page, name: string) =>
  page
    .locator('.overview .facts > div')
    .filter({ has: page.getByText(name, { exact: true }) })
    .locator('dd');
