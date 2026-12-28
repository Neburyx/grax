/** "Create an index": one press sends one create, and the job that the server takes is followed. */
import { expect, type Page } from '@playwright/test';
import {
  createButton,
  field,
  fill,
  fresh,
  hold,
  jobs,
  listed,
  make,
  methods,
  openConsole,
  openIndexes,
  readOnly,
  row,
  SEEN,
  test,
} from './index-page.ts';

const note = (page: Page) => page.locator('section.index-create .note');
const options = (page: Page) => page.getByRole('listbox').getByRole('option');

test('creates an index that goes online, and says of a second one that it exists', async ({
  page,
  database,
  network,
}) => {
  const label = fresh();
  await openIndexes(page);
  await fill(page, label);
  await createButton(page).click();
  await expect(jobs(page)).toContainText('Online', SEEN);
  await expect(row(page, label)).toContainText('Online', SEEN);
  await expect(field(page, 'Label')).toHaveValue('');
  expect(await listed(database, label)).toBe('online');

  await fill(page, label);
  // Refused, and the form stays: the second press of a pair must not send it again.
  await createButton(page).dblclick();
  await expect(note(page)).toContainText('INDEX_ALREADY_EXISTS', SEEN);
  await expect(note(page)).toContainText('is in the list, online.', SEEN);
  await expect(field(page, 'Label')).toHaveValue(label);
  expect(methods(network)).toEqual(['POST', 'POST']);

  // A held key on Dismiss dismisses, and sends nothing from the field that gets the focus.
  await note(page).getByRole('button', { name: 'Dismiss' }).focus();
  await hold(page, 'Enter');
  await expect(note(page)).toHaveCount(0);
  await expect(field(page, 'Label')).toBeFocused();
  await jobs(page).getByRole('button', { name: 'Clear finished' }).focus();
  await hold(page, 'Enter');
  await expect(jobs(page)).toHaveCount(0);
  await expect(field(page, 'Label')).toBeFocused();
  expect(methods(network)).toEqual(['POST', 'POST']);
});

test('sends one create for a held Enter, and one for a double click', async ({ page, network }) => {
  await openIndexes(page);
  await fill(page, fresh());
  await field(page, 'Property').focus();
  await hold(page, 'Enter');
  await expect(field(page, 'Label')).toHaveValue('', SEEN);
  expect(methods(network)).toEqual(['POST']);
  await fill(page, fresh());
  await createButton(page).dblclick();
  await expect(field(page, 'Label')).toHaveValue('', SEEN);
  await expect(jobs(page).getByRole('listitem')).toHaveCount(2);
  expect(methods(network)).toEqual(['POST', 'POST']);
});

test('sends nothing once Read-only is on, though the form was filled before', async ({
  page,
  network,
}) => {
  const label = fresh();
  await openIndexes(page);
  await fill(page, label);
  await openConsole(page);
  await readOnly(page).click();
  await openIndexes(page);
  await expect(createButton(page)).toHaveAttribute('aria-disabled', 'true');
  await expect(createButton(page)).toHaveAccessibleDescription(/Read-only is on/);
  await createButton(page).click({ force: true });
  await field(page, 'Property').press('Enter');
  await expect(field(page, 'Label')).toHaveValue(label);
  await expect(jobs(page)).toHaveCount(0);
  expect(methods(network)).toEqual([]);
});

test('a create that never reached the server: unknown, not in the list, not sent again', async ({
  page,
  database,
  network,
}) => {
  const label = fresh();
  await openIndexes(page);
  await fill(page, label);
  network.plan('drop');
  await createButton(page).click();
  await expect(note(page)).toContainText('Outcome unknown', SEEN);
  await expect(note(page)).toContainText('is not in the list.', SEEN);
  await expect(note(page)).not.toContainText(/fail/i);
  await expect(field(page, 'Label')).toHaveValue(label);
  expect(methods(network)).toEqual(['POST']);
  expect(await listed(database, label)).toBeUndefined();
});

test('a create whose answer was lost: unknown, and found in the list', async ({
  page,
  database,
  network,
}) => {
  const label = fresh();
  await openIndexes(page);
  await fill(page, label);
  network.plan('hold');
  await createButton(page).click();
  const held = await network.held(0);
  await held.answered;
  expect(held.statement.answer?.status).toBe(202);
  await expect.poll(() => listed(database, label), SEEN).toBe('online');
  held.reset();
  await expect(note(page)).toContainText('Outcome unknown', SEEN);
  await expect(note(page)).toContainText('is in the list, online.', SEEN);
  await expect(jobs(page)).toHaveCount(0);
  expect(methods(network)).toEqual(['POST']);
});

/** What the server says it took, as job 7, and what it says of that job. */
test('the list of names is chosen from by keyboard, and Enter in it never sends', async ({
  page,
  database,
  network,
}) => {
  const label = fresh('Zed');
  await make(database, label);
  // The names are of the schema, which the page reads when it starts.
  await page.reload();
  await openIndexes(page);
  // A property to send with: an Enter that sent from the list of labels would be seen.
  await fill(page, '', 'name');
  const box = field(page, 'Label');
  await box.focus();
  await expect(box).toHaveAttribute('aria-expanded', 'false');
  await box.press('ArrowDown');
  await expect(box).toHaveAttribute('aria-expanded', 'true');
  const all = await options(page).count();
  const active = async (at: number) => {
    const option = options(page).nth(at);
    await expect(option).toHaveAttribute('aria-selected', 'true');
    await expect(box).toHaveAttribute(
      'aria-activedescendant',
      (await option.getAttribute('id')) as string,
    );
  };
  await active(0);
  await box.press('ArrowUp');
  await active(all - 1);
  await box.press('ArrowDown');
  await active(0);
  await box.press('Escape');
  await expect(box).toHaveAttribute('aria-expanded', 'false');
  await expect(box).toBeFocused();

  await box.fill(label.slice(0, 12).toLowerCase());
  await expect(options(page)).toHaveText([label]);
  await box.press('ArrowDown');
  // Held: it chooses, and does not go on to send.
  await hold(page, 'Enter');
  await expect(box).toHaveValue(label);
  await expect(box).toHaveAttribute('aria-expanded', 'false');

  // With nothing chosen Enter only closes, and a name of no list is kept.
  await box.fill('NotThere');
  await box.press('Enter');
  await expect(box).toHaveAttribute('aria-expanded', 'false');
  await expect(box).toHaveValue('NotThere');
  await box.press('ArrowDown');
  await box.press('Tab');
  await expect(options(page)).toHaveCount(0);
  await expect(field(page, 'Property')).toBeFocused();
  expect(methods(network)).toEqual([]);
});
