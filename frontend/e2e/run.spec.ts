import { randomUUID } from 'node:crypto';
import { expect, type Page } from '@playwright/test';
import { loadPage, test } from './served.ts';

const button = (page: Page) => page.getByRole('button', { name: 'Run' });

async function run(page: Page, statement: string, mode: 'read' | 'write') {
  await page.getByRole('textbox', { name: 'Statement' }).fill(statement);
  await page.getByRole('combobox', { name: 'Mode' }).selectOption(mode);
  await button(page).click();
  await expect(page.locator('#outcome')).not.toHaveText(/^(running)?$/);
  await expect(button(page)).toBeEnabled();
}

test('a statement run by the page reaches the database and its values are shown', async ({
  page,
  site,
}) => {
  const asked = await loadPage(page, site);
  const marker = randomUUID();

  await run(page, `CREATE (m:Marker {v: '${marker}', n: 9007199254740993}) RETURN m.v`, 'write');
  await expect(page.locator('#outcome')).toHaveText('complete');
  await expect(page.locator('#result td')).toHaveText(['"m.v"', `"${marker}"`]);

  await run(
    page,
    `MATCH (m:Marker {v: '${marker}'}) RETURN m.v AS v, m.n AS n, '<i>a  b</i>' AS s`,
    'read',
  );
  await expect(page.locator('#outcome')).toHaveText('complete');
  // As laid out, so that the two spaces must be seen.
  expect(await page.locator('#result td').allInnerTexts()).toEqual([
    '"v"',
    '"n"',
    '"s"',
    `"${marker}"`,
    '9007199254740993',
    // As text: nothing from the database is read as markup.
    '"<i>a  b</i>"',
  ]);

  await run(page, 'MATCH (', 'read');
  await expect(page.locator('#outcome')).toHaveText('refused: SYNTAX_ERROR');

  // Half of a surrogate pair makes no request.
  await page.evaluate(() => {
    const box = document.querySelector('textarea') as HTMLTextAreaElement;
    box.value = String.fromCharCode(0xd800);
    document.querySelector('form')?.requestSubmit();
  });
  await expect(page.locator('#outcome')).toHaveText('not sent');
  await expect(button(page)).toBeEnabled();

  // While a run is on, the button is off and another submit starts nothing.
  await page.getByRole('textbox', { name: 'Statement' }).fill('RETURN 1 AS one');
  const off = await page.evaluate(() => {
    const form = document.querySelector('form') as HTMLFormElement;
    form.requestSubmit();
    const disabled = document.querySelector('button')?.disabled;
    form.requestSubmit();
    return disabled;
  });
  expect(off).toBe(true);
  await expect(page.locator('#outcome')).toHaveText('complete');
  await expect(page.locator('#result td')).toHaveText(['"one"', '1']);

  const sent = site.log.flatMap(({ sent }) => (sent ? [sent] : []));
  const ndjson = { accept: 'application/x-ndjson', contentType: 'application/json' };
  expect(sent).toEqual(
    ['write', 'read', 'read', 'read'].map((mode) => ({
      ...ndjson,
      handle: expect.stringMatching(/^[A-Za-z0-9_-]{21}[AQgw]$/),
      mode,
      framing: 'ndjson',
      version: 2,
      timeoutMs: mode === 'write' ? 20_000 : 300_000,
    })),
  );
  expect(new Set(sent.map(({ handle }) => handle)).size).toBe(4);

  await asked('POST /query', 'POST /query', 'POST /query 400', 'POST /query');
});

test('parameters of every kind come back as they were sent', async ({ page, site }) => {
  const asked = await loadPage(page, site);
  // Each as it is written for the server, and as the page shows what came back.
  const params: [string, string][] = [
    ['null', 'null'],
    ['true', 'true'],
    ['42', '42'],
    ['{"$grax":"int","v":"-9223372036854775808"}', '-9223372036854775808'],
    ['1.0', '1.0'],
    ['0.0', '0.0'],
    // The server writes its own spelling of the value.
    ['1e3', '1000.0'],
    // One unit off by a reader that does not round floats correctly.
    ['985.6906946328695', '985.6906946328695'],
    ['{"$grax":"f64","v":"-0"}', '-0'],
    ['{"$grax":"f64","v":"nan"}', 'nan'],
    ['{"$grax":"f64","v":"inf"}', 'inf'],
    ['{"$grax":"f64","v":"-inf"}', '-inf'],
    ['"a  é😀 \\"q\\""', '"a  é😀 \\"q\\""'],
    ['{"$grax":"bytes","v":"AAEC/w=="}', 'bytes[hex:000102ff]'],
    ['[1,[1.0,[]],{"k":null}]', '[1,[1.0,[]],map[["k",null]]]'],
    ['{"$grax":"map","v":{"$grax":{"b":[2]}}}', 'map[["$grax",map[["b",[2]]]]]'],
  ];
  // As deep as one value may be: the object around it is no level of it.
  const deep = `${'['.repeat(64)}null${']'.repeat(64)}`;
  params.push([deep, deep]);
  const written = params.map(([sent], at) => `"p${at}":${sent}`).join();
  await page.getByRole('textbox', { name: 'Parameters' }).fill(`{${written}}`);
  await run(page, `RETURN ${params.map((_, at) => `$p${at}`).join()}`, 'read');
  await expect(page.locator('#outcome')).toHaveText('complete');
  const cells = await page.locator('#result td').allInnerTexts();
  expect(cells.slice(params.length)).toEqual(params.map(([, shown]) => shown));
  await asked('POST /query');
});
