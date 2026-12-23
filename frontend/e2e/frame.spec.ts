/** No page of another origin can hold the page in a frame. */
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { expect } from '@playwright/test';
import { createServer as createVite } from 'vite';
import { watch } from '../scripts/browser.ts';
import { WORKSPACE } from '../scripts/repository.ts';
import { closing } from './closing.ts';
import { test } from './served.ts';

test('neither server lets another origin frame the page', async ({ page, site }) => {
  await closing(async ({ listen, later }) => {
    const serve = (body: (url: string) => string) =>
      listen((request, response) => {
        response.writeHead(200, { 'Content-Type': 'text/html' }).end(body(request.url ?? ''));
      });
    const posted: string[] = [];
    const plain = `${await listen((request, response) => {
      if (request.method !== 'GET') posted.push(`${request.method} ${request.url}`);
      response.writeHead(200, { 'Content-Type': 'text/html' }).end('<!doctype html><form></form>');
    })}/`;
    const framer = await serve((url) => `<!doctype html><iframe src="${url.slice(2)}"></iframe>`);
    const vite = await createVite({
      configFile: join(WORKSPACE, 'vite.config.ts'),
      logLevel: 'silent',
      server: { port: 0 },
    });
    later(() => vite.close());
    await vite.listen();
    const { port } = (vite.httpServer?.address() ?? {}) as AddressInfo;
    const built = `${site.origin}/`;
    const dev = `http://127.0.0.1:${port}/`;
    const report = `${site.origin}/csp-report`;
    const framing = (address: string) => `${framer}/?${address}`;

    // The documents and the report, and nothing they would ask for if their scripts ran.
    const documents = [plain, built, dev].flatMap((address) => [framing(address), address]);
    site.log.length = 0;
    site.violations.length = 0;
    const { load, settled } = await watch(page.context(), framer, (method, { href }) =>
      method === 'GET' ? documents.includes(href) : method === 'POST' && href === report,
    );
    const errors = () => load.errors.map((error) => error.trim()).sort();
    const form = page.frameLocator('iframe').locator('form');

    // The control: a page that may be framed is.
    await page.goto(framing(plain));
    await expect(form).toHaveCount(1);

    // A listed address with another method is stopped before it reaches its server.
    await page.evaluate(
      (url) => fetch(url, { method: 'POST', mode: 'no-cors' }).catch(() => {}),
      plain,
    );
    expect(posted).toEqual([]);

    const blocked = 'net::ERR_BLOCKED_BY_RESPONSE';
    const refused = [`request failed: ${plain} net::ERR_FAILED`];
    refused.push('Failed to load resource: net::ERR_FAILED');
    for (const [address, proof] of [
      [
        built,
        [
          `request failed: ${built} ${blocked}`,
          `Framing '${built}' violates the following Content Security Policy directive: "frame-ancestors 'none'". The request has been blocked.`,
          // The report reaches the server; the browser then drops the answer to it.
          `request failed: ${report} ${blocked}.NotSameOrigin`,
          `Failed to load resource: ${blocked}.NotSameOrigin`,
        ],
      ],
      [
        dev,
        [
          `request failed: ${dev} ${blocked}`,
          `Refused to display '${dev}' in a frame because it set 'X-Frame-Options' to 'deny'.`,
        ],
      ],
    ] as const) {
      // By itself the address has the form; its HTML is read without running it.
      expect(await (await fetch(address)).text()).toContain('<form');
      await page.goto(framing(address));
      // Only once the browser has said that it refused is an empty frame a proof.
      refused.push(...proof);
      await expect.poll(errors).toEqual(refused.toSorted());
      await expect(form).toHaveCount(0);
    }

    await settled();
    expect(errors()).toEqual(refused.toSorted());
    const asked = load.requests.map(({ method, url }) => `${method} ${url}`);
    expect(asked).toEqual([
      `GET ${framing(plain)}`,
      `GET ${plain}`,
      `POST ${plain}`,
      `GET ${framing(built)}`,
      `GET ${built}`,
      `POST ${report}`,
      `GET ${framing(dev)}`,
      `GET ${dev}`,
    ]);
    // The read by itself and the framed one, and the report by its name.
    expect(site.log.map(({ method, path, status }) => `${method} ${path} ${status}`)).toEqual([
      'GET / 200',
      'GET / 200',
    ]);
    expect(site.violations).toEqual([
      expect.stringContaining('"violated-directive":"frame-ancestors"'),
    ]);
  });
});
