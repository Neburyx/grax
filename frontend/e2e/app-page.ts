/** The application with a database server behind it, and a relay between them that a case rules. */
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { expect } from '@playwright/test';
import { APP } from '../scripts/outputs.ts';
import { withServer } from './served.ts';
import { staticServer } from './static-server.ts';

/**
 * Stands before the database server. It passes every answer on, unless told to hold them until
 * `release`, or to break one off after the server has given it whole. The read of the schema goes
 * straight through, unless that path is the one altered.
 */
export async function relay(database: string) {
  /** `hold-until-cancel` holds as `hold` does, until the page asks for a cancel. */
  let how: 'pass' | 'hold' | 'hold-until-cancel' | 'break' = 'pass';
  const held: { pass: () => void; cut: () => void }[] = [];
  /** A text of every answer from now on, or of one path's, and what stands in its place. */
  let altered: { texts: [string, string]; path: string | undefined } | undefined;
  const server = createServer(async (incoming, answer) => {
    const parts: Buffer[] = [];
    for await (const part of incoming) parts.push(part as Buffer);
    if (how === 'hold-until-cancel' && incoming.url === '/query/cancel') {
      // At once, and here: the page gives the answer only so long after it has asked.
      how = 'pass';
      for (const { pass } of held.splice(0)) pass();
    }
    const from = await fetch(`${database}${incoming.url}`, {
      method: incoming.method ?? 'GET',
      headers: { 'content-type': incoming.headers['content-type'] ?? 'application/json' },
      ...(incoming.method === 'POST' && { body: Buffer.concat(parts) }),
    });
    const given = Buffer.from(await from.arrayBuffer());
    // The page reads it by itself: what a case holds, breaks or alters is about its statements.
    const schema = incoming.url === '/schema';
    const aimed = altered?.path ? altered.path === incoming.url : !schema;
    const changed = aimed ? altered : undefined;
    const body = changed ? Buffer.from(given.toString().replace(...changed.texts)) : given;
    const headers = { 'content-type': from.headers.get('content-type') ?? '' };
    // Begun, so that the browser does not send it again by itself, and never finished.
    const cut = () => {
      answer.writeHead(from.status, headers).write(body.subarray(0, 1), () => answer.destroy());
    };
    const pass = () => answer.writeHead(from.status, headers).end(body);
    if (schema || how === 'pass') pass();
    else if (how === 'break') cut();
    else held.push({ pass, cut });
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  return {
    origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    set: (next: typeof how) => {
      how = next;
    },
    alter: (from: string, to: string, path?: string) => {
      altered = { texts: [from, to], path };
    },
    held: () => held.length,
    release: () => {
      for (const { pass } of held.splice(0)) pass();
    },
    /** Breaks off what is held. */
    cut: () => {
      for (const { cut } of held.splice(0)) cut();
    },
    close: () => {
      server.closeAllConnections();
      server.close();
    },
  };
}

export interface Console {
  between: Awaited<ReturnType<typeof relay>>;
  /** The bodies of the statements the page has sent. */
  sent: { statement: string; mode: string; requested_deadline: unknown }[];
  /** The same, as the text that was sent. */
  bodies: string[];
  /** And those of its requests to cancel one. */
  cancels: unknown[];
}

/** Every case ends with no policy violation and no error of the page's own. */
export const test = withServer.extend<{ app: Console }>({
  app: async ({ page, database }, use) => {
    const between = await relay(database);
    const server = await staticServer(APP, between.origin);
    const sent: Console['sent'] = [];
    const cancels: unknown[] = [];
    const bodies: string[] = [];
    const errors: string[] = [];
    page.on('pageerror', (error) => errors.push(error.message));
    page.context().on('request', (request) => {
      const { pathname } = new URL(request.url());
      if (pathname === '/query') {
        sent.push(request.postDataJSON());
        bodies.push(request.postData() ?? '');
      }
      if (pathname === '/query/cancel') cancels.push(request.postDataJSON());
    });
    try {
      await page.goto(server.origin);
      await expect(page.locator('html[data-ready]')).toHaveCount(1);
      await use({ between, sent, bodies, cancels });
      expect([server.violations, errors]).toEqual([[], []]);
    } finally {
      between.close();
      await server.close();
    }
  },
});
