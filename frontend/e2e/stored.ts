/** What the database holds, asked past the page and any relay. */
import { randomBytes } from 'node:crypto';
import { decodeResponse, encodeQueryHandle, encodeRequest } from '@grax/wire';
import { expect } from '@playwright/test';

/** One node with this label and marker is stored, neither none nor two. */
export async function storedOnce(database: string, label: string, m: string, ms = 5_000) {
  const statement = `MATCH (n:${label} {m: '${m}'}) RETURN count(n) AS c`;
  const queryHandle = encodeQueryHandle(randomBytes(16));
  const answer = await fetch(`${database}/query`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: encodeRequest({ queryHandle, statement, mode: 'read', framing: 'json' }),
    signal: AbortSignal.timeout(Math.ceil(ms)),
  });
  expect(answer.status).toBe(200);
  const { handle, body } = decodeResponse(await answer.text());
  expect(handle).toBe(queryHandle);
  expect(body).toStrictEqual({
    kind: 'rows',
    columns: ['c'],
    rows: [[{ type: 'int', value: 1 }]],
  });
}
