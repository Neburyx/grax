/** The limit of runs is one for every client of a test file, so each case closes those it made. */
import { createClient as create } from '../src/index.ts';

const made: ReturnType<typeof create>[] = [];

export const createClient: typeof create = (spawn) => {
  const client = create(spawn);
  made.push(client);
  return client;
};

export function closeClients() {
  for (const client of made.splice(0)) client.close();
}
