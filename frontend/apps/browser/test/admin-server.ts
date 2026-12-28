/** A server for the admin state, as its `fetch`: the case says what each request is answered. */
import { vi } from 'vitest';

export const reply = (body: string, status = 200) => new Response(body, { status });
export const list = (
  ...indexes: [label: string, id?: number, generation?: number, state?: string][]
) =>
  reply(
    JSON.stringify({
      format_version: 3,
      indexes: indexes.map(([label, id = 1, generation = 1, state = 'online']) => ({
        label,
        property: 'name',
        index_id: id,
        generation,
        state,
      })),
    }),
  );
export const taken = (jobId: number) =>
  reply(
    `{"format_version":3,"handle":null,"effective_deadline":null,"body":{"kind":"ddl","job_id":${jobId},"index_id":1,"generation":1,"state":"building"}}`,
    202,
  );
export const job = (jobId: number, label: string, state: string) =>
  reply(
    `{"format_version":3,"job_id":${jobId},"kind":"create","index_id":1,"generation":1,"label":"${label}","property":"name","state":"${state}"}`,
  );
/** A refusal of a create; its message must be the code's own for it to be read. */
export const refused = () =>
  reply(
    '{"format_version":3,"code":"INVALID_ARGUMENT","message":"The operation received an invalid argument."}',
    400,
  );
export const schema = () =>
  reply('{"format_version":3,"labels":[],"relationship_types":[],"property_keys":[]}');

/** Lets the answers already given be taken. */
export async function settle() {
  for (let turn = 0; turn < 20; turn += 1) await new Promise((done) => setTimeout(done, 0));
}

export function serve(answer: (request: string) => Response | Promise<Response>) {
  /** Each request as `GET /indexes`. */
  const sent: string[] = [];
  // The clock asks whether the page is seen; the editor, loaded with the schema, looks for styles.
  vi.stubGlobal('document', { visibilityState: 'visible', documentElement: { style: {} } });
  vi.stubGlobal('fetch', async (url: string | URL, init?: RequestInit) => {
    const request = `${init?.method ?? 'GET'} ${new URL(String(url), 'http://x').pathname}`;
    sent.push(request);
    return answer(request);
  });
  return sent;
}
