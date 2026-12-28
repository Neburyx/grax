/**
 * Over `admin-server.ts`: each request waits until the case answers or loses it, and the stores are
 * loaded as a page with a console has them.
 */
import { vi } from 'vitest';
import { reply, serve } from './admin-server.ts';

export interface Request {
  /** As `DELETE /indexes`. */
  what: string;
  give: (response: Response) => void;
  /** The connection broke. */
  lose: () => void;
}

/** Anew for each case: the requests made from now on, and no module of a case before. */
export function hold(): Request[] {
  const sent: Request[] = [];
  vi.resetModules();
  serve(
    (what) =>
      new Promise((give, fail) =>
        sent.push({ what, give, lose: () => fail(new TypeError('lost')) }),
      ),
  );
  vi.stubGlobal('window', { addEventListener() {} });
  vi.stubGlobal('document', {
    addEventListener() {},
    visibilityState: 'visible',
    documentElement: { style: {} },
  });
  return sent;
}

export const give = (to: Request | undefined, response: Response) => {
  if (!to) throw new Error('there is no such request');
  to.give(response);
};

const response = (body: object, status: number) =>
  reply(
    JSON.stringify({ format_version: 3, handle: null, effective_deadline: null, body }),
    status,
  );
/** The answer to a change that was taken. */
export const accepted = (job: number, state: 'building' | 'dropping' | 'failed') =>
  response({ kind: 'ddl', job_id: job, index_id: 1, generation: 1, state }, 202);
export const committed = () => response({ kind: 'committed' }, 200);

/** An error document is read only with the message of its code. */
const MESSAGES = {
  UNSUPPORTED_VERSION: 'The wire format version is not supported.',
  INDEX_ALREADY_EXISTS: 'The index already exists.',
  INDEX_NOT_FOUND: 'The requested index does not exist.',
  INDEX_JOB_NOT_FOUND: 'The requested index job does not exist.',
};
export const refusal = (code: keyof typeof MESSAGES, status: number) =>
  reply(JSON.stringify({ format_version: 3, code, message: MESSAGES[code] }), status);

export const indexJob = (of: {
  id: number;
  state: string;
  kind?: 'create' | 'drop';
  label?: string;
  progress?: string;
  error?: string;
}) => {
  const { id, state, kind = 'create', label = 'Person', progress, error } = of;
  return reply(
    JSON.stringify({
      format_version: 3,
      job_id: id,
      kind,
      index_id: 1,
      generation: 1,
      label,
      property: 'name',
      state,
      ...(progress !== undefined && { progress }),
      ...(error !== undefined && { error }),
    }),
  );
};

/** The stores, loaded since `hold`, and what the console says of itself. */
export async function stores() {
  const admin = await import('../src/state/admin.ts');
  const indexes = await import('../src/state/indexes.ts');
  const jobs = await import('../src/state/index-jobs.ts');
  const link = await import('../src/state/index-link.ts');
  const console = { readOnly: false, stale: false };
  admin.watch({
    get: () => console as ReturnType<Parameters<typeof admin.watch>[0]['get']>,
    subscribe: () => () => {},
    outdate: () => {
      console.stale = true;
    },
  });
  return { admin, indexes, jobs, link, console };
}
