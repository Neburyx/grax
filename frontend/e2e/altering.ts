/** A relay that changes the wire version of a statement, or of its answer. */
import { type RequestListener, request } from 'node:http';

/**
 * What of one request and its answer is put into a version the other side does not read. An answer
 * that is held is passed as far as it goes and never ended: whoever reads the version in it has an
 * open answer to give up, however fast either side is.
 */
export type Change = 'none' | 'request' | 'answer' | 'answer-held' | 'terminal-held';

/** The bytes with the version changed wherever it is written, or only where it is written last. */
function newer(parts: Buffer[], only?: 'last'): Buffer {
  const [ours, theirs] = ['"format_version":2', '"format_version":3'];
  // One byte for each character, so that all else passes as it is; the length stays.
  const text = Buffer.concat(parts).toString('latin1');
  const at = text.lastIndexOf(ours);
  const changed = only
    ? `${text.slice(0, at)}${theirs}${text.slice(at + ours.length)}`
    : text.replaceAll(ours, theirs);
  return Buffer.from(changed, 'latin1');
}

/**
 * Stands between the page's server and the database server, and changes the version of each
 * statement or its answer as the next of `changes` says.
 */
export function altering(database: string, changes: Change[], send = request): RequestListener {
  return (incoming, answer) => {
    const change = incoming.url === '/query' ? (changes.shift() ?? 'none') : 'none';
    const drop = () => void answer.destroy();
    const sent: Buffer[] = [];
    incoming.on('error', drop);
    incoming.on('data', (part: Buffer) => sent.push(part));
    incoming.on('end', () => {
      // Whoever asked has left: nothing is begun for them.
      if (answer.destroyed) return;
      const headers = { ...incoming.headers, host: new URL(database).host };
      const options = { method: incoming.method, headers, agent: false };
      const outgoing = send(`${database}${incoming.url}`, options, (from) => {
        const got: Buffer[] = [];
        from.on('error', drop);
        from.on('data', (part: Buffer) => got.push(part));
        from.on('end', () => {
          let body: Buffer = Buffer.concat(got);
          if (change === 'answer' || change === 'answer-held') body = newer(got);
          if (change === 'terminal-held') body = newer(got, 'last');
          const headers = { ...from.headers };
          const held = change === 'answer-held' || change === 'terminal-held';
          // In chunks, so that no length says where the answer ends.
          if (held) delete headers['content-length'];
          answer.writeHead(from.statusCode ?? 502, headers).write(body);
          if (!held) answer.end();
        });
      });
      // Also while the database server has not answered.
      answer.on('close', () => outgoing.destroy());
      outgoing.on('error', drop);
      outgoing.end(change === 'request' ? newer(sent) : Buffer.concat(sent));
    });
  };
}
