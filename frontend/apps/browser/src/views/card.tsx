import type { Entry } from '../state/controller.ts';
import { DbText } from './db-text.tsx';

export function Card({ entry: { id, statement, end } }: { entry: Entry }) {
  const mark = end?.mark ?? 'Running';
  return (
    <article className="card" aria-label={`Result ${id}, ${mark}`}>
      <pre>
        <DbText text={statement} />
      </pre>
      <div role="status">
        <h2>{mark}</h2>
        {end?.said.map((sentence) => (
          <p key={sentence}>
            <DbText text={sentence} />
          </p>
        ))}
      </div>
    </article>
  );
}
