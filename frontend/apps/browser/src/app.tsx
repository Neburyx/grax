import { useState } from 'react';
import { Editor } from './editor.tsx';
import { PRODUCT } from './name.ts';

/** The page says it is ready while it has an editor. */
function mark(ready: boolean) {
  if (ready) document.documentElement.dataset.ready = 'true';
  else delete document.documentElement.dataset.ready;
}

export function App() {
  const [long, setLong] = useState(false);
  return (
    <div className="shell">
      <nav className="rail" aria-label="Main">
        <span className="brand">{PRODUCT}</span>
      </nav>
      <main>
        <section className="top" aria-label="Editor">
          <Editor onReady={mark} onLong={setLong} />
          <p className="notice" role="status">
            {long ? 'Highlighting is off above 100,000 characters.' : ''}
          </p>
        </section>
        <section className="feed" aria-label="Results">
          <div className="empty">
            <h1>No results yet</h1>
            <p>This build cannot run statements yet.</p>
          </div>
        </section>
      </main>
    </div>
  );
}
