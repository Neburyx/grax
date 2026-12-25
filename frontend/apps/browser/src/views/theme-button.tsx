import { useSyncExternalStore } from 'react';
import { choose, current, subscribe } from '../state/theme.ts';

/** A sun and a moon, as strokes of the text's colour. */
const ICONS = {
  light:
    'M8 5a3 3 0 1 0 0 6 3 3 0 0 0 0-6M8 1v2M8 13v2M1 8h2M13 8h2M3 3l1.4 1.4M11.6 11.6 13 13M13 3l-1.4 1.4M4.4 11.6 3 13',
  dark: 'M13 9.5A5.5 5.5 0 0 1 6.5 3a5.5 5.5 0 1 0 6.5 6.5z',
};

export function ThemeButton() {
  const other = useSyncExternalStore(subscribe, current) === 'dark' ? 'light' : 'dark';
  return (
    <button
      type="button"
      aria-label={`Use ${other} theme`}
      // The second click of a pair, which may follow a dialog's closing, does not change it back.
      onClick={({ detail }) => {
        if (detail <= 1) choose(other);
      }}
      // A held `Enter` does not flash the page from one theme to the other.
      onKeyDown={(event) => {
        if (event.repeat && event.key === 'Enter') event.preventDefault();
      }}
    >
      <svg viewBox="0 0 16 16" aria-hidden="true">
        <path d={ICONS[other]} />
      </svg>
      {other === 'dark' ? 'Dark' : 'Light'}
    </button>
  );
}
