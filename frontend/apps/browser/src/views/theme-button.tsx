import { useSyncExternalStore } from 'react';
import { choose, current, subscribe } from '../state/theme.ts';
import { Icon } from './icon.tsx';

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
      <Icon name={other === 'dark' ? 'moon' : 'sun'} />
      {other === 'dark' ? 'Dark' : 'Light'}
    </button>
  );
}
