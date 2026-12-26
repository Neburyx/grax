/** The theme follows the system until one is chosen; the choice is kept for this tab. */
export type Theme = 'light' | 'dark';

const KEY = 'theme';
const system = () => matchMedia('(prefers-color-scheme: dark)');
const listeners = new Set<() => void>();
/** The choice made since the load: all there is where the browser gives the page no store. */
let chosenHere: Theme | undefined;

function chosen(): Theme | undefined {
  if (chosenHere) return chosenHere;
  try {
    const kept = sessionStorage.getItem(KEY);
    return kept === 'light' || kept === 'dark' ? kept : undefined;
  } catch {
    return undefined;
  }
}

/** Puts a choice on the page. */
export function restore(): void {
  const theme = chosen();
  if (theme) document.documentElement.dataset.theme = theme;
}

export function choose(theme: Theme): void {
  chosenHere = theme;
  try {
    sessionStorage.setItem(KEY, theme);
  } catch {
    // The choice then lasts until the page is left.
  }
  restore();
  for (const listener of listeners) listener();
}

/** The theme the page is drawn in. */
export const current = (): Theme => chosen() ?? (system().matches ? 'dark' : 'light');

export function subscribe(listener: () => void): () => void {
  const media = system();
  listeners.add(listener);
  media.addEventListener('change', listener);
  return () => {
    listeners.delete(listener);
    media.removeEventListener('change', listener);
  };
}
