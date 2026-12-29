/**
 * The drawing's two switches, each on until it is turned off, and each kept in this browser under a
 * key of its own in this origin's `localStorage`.
 */
export interface Switch {
  on: () => boolean;
  set: (on: boolean) => void;
  /** Back to the standard, as the page's stored data is cleared. */
  clear: () => boolean;
  /** Told of a change here, and of one in another tab. */
  subscribe: (listener: () => void) => () => void;
}

function remembered(key: string): Switch {
  const listeners = new Set<() => void>();
  /** The choice made since the load: all there is where the browser gives the page no store. */
  let chosenHere: boolean | undefined;
  const tell = () => {
    for (const listener of listeners) listener();
  };
  // Heard with no drawing open too: what another tab has stored or cleared is newer than what could
  // not be stored here.
  globalThis.addEventListener?.('storage', (event: StorageEvent) => {
    if (event.key !== key && event.key !== null) return;
    chosenHere = undefined;
    tell();
  });
  return {
    on: () => {
      if (chosenHere !== undefined) return chosenHere;
      try {
        return localStorage.getItem(key) !== 'off';
      } catch {
        return true;
      }
    },
    set: (on) => {
      try {
        localStorage.setItem(key, on ? 'on' : 'off');
        chosenHere = undefined;
      } catch {
        // The choice then lasts until the page is left.
        chosenHere = on;
      }
      tell();
    },
    clear: () => {
      chosenHere = undefined;
      let done = true;
      try {
        localStorage.removeItem(key);
      } catch {
        done = false;
      }
      tell();
      return done;
    },
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };
}

/** Whether choosing a node or a line, and the pointer over a node, mark its connections. */
export const highlighting = remembered('highlight');
/** Whether the nodes near a moved one give way to it. */
export const physics = remembered('physics');
