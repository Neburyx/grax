/** The views of a result, and the tabs that choose between them. */
import type { KeyboardEvent, ReactNode } from 'react';

export type View = 'graph' | 'plan' | 'table' | 'json';

const LABELS: Record<View, string> = { graph: 'Graph', plan: 'Plan', table: 'Table', json: 'JSON' };

export interface Tab {
  view: View;
  /** Called for the chosen tab alone. */
  draw: () => ReactNode;
}

/** A view that was used counts as chosen: a tab that appears later does not take its place. */
export const hold = (shown: View) => (chosen: View | undefined) => chosen ?? shown;

interface Props {
  id: number;
  /** In the order they are shown. */
  tabs: [Tab, ...Tab[]];
  /** The one that was chosen. With none, or one that is not among the tabs, the first is shown. */
  view: View | undefined;
  onView: (view: View) => void;
  /** The focus or a scroll has come to the tabs or to what is under them, with this view shown. */
  onHold: (shown: View) => void;
}

export function Views({ id, tabs, view, onView, onHold }: Props) {
  const at = Math.max(
    0,
    tabs.findIndex((tab) => tab.view === view),
  );
  const shown = tabs[at] ?? tabs[0];
  /** An arrow goes to the tab beside this one, round from each end, which is chosen at once. */
  const turn = (event: KeyboardEvent<HTMLDivElement>) => {
    // With a key held that gives an arrow another meaning, it keeps it.
    if (event.altKey || event.ctrlKey || event.metaKey || event.shiftKey) return;
    if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
    event.preventDefault();
    const step = event.key === 'ArrowLeft' ? tabs.length - 1 : 1;
    const other = (tabs[(at + step) % tabs.length] ?? shown).view;
    onView(other);
    event.currentTarget.querySelector<HTMLElement>(`#tab-${id}-${other}`)?.focus();
  };
  const used = () => onHold(shown.view);
  return (
    <>
      <div
        className="tabs"
        role="tablist"
        aria-label={`View of result ${id}`}
        onKeyDown={turn}
        onFocus={used}
      >
        {tabs.map(({ view: each }) => (
          <button
            key={each}
            type="button"
            role="tab"
            id={`tab-${id}-${each}`}
            aria-selected={shown.view === each}
            aria-controls={`view-${id}`}
            tabIndex={shown.view === each ? 0 : -1}
            onClick={() => onView(each)}
          >
            {LABELS[each]}
          </button>
        ))}
      </div>
      <div
        className="view"
        role="tabpanel"
        id={`view-${id}`}
        aria-labelledby={`tab-${id}-${shown.view}`}
        onFocus={used}
        // A scroll does not bubble: it is heard on its way down, from whichever box it is.
        onScrollCapture={used}
      >
        {shown.draw()}
      </div>
    </>
  );
}
