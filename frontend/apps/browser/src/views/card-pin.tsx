import { useRef, useSyncExternalStore } from 'react';
import { flushSync } from 'react-dom';
import type { Controller, Entry } from '../state/controller.ts';
import { IconButton } from './icon.tsx';

type Place = [element: Element, top: number, left: number];

/** Where each box inside the cards is scrolled to. */
const scrolled = (feed: Element): Place[] =>
  Array.from(feed.querySelectorAll('article *'))
    .filter((element) => element.scrollTop !== 0 || element.scrollLeft !== 0)
    .map((element) => [element, element.scrollTop, element.scrollLeft]);

/** Pins a result, which has ended, and releases it. */
export function CardPin({ entry, controller }: { entry: Entry; controller: Controller }) {
  const { id, pinned = false } = entry;
  const refusal = () => {
    const refused = controller.get().pinRefused;
    return refused?.id === id ? refused.said : '';
  };
  // Read here: the card is not drawn again for it.
  const said = useSyncExternalStore(controller.subscribe, refusal, refusal);
  const line = useRef<HTMLSpanElement>(null);
  const press = (button: HTMLButtonElement) => {
    const feed = button.closest('.feed');
    const places = feed ? scrolled(feed) : [];
    // Drawn before it returns: what follows is done to the cards in their new places.
    flushSync(() => (pinned ? controller.unpin(id) : controller.pin(id)));
    // An element that is moved in the page loses where it was scrolled to, and the views do not
    // learn of it.
    for (const [element, top, left] of places) {
      element.scrollTop = top;
      element.scrollLeft = left;
    }
    // For Safari, which does not focus a button that is clicked.
    button.focus();
    // A refusal is on a line of its own, where it may be out of sight.
    const refused = line.current?.textContent ? line.current : button;
    refused.scrollIntoView({ block: 'nearest' });
  };
  return (
    <>
      <IconButton
        icon="pin"
        className={pinned ? 'unpin' : undefined}
        label={`${pinned ? 'Unpin' : 'Pin'} result ${id}`}
        tip={pinned ? 'Unpin' : 'Pin to top'}
        // The second click of a pair would land on a card that has moved there.
        onMouseDown={(event) => {
          if (event.detail > 1) event.preventDefault();
        }}
        onClick={({ currentTarget, detail }) => {
          if (detail <= 1) press(currentTarget);
        }}
        // A held key does not pin and release in turn.
        onKeyDown={(event) => {
          if (event.repeat && event.key === 'Enter') event.preventDefault();
        }}
      />
      {/* There before it says anything, so that what it comes to say is announced. */}
      <span ref={line} className="pin-refused" role="status">
        {said}
      </span>
    </>
  );
}
