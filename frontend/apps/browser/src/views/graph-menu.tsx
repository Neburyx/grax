/** A small menu at a place in the window, as the pattern of a menu has it. */
import { type KeyboardEvent, useLayoutEffect, useRef } from 'react';
import { createPortal } from 'react-dom';
import { Icon, type IconName } from './icon.tsx';

export interface Item {
  name: string;
  icon: IconName;
  /** Why it cannot be chosen, where it cannot. */
  off?: string | undefined;
  act: () => void;
}

interface Props {
  label: string;
  /** Where it was asked for, in the window. */
  at: { x: number; y: number };
  items: Item[];
  /** `held` where the focus was in the menu, which is then to go back to what it was asked from. */
  onClose: (held: boolean) => void;
}

/** It stays this far inside the window. */
const EDGE = 8;

export function GraphMenu({ label, at, items, onClose }: Props) {
  const menu = useRef<HTMLDivElement>(null);
  const close = useRef(onClose);
  close.current = onClose;
  const leave = () => close.current(menu.current?.contains(document.activeElement) === true);

  useLayoutEffect(() => {
    const element = menu.current;
    if (!element) return;
    // Set on the element by script: the content policy refuses a `style` attribute in markup.
    const { offsetWidth: width, offsetHeight: height } = element;
    const { clientWidth, clientHeight } = document.documentElement;
    element.style.left = `${Math.max(EDGE, Math.min(at.x, clientWidth - width - EDGE))}px`;
    element.style.top = `${Math.max(EDGE, Math.min(at.y, clientHeight - height - EDGE))}px`;
    element.querySelector<HTMLElement>('[role="menuitem"]')?.focus({ preventScroll: true });
  }, [at]);

  useLayoutEffect(() => {
    const away = (event: Event) => {
      if (!menu.current?.contains(event.target as Node)) leave();
    };
    const kinds = ['pointerdown', 'wheel', 'scroll'] as const;
    for (const kind of kinds) addEventListener(kind, away, { capture: true, passive: true });
    addEventListener('resize', leave);
    return () => {
      for (const kind of kinds) removeEventListener(kind, away, { capture: true });
      removeEventListener('resize', leave);
    };
  });

  const press = (event: KeyboardEvent) => {
    // Nothing of the menu's is heard by what it was asked from.
    event.stopPropagation();
    if (event.key === 'Escape' || event.key === 'Tab') {
      event.preventDefault();
      return close.current(true);
    }
    const all = [...(menu.current?.querySelectorAll<HTMLElement>('[role="menuitem"]') ?? [])];
    const here = all.indexOf(document.activeElement as HTMLElement);
    const to = {
      ArrowDown: here + 1,
      ArrowUp: here - 1 + all.length,
      Home: 0,
      End: all.length - 1,
    }[event.key];
    if (to === undefined) return;
    event.preventDefault();
    all[to % all.length]?.focus();
  };

  return createPortal(
    <div
      ref={menu}
      className="graph-menu"
      data-graph-over=""
      role="menu"
      tabIndex={-1}
      aria-label={label}
      onKeyDown={press}
      onContextMenu={(event) => event.preventDefault()}
    >
      {items.map(({ name, icon, off, act }) => (
        <button
          key={name}
          type="button"
          role="menuitem"
          className="graph-item"
          tabIndex={-1}
          aria-disabled={off !== undefined}
          onClick={() => {
            if (off !== undefined) return;
            close.current(true);
            act();
          }}
        >
          <Icon name={icon} />
          <span>
            {name}
            {off !== undefined && <small>{off}</small>}
          </span>
        </button>
      ))}
    </div>,
    document.body,
  );
}
