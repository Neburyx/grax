import { createContext, type ReactNode, useEffect, useRef, useState } from 'react';
import { IconButton } from './icon.tsx';

interface Props {
  title: string;
  onClose: () => void;
  children: ReactNode;
}

/**
 * Where a panel puts its own buttons of the head, beside Close. `undefined` outside a drawer, where
 * they stay in the panel.
 */
export const DrawerActions = createContext<HTMLElement | null | undefined>(undefined);

/**
 * Beside the rail, or over the page where the window is narrow. Not modal: what it does not cover
 * stays in use.
 */
export function Drawer({ title, onClose, children }: Props) {
  const drawer = useRef<HTMLElement>(null);
  const [actions, setActions] = useState<HTMLElement | null>(null);
  // Also when another takes its place: each is announced by its name.
  useEffect(() => {
    if (title) drawer.current?.focus();
  }, [title]);
  return (
    <aside
      ref={drawer}
      id="drawer"
      className="drawer"
      tabIndex={-1}
      aria-labelledby="drawer-title"
      onKeyDown={(event) => {
        // A dialog opened from here has its own `Esc`.
        if (event.key !== 'Escape' || (event.target as Element).closest('dialog')) return;
        onClose();
      }}
    >
      <header>
        <h2 id="drawer-title">{title}</h2>
        <div className="drawer-actions">
          <span ref={setActions} />
          <IconButton icon="close" label={`Close ${title}`} tip="Close" onClick={onClose} />
        </div>
      </header>
      <DrawerActions value={actions}>{children}</DrawerActions>
    </aside>
  );
}
