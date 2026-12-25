import { type ReactNode, useEffect, useRef } from 'react';

interface Props {
  title: string;
  onClose: () => void;
  children: ReactNode;
}

/**
 * Beside the rail, or over the page where the window is narrow. Not modal: what it does not cover
 * stays in use.
 */
export function Drawer({ title, onClose, children }: Props) {
  const drawer = useRef<HTMLElement>(null);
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
        <button type="button" aria-label={`Close ${title}`} onClick={onClose}>
          Close
        </button>
      </header>
      {children}
    </aside>
  );
}
