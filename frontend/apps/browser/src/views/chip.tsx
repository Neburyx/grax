/** A name to be pressed: neutral, or filled with its label's colour. */
import { type ComponentProps, useCallback, useLayoutEffect, useRef } from 'react';
import { tinted } from './style-panel.tsx';

interface Props extends Omit<ComponentProps<'button'>, 'type' | 'className' | 'slot'> {
  /** A label's colour, as `labelSlot` gives it; none for a neutral chip. */
  slot?: number | undefined;
  /** A colour the reader has chosen in its place. */
  colour?: string | undefined;
}

export function Chip({ slot, colour, ref, ...button }: Props) {
  const solid = slot === undefined ? '' : ` chip-solid graph-n${slot}`;
  const own = useRef<HTMLButtonElement>(null);
  useLayoutEffect(() => tinted(colour)(own.current), [colour]);
  // The same for as long as `ref` is: React lets go of a ref that changes, and whoever holds this
  // one takes that for the button leaving, and moves its focus.
  const attach = useCallback(
    (element: HTMLButtonElement | null) => {
      own.current = element;
      if (typeof ref === 'function') return ref(element);
      if (ref) ref.current = element;
    },
    [ref],
  );
  return <button {...button} ref={attach} type="button" className={`chip${solid}`} />;
}
