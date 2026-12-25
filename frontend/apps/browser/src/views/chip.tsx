/** A name to be pressed: neutral, or filled with its label's colour. */
import type { ComponentProps } from 'react';
import { tinted } from './style-panel.tsx';

interface Props extends Omit<ComponentProps<'button'>, 'type' | 'className' | 'slot'> {
  /** A label's colour, as `labelSlot` gives it; none for a neutral chip. */
  slot?: number | undefined;
  /** A colour the reader has chosen in its place. */
  colour?: string | undefined;
}

export function Chip({ slot, colour, ref, ...button }: Props) {
  const solid = slot === undefined ? '' : ` chip-solid graph-n${slot}`;
  return (
    <button
      {...button}
      ref={(element) => {
        tinted(colour)(element);
        if (typeof ref === 'function') return ref(element);
        if (ref) ref.current = element;
      }}
      type="button"
      className={`chip${solid}`}
    />
  );
}
