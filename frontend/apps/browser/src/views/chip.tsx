/** A name to be pressed: neutral, or filled with its label's colour. */
import type { ComponentProps } from 'react';

interface Props extends Omit<ComponentProps<'button'>, 'type' | 'className' | 'slot'> {
  /** A label's colour, as `labelSlot` gives it; none for a neutral chip. */
  slot?: number | undefined;
}

export function Chip({ slot, ...button }: Props) {
  const colour = slot === undefined ? '' : ` chip-solid graph-n${slot}`;
  return <button {...button} type="button" className={`chip${colour}`} />;
}
