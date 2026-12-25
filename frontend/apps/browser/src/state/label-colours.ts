/**
 * The colour of a label, by its name alone: the same in the Schema drawer, on the nodes and in a
 * legend, in every result and after a reload.
 */

/** How many colours there are: `--graph-n1` to `--graph-n6`. */
const COLOURS = 6;

/** 1 to 6 by the name; 0, the grey, for no label. Two labels may share a colour. */
export function labelSlot(label: string | undefined): number {
  if (label === undefined) return 0;
  // FNV-1a, over the UTF-16 units.
  let hash = 0x811c9dc5;
  for (let at = 0; at < label.length; at++) {
    hash = Math.imul(hash ^ label.charCodeAt(at), 0x01000193) >>> 0;
  }
  return (hash % COLOURS) + 1;
}
