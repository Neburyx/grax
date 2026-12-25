/**
 * The colour of a label: one table for the page, read by the Schema drawer, the nodes, the legend
 * and the panel. A label gets the next colour the first time the page meets it, and keeps it while
 * the page lives, so a colour that is shown never changes. The page meets the labels in the order the
 * database lists them, unless a result is drawn before that list has come: then in the result's, and
 * after a reload those may differ.
 */

/** `--graph-n1` to `--graph-n6` in the order they are given: blue, gold, green, red, pink, purple. */
const ORDER = [1, 3, 2, 4, 5, 6];

const given = new Map<string, number>();

/** 1 to 6; 0, the grey, for no label. Colours repeat once there are more labels than colours. */
export function labelSlot(label: string | undefined): number {
  if (label === undefined) return 0;
  let slot = given.get(label);
  if (slot === undefined) {
    slot = ORDER[given.size % ORDER.length] as number;
    given.set(label, slot);
  }
  return slot;
}

/**
 * The database's labels in the server's order, when the Schema list arrives: those not met yet get
 * their colours in that order, so that a reload gives the same ones.
 */
export function feedLabels(labels: readonly string[]): void {
  for (const label of labels) labelSlot(label);
}
