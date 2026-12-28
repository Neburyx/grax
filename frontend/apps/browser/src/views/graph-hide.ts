/** What the reader has taken out of a drawing. Only the drawing changes: the result stays whole. */
import type { Marked } from '@grax/graph-view';

/** As the reader chose: a node takes its lines with it, which are not listed here. */
export interface Hidden {
  nodes: ReadonlySet<string>;
  lines: ReadonlySet<string>;
}

export const NOTHING: Hidden = { nodes: new Set(), lines: new Set() };

/** Every node and line that is not to be drawn. */
export function goneOf({ edges }: Marked, { nodes, lines }: Hidden) {
  const gone = edges.filter(
    ({ id, source, target }) => lines.has(id) || nodes.has(source) || nodes.has(target),
  );
  return { nodes, edges: new Set(gone.map(({ id }) => id)) };
}

/** How many things the reader has hidden: nodes, and lines hidden between nodes that are shown. */
export function hiddenCount({ edges }: Marked, { nodes, lines }: Hidden): number {
  const alone = edges.filter(
    ({ id, source, target }) => lines.has(id) && !nodes.has(source) && !nodes.has(target),
  );
  return nodes.size + alone.length;
}

/** The other nodes that a shown line joins to this one. */
export function neighbours(drawn: Marked, hidden: Hidden, id: string): Set<string> {
  const { edges } = goneOf(drawn, hidden);
  const found = new Set<string>();
  for (const { id: line, source, target } of drawn.edges) {
    if (edges.has(line) || source === target) continue;
    if (source === id) found.add(target);
    else if (target === id) found.add(source);
  }
  return found;
}

/** The neighbours that hang on this node alone: they have no other shown neighbour. */
export const hanging = (drawn: Marked, hidden: Hidden, id: string): string[] =>
  [...neighbours(drawn, hidden, id)].filter((one) => neighbours(drawn, hidden, one).size === 1);

export const hide = (hidden: Hidden, nodes: string[], lines: string[] = []): Hidden => ({
  nodes: new Set([...hidden.nodes, ...nodes]),
  lines: new Set([...hidden.lines, ...lines]),
});

/** Everything but this node and its neighbours goes; what was hidden stays hidden. */
export function only(drawn: Marked, hidden: Hidden, id: string): Hidden {
  const stays = neighbours(drawn, hidden, id).add(id);
  return hide(
    hidden,
    drawn.nodes.filter((node) => !stays.has(node.id)).map((node) => node.id),
  );
}
