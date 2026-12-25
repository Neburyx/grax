/** A result as a drawing. None is made yet, so no result offers one. */
import type { Table } from '../format/json.ts';
import '../styles/graph.css';

/** Whether the first `count` rows of an ended result have anything to draw. */
export function offersGraph(_table: Table, _count: number): boolean {
  return false;
}

export function GraphView({ id }: { id: number; table: Table; count: number }) {
  return <section aria-label={`Graph of result ${id}`} />;
}

/** Stops the layout of a drawing: there is none to stop yet. */
export function stopLayout(): void {}
