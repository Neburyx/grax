import type { Extension } from '@codemirror/state';

/**
 * Offers the database's names while a statement is typed: `names` is asked each time. Nothing is
 * offered yet.
 */
export function completion(
  _names: () => {
    labels: readonly string[];
    relationshipTypes: readonly string[];
    propertyKeys: readonly string[];
  },
): Extension {
  return [];
}
