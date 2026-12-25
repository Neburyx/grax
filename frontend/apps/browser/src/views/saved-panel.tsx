import type { EditorHandle } from '../editor.tsx';

/** What the Saved drawer holds. */
export function SavedPanel(_: Pick<EditorHandle, 'put' | 'insert'>) {
  return null;
}
