import { EditorView } from '@codemirror/view';

/**
 * The editor's look. It names only variables of the page, which reach into the shadow root by
 * inheritance. It grows from three lines to eight and then scrolls.
 */
export const theme = EditorView.theme({
  // The padding is the focus ring's own room: the line numbers would be painted over it.
  '&': {
    backgroundColor: 'var(--surface)',
    color: 'var(--text)',
    fontSize: '13px',
    padding: '2px',
  },
  '&.cm-focused': { outline: '2px solid var(--focus)', outlineOffset: '-2px' },
  '.cm-scroller': {
    fontFamily: 'var(--mono)',
    lineHeight: '20px',
    letterSpacing: '0',
    minHeight: '80px',
    maxHeight: '180px',
    overflow: 'auto',
  },
  '.cm-content': { padding: '10px 0', caretColor: 'var(--text)' },
  '.cm-line': { padding: '0 12px 0 4px' },
  '.cm-gutters': { backgroundColor: 'var(--surface)', color: 'var(--text-2)', border: 'none' },
  '.cm-lineNumbers .cm-gutterElement': {
    boxSizing: 'border-box',
    minWidth: '42px',
    padding: '0 10px 0 14px',
  },
  '.cm-cursor': { borderLeftColor: 'var(--text)' },
  '.cm-placeholder': { color: 'var(--text-2)' },
  '.tok-keyword': { color: 'var(--tok-keyword)', fontWeight: '600' },
  '.tok-string': { color: 'var(--tok-string)' },
  '.tok-number': { color: 'var(--tok-number)' },
  '.tok-parameter': { color: 'var(--tok-parameter)', fontWeight: '600' },
  '.tok-comment': { color: 'var(--text-2)' },
  '.cm-specialChar': { color: 'var(--tok-mark)' },
  // The second selector is as specific as the library's own for the focused editor.
  '.cm-selectionBackground, &.cm-focused > .cm-scroller > .cm-selectionLayer .cm-selectionBackground':
    { background: 'color-mix(in srgb, var(--accent) 28%, transparent)' },
  // The completion list, as the page's menus. A class twice, to be over the list's own theme.
  '& .cm-tooltip.cm-tooltip.cm-tooltip-autocomplete': {
    padding: '4px',
    border: '1px solid var(--line)',
    borderRadius: '10px',
    backgroundColor: 'var(--surface)',
    boxShadow: 'var(--shadow)',
  },
  '& .cm-tooltip.cm-tooltip.cm-tooltip-autocomplete > ul': {
    minWidth: '220px',
    maxHeight: '190px',
    fontSize: '12px',
  },
  '& .cm-tooltip.cm-tooltip.cm-tooltip-autocomplete > ul > li': {
    padding: '5px 8px',
    borderRadius: '4px',
    lineHeight: '18px',
  },
  '& .cm-tooltip.cm-tooltip.cm-tooltip-autocomplete > ul > li:hover': {
    background: 'var(--accent-soft)',
  },
  '& .cm-tooltip.cm-tooltip.cm-tooltip-autocomplete > ul > li[aria-selected]': {
    background: 'var(--accent-soft)',
    color: 'var(--text)',
    boxShadow: 'inset 2px 0 0 var(--accent)',
  },
});
