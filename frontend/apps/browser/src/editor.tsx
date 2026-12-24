import { EditorState } from '@codemirror/state';
import { drawSelection, EditorView, lineNumbers, placeholder } from '@codemirror/view';
import { theme } from '@grax/language';
import { useEffect, useRef } from 'react';

const extensions = [
  lineNumbers(),
  drawSelection(),
  placeholder('Write a statement'),
  EditorView.contentAttributes.of({ 'aria-label': 'Statement' }),
  theme,
];

/**
 * The editor lives in a shadow root: there its styles are adopted sheets, which the content policy
 * allows, where in the document they would be a `<style>` element, which it refuses.
 */
export function Editor({ onReady }: { onReady: (ready: boolean) => void }) {
  const host = useRef<HTMLDivElement>(null);
  useEffect(() => {
    const element = host.current;
    if (!element) return;
    const root = element.shadowRoot ?? element.attachShadow({ mode: 'open' });
    const state = EditorState.create({ extensions });
    const view = new EditorView({ parent: root, root, state });
    onReady(true);
    return () => {
      onReady(false);
      view.destroy();
    };
  }, [onReady]);
  return <div ref={host} />;
}
