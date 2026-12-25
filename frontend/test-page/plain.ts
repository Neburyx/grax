/** The application's editor mounted outside a shadow root, which the content policy refuses. */
import { EditorView } from '@codemirror/view';
import { theme } from '@grax/language';

new EditorView({ parent: document.body, doc: 'RETURN 1', extensions: theme });
