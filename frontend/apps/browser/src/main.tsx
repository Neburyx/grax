import { createClient } from '@grax/client';
import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { App } from './app.tsx';
import { Boundary } from './boundary.tsx';
import { PRODUCT } from './name.ts';
import { watch as watchAdmin } from './state/admin.ts';
import { createController } from './state/controller.ts';
import { watch } from './state/history.ts';
import { watch as readSchema } from './state/schema.ts';
import { restore } from './state/theme.ts';
import './styles/tokens.css';
import './styles/controls.css';
import './styles/shell.css';
import './styles/drawer.css';
import './styles/editor.css';
import './styles/card.css';
import './styles/table.css';
import './styles/dialog.css';
import './styles/schema.css';
import './styles/params.css';
import './styles/download.css';
import './styles/history.css';
import './styles/saved.css';
import './styles/pin.css';
import './styles/admin.css';
import './styles/admin-schema.css';
import './styles/admin-indexes.css';
import './styles/index-create.css';
import './styles/admin-overview.css';

document.title = PRODUCT;
// Before the application is drawn. The page's own ground may show in the system's scheme first.
restore();
const root = document.getElementById('root');
// Outside what is drawn: one client, and one worker, for the life of the page.
const controller = createController(
  createClient(),
  (draw) => requestAnimationFrame(draw),
  () => window.sessionStorage,
  () => performance.now(),
);
// Before any run: what has left the page is not listed.
watch(controller);
readSchema(controller);
watchAdmin(controller);
// Strict mode mounts everything twice under the development server: what is not cleaned up shows.
if (root) {
  createRoot(root).render(
    <StrictMode>
      <Boundary>
        <App controller={controller} />
      </Boundary>
    </StrictMode>,
  );
}
