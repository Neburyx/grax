import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import { App } from './app.tsx';
import { Boundary } from './boundary.tsx';
import { PRODUCT } from './name.ts';
import './styles/tokens.css';
import './styles/app.css';

document.title = PRODUCT;
const root = document.getElementById('root');
// Strict mode mounts everything twice under the development server: what is not cleaned up shows.
if (root) {
  createRoot(root).render(
    <StrictMode>
      <Boundary>
        <App />
      </Boundary>
    </StrictMode>,
  );
}
