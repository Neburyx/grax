import { posix } from 'node:path';
import type { Plugin } from 'vite';
import { allowsUpgrade, guard } from './guard.ts';

const LOOPBACK = '127.0.0.1';

/** The development server: on loopback only, every request judged before anything else sees it. */
export function devProxy(upstream: string): Plugin {
  const judged = guard(new URL(upstream));
  let reloadPath = '/';
  return {
    name: 'grax-dev-proxy',
    apply: 'serve',
    config: ({ server }) => ({
      server: {
        host: server?.host ?? LOOPBACK,
        strictPort: true,
        // Otherwise Vite answers preflight requests itself, ahead of the guard.
        cors: false,
      },
    }),
    configResolved({ base, command, server }) {
      // Where Vite itself takes the reload socket.
      const ws = typeof server.ws === 'object' ? server.ws : undefined;
      reloadPath = posix.join(base, ws?.path ?? '');
      if (command === 'serve' && server.host !== LOOPBACK) {
        throw new Error(`the development server listens on ${LOOPBACK} only`);
      }
    },
    configureServer({ middlewares, httpServer }) {
      middlewares.use(judged);
      httpServer?.prependListener('upgrade', (request, socket) => {
        if (!allowsUpgrade(request, reloadPath)) socket.destroy();
      });
    },
  };
}
