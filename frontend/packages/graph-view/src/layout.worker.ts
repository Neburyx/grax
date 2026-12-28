/** The layout's own thread: one request, then its steps. */
import { arrange, type LayoutRequest } from './layout.ts';

self.onmessage = ({ data }: MessageEvent<LayoutRequest>) => {
  arrange(data, (step) => self.postMessage(step));
};
