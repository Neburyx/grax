import type { Entry } from '../state/controller.ts';

/** Offers the download of a result, which has ended. */
export function Download(_: { entry: Entry }) {
  return null;
}

/** Where the dialog of a download is drawn: once, outside the cards. */
export function DownloadDialog() {
  return null;
}
