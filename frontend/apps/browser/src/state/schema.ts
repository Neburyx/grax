/** The schema of the database, for completion and its drawer. It is not read yet. */
const UNREAD = Object.freeze({ state: 'unread' } as const);

/** What there is now; the same object until it changes. */
export const get = () => UNREAD;

const NONE: readonly string[] = [];
const NAMES = Object.freeze({ labels: NONE, relationshipTypes: NONE, propertyKeys: NONE });
/** What completion may offer. */
export const names = () => NAMES;
