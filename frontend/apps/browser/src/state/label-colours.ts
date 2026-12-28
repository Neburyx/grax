/**
 * The colour of a label: one table for the page, read by the Schema drawer, the nodes, the legend
 * and the panel. A label gets the next colour the first time the page meets it, and keeps it while
 * the page lives, so a colour that is shown never changes. The page meets the labels in the order the
 * database lists them, unless a result is drawn before that list has come: then in the result's, and
 * after a reload those may differ.
 */

/** `--graph-n1` to `--graph-n6` in the order they are given: blue, gold, green, red, pink, purple. */
const ORDER = [1, 3, 2, 4, 5, 6];

const given = new Map<string, number>();

/** 1 to 6; 0, the grey, for no label. Colours repeat once there are more labels than colours. */
export function labelSlot(label: string | undefined): number {
  if (label === undefined) return 0;
  let slot = given.get(label);
  if (slot === undefined) {
    slot = ORDER[given.size % ORDER.length] as number;
    given.set(label, slot);
  }
  return slot;
}

/**
 * The database's labels in the server's order, when the Schema list arrives: those not met yet get
 * their colours in that order, so that a reload gives the same ones.
 */
export function feedLabels(labels: readonly string[]): void {
  for (const label of labels) labelSlot(label);
}

/**
 * What the reader has chosen for a label or a relationship type: how its nodes or lines look, in
 * every drawing of the page. Kept in this browser under one key of this origin's `localStorage`:
 * names and choices alone, never a value of the database.
 */
export type Style = {
  /** As `#rrggbb`. */
  readonly colour?: string;
  /** One of five steps: of a node's size, or of a line's thickness. */
  readonly step?: number;
  /** What stands in the node or on the line: `id`, `label`, or `p:` and a property's name. */
  readonly text?: string;
};
export type Kind = 'label' | 'type';
export type Styles = {
  readonly label: ReadonlyMap<string, Style>;
  readonly type: ReadonlyMap<string, Style>;
};

export const STYLES_KEY = 'styles';
const VERSION = 1;
/** No more than this is stored, or read: names of each kind, and letters in all and in a name. */
const MOST = 200;
const LENGTH = 100_000;
const NAME = 1_000;

const NONE_CHOSEN: Styles = { label: new Map(), type: new Map() };
const listeners = new Set<() => void>();
let chosen = NONE_CHOSEN;
/** The stored text that `chosen` was read from, or written as. */
let read: string | null = null;

const named = (name: unknown): name is string => typeof name === 'string' && name.length <= NAME;

/** The members that are ours and sound; the others are left out. */
function styleOf(kind: Kind, value: unknown): Style {
  const { colour, step, text } = (value ?? {}) as Record<string, unknown>;
  return {
    ...(typeof colour === 'string' && /^#[0-9a-f]{6}$/i.test(colour) && { colour }),
    ...(Number.isInteger(step) && (step as number) >= 1 && (step as number) <= 5
      ? { step: step as number }
      : {}),
    // A line can show a property alone.
    ...(named(text) && (kind === 'label' ? /^(id$|label$|p:)/ : /^p:/).test(text) && { text }),
  };
}

/** What is not ours, or is damaged, is as if nothing had been chosen. */
function parse(text: string | null): Styles {
  if (text === null || text.length > LENGTH) return NONE_CHOSEN;
  try {
    const value = JSON.parse(text) as Record<string, unknown> | null;
    if (value?.v !== VERSION) return NONE_CHOSEN;
    const map = (kind: Kind, entries: unknown) =>
      new Map(
        (Array.isArray(entries) ? entries.slice(0, MOST) : []).flatMap((entry) => {
          const [name, style] = Array.isArray(entry) ? entry : [];
          return named(name) ? [[name, styleOf(kind, style)] as const] : [];
        }),
      );
    return { label: map('label', value.label), type: map('type', value.type) };
  } catch {
    return NONE_CHOSEN;
  }
}

/** Why a choice is not stored: it then holds until the page is left. */
export type Unkept = 'long' | 'full' | 'refused';
type Held = { style: Style; why: Unkept };
/** The choices that are not stored, which stand over those that are. */
const held = { label: new Map<string, Held>(), type: new Map<string, Held>() };
/** What is stored, with what is held over it. */
let merged = NONE_CHOSEN;
let stale = false;

function reread(): void {
  let text: string | null;
  try {
    text = localStorage.getItem(STYLES_KEY);
  } catch {
    return;
  }
  if (text !== read) {
    read = text;
    chosen = parse(text);
    stale = true;
  }
}

/** What is chosen now; the same object until it changes, here or in another tab. */
export function styles(): Styles {
  reread();
  if (stale) {
    stale = false;
    const over = (kind: Kind) =>
      new Map([
        ...chosen[kind],
        ...[...held[kind]].map(([name, { style }]) => [name, style] as const),
      ]);
    merged = { label: over('label'), type: over('type') };
  }
  return merged;
}

/** Why the choice for this name is not stored, where it is not. */
export const unkept = (kind: Kind, name: string): Unkept | undefined => held[kind].get(name)?.why;

/** Stores `next`, or says why it could not. */
function store(next: Styles): Unkept | undefined {
  const text = JSON.stringify({ v: VERSION, label: [...next.label], type: [...next.type] });
  if (text.length > LENGTH) return 'full';
  try {
    localStorage.setItem(STYLES_KEY, text);
  } catch (error) {
    return (error as { name?: unknown }).name === 'QuotaExceededError' ? 'full' : 'refused';
  }
  chosen = next;
  read = text;
}

/** Takes `change` over what is chosen for this name; with none, goes back to the standard. */
export function choose(kind: Kind, name: string, change: Style | undefined): void {
  const style = change && { ...styles()[kind].get(name), ...change };
  // A choice of `undefined` takes that member away.
  const members = style && Object.entries(style).filter(([, value]) => value !== undefined);
  const whole = members?.length ? (Object.fromEntries(members) as Style) : undefined;
  const long = !named(name) || (whole?.text !== undefined && !named(whole.text));
  const next = new Map(chosen[kind]);
  next.delete(name);
  // What can be stored of it is: a text that is too long is left out.
  const { text, ...rest } = whole ?? {};
  const storable = long ? rest : (whole ?? {});
  if (named(name) && Object.keys(storable).length > 0) next.set(name, storable);
  for (const oldest of next.keys()) {
    if (next.size <= MOST) break;
    next.delete(oldest);
  }
  const refused = store({ ...chosen, [kind]: next });
  const why = long ? 'long' : refused;
  if (why && whole) held[kind].set(name, { style: whole, why });
  // Where a going back could not be stored, the standard is held over what is.
  else if (refused && chosen[kind].has(name)) held[kind].set(name, { style: {}, why: refused });
  else held[kind].delete(name);
  stale = true;
  tell();
}

function tell(): void {
  for (const listener of listeners) listener();
}

/** Gives up every choice. `false` where the browser did not let what is stored be removed. */
export function clearStyles(): boolean {
  chosen = NONE_CHOSEN;
  held.label.clear();
  held.type.clear();
  stale = true;
  let done = true;
  try {
    localStorage.removeItem(STYLES_KEY);
    read = null;
  } catch {
    done = false;
  }
  tell();
  return done;
}

export function subscribeStyles(listener: () => void): () => void {
  const stored = (event: StorageEvent) => {
    if (event.key === STYLES_KEY || event.key === null) listener();
  };
  listeners.add(listener);
  addEventListener('storage', stored);
  return () => {
    listeners.delete(listener);
    removeEventListener('storage', stored);
  };
}
