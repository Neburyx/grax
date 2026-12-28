/**
 * Which drawings exist. Each holds a WebGL context, of which a browser allows a page only so many,
 * so no more than a few are kept: the others are let go, and drawn again. This alone starts a
 * drawing, so that nothing else brings back one whose context was taken away.
 */
export const MOST_LIVE = 3;

/**
 * `off` is out of view. The others are in view, or were: `waiting` for a seat, `stopped` while it
 * was prepared, until the run that stopped it ends, `lost` with its context.
 */
export type State = 'off' | 'live' | 'waiting' | 'stopped' | 'lost';

export type Seat = {
  /**
   * Comes into view, or goes out of it. In view when first told, it takes a seat even from another;
   * scrolled to, it waits for one.
   */
  seen: (inView: boolean) => void;
  /** Asked for by the reader: the one drawn longest ago makes room for it, if it must. */
  press: () => void;
  /** Its context was taken away: only `press` draws it again. */
  lost: () => void;
  /** Its preparation was stopped. */
  stopped: () => void;
  /** It is no more, or cannot be drawn: nothing asked of it after this is done. */
  leave: () => void;
};

type Drawer = {
  /** Draws, and returns what lets the drawing go. */
  start: () => () => void;
  changed: (state: State) => void;
  state: State;
  release?: (() => void) | undefined;
};

/** In the order they were drawn, began to wait, and were stopped. */
const live: Drawer[] = [];
const waiting: Drawer[] = [];
const halted: Drawer[] = [];

const without = (list: Drawer[], one: Drawer) => {
  const at = list.indexOf(one);
  if (at >= 0) list.splice(at, 1);
};

/** Ends what it has, and leaves it in `state`. */
function end(one: Drawer, state: State): void {
  without(live, one);
  without(waiting, one);
  without(halted, one);
  const { release } = one;
  one.release = undefined;
  release?.();
  if (state === 'waiting') waiting.push(one);
  if (state === 'stopped') halted.push(one);
  one.state = state;
  one.changed(state);
}

function begin(one: Drawer): void {
  without(waiting, one);
  // Drawn by hand while the run that stopped it goes on: its end must not draw it again.
  without(halted, one);
  live.push(one);
  one.state = 'live';
  one.changed('live');
  one.release = one.start();
}

/** Seats that are free go to those that wait. */
function fill(): void {
  while (live.length < MOST_LIVE && waiting[0]) begin(waiting[0]);
}

/** The one drawn longest ago gives up its seat, where none is free. */
function makeRoom(): void {
  if (live.length >= MOST_LIVE && live[0]) end(live[0], 'waiting');
}

/** The run that stopped preparations has ended: they are first in line. */
export function resume(): void {
  const stopped = halted.splice(0);
  for (const one of stopped) {
    one.state = 'waiting';
    one.changed('waiting');
  }
  waiting.unshift(...stopped);
  fill();
}

export function join(start: Drawer['start'], changed: Drawer['changed']): Seat {
  const one: Drawer = { start, changed, state: 'off' };
  let gone = false;
  let mounted = true;
  return {
    seen(inView) {
      // Told for the first time: it is where it was put, not where the reader scrolled to.
      const first = mounted;
      mounted = false;
      if (gone || one.state === 'lost') return;
      if (!inView) {
        end(one, 'off');
        fill();
      } else if (one.state === 'off') {
        if (first) makeRoom();
        if (live.length < MOST_LIVE) begin(one);
        else end(one, 'waiting');
      }
    },
    press() {
      if (gone || one.state === 'live') return;
      makeRoom();
      begin(one);
    },
    // A new run is what stops a preparation: its seat is not given to another to prepare.
    stopped: () => end(one, 'stopped'),
    lost() {
      end(one, 'lost');
      fill();
    },
    leave() {
      gone = true;
      end(one, 'off');
      fill();
    },
  };
}
