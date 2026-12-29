/**
 * How the drawing gives way while a node is moved. Each node a few lines away is pulled along by a
 * share of the move that fades with every line, as on a soft spring to where it stood, and circles
 * that would lie on one another are pushed apart. Nothing further off takes part, and nothing keeps
 * a speed, so all comes to rest.
 */

export interface Body {
  x: number;
  y: number;
  radius: number;
}

export interface Spot {
  x: number;
  y: number;
}

export interface Motion {
  /**
   * One frame, with the held node at `pointer`: each pulled node goes `ease` of its way. Gives the
   * circles that are now elsewhere than last told, and whether the springs have come to rest.
   */
  step: (
    pointer: Spot,
    ease: number,
    /** A last parting, which works until this time and no longer. */
    last?: number,
  ) => { moved: Map<number, Spot>; still: boolean };
}

/** A node with one neighbour keeps to it; any other follows less, a much connected one least. */
const LEAF = 0.92;
const NEXT = 0.55;
const MANY = 6;
/** A node with more neighbours than this pulls each of them less, lest all the drawing follow it. */
const CROWD = 12;
/** A smaller share of the move than this is none. */
const FAINTEST = 0.06;
/** A spring this near its end is at it. */
const RESTING = 0.3;
const GAP = 3;
const PASSES = 16;
/** Of one circle at another, in a frame: the work a frame may take. */
const LOOKS = 120_000;

/** The share of the held node's move that each node near it takes, by the shortest pull. */
function shares(near: readonly ReadonlySet<number>[], held: number): Map<number, number> {
  const share = new Map([[held, 1]]);
  const queue = [held];
  for (let next = 0; next < queue.length; next++) {
    const node = queue[next] as number;
    const pull = Math.min(1, Math.sqrt(CROWD / (near[node] as ReadonlySet<number>).size));
    for (const other of near[node] as ReadonlySet<number>) {
      const many = (near[other] as ReadonlySet<number>).size;
      const give = many === 1 ? LEAF : NEXT * Math.min(1, MANY / many);
      const by = (share.get(node) as number) * pull * give;
      if (by < FAINTEST || by <= (share.get(other) ?? 0)) continue;
      share.set(other, by);
      queue.push(other);
    }
  }
  return share;
}

/**
 * Pushes apart what a circle in `stirred` lies on; a `fixed` one does not give way. Without `until`
 * the work is what one frame may take; with it, what there is time for. Says whether all is parted.
 */
function part(
  at: Body[],
  fixed: ReadonlySet<number>,
  stirred: Set<number>,
  until?: number,
): boolean {
  const reach = 2 * at.reduce((most, { radius }) => Math.max(most, radius), 0) + GAP;
  const cell = ({ x, y }: Spot) => Math.floor(x / reach) * 131072 + Math.floor(y / reach);
  let looks = 0;
  const grid = new Map<number, number[]>();
  const keys = at.map(cell);
  const file = (i: number) => {
    const key = keys[i] as number;
    const there = grid.get(key);
    if (there) there.push(i);
    else grid.set(key, [i]);
  };
  /** Files a circle anew once it has been pushed into another cell. */
  const refile = (i: number) => {
    const key = cell(at[i] as Body);
    if (key === keys[i]) return;
    const there = grid.get(keys[i] as number) as number[];
    there.splice(there.indexOf(i), 1);
    keys[i] = key;
    file(i);
  };
  for (const i of at.keys()) file(i);
  const spent = () =>
    until === undefined ? looks > LOOKS : looks % 1024 === 0 && performance.now() > until;
  for (let pass = 0; until !== undefined || pass < PASSES; pass++) {
    let pushed = false;
    // A circle that is pushed joins the set, and is then looked at in turn.
    for (const i of stirred) {
      const a = at[i] as Body;
      const column = Math.floor(a.x / reach);
      const row = Math.floor(a.y / reach);
      for (let dx = -1; dx <= 1; dx++) {
        for (let dy = -1; dy <= 1; dy++) {
          for (const j of grid.get((column + dx) * 131072 + row + dy) ?? []) {
            if (j === i) continue;
            looks++;
            if (spent()) return false;
            const b = at[j] as Body;
            const need = a.radius + b.radius + GAP;
            let [x, y] = [b.x - a.x, b.y - a.y];
            let apart = Math.hypot(x, y);
            if (apart >= need - 0.5 || (fixed.has(i) && fixed.has(j))) continue;
            // Two in one place part along a line of their own.
            if (apart === 0) [x, y, apart] = [Math.cos(j), Math.sin(j), 1];
            const by = (need - apart) / apart;
            const mine = fixed.has(i) ? 0 : fixed.has(j) ? 1 : 0.5;
            a.x -= x * by * mine;
            a.y -= y * by * mine;
            b.x += x * by * (1 - mine);
            b.y += y * by * (1 - mine);
            refile(i);
            refile(j);
            if (!fixed.has(j)) stirred.add(j);
            pushed = true;
          }
        }
      }
    }
    if (!pushed) return true;
  }
  return false;
}

/** All circles parted from one another, as far as there is time until `until`. */
export function unstack(
  bodies: readonly Body[],
  fixed: ReadonlySet<number>,
  until: number,
): Spot[] {
  const at = bodies.map((body) => ({ ...body }));
  part(at, fixed, new Set(at.keys()), until);
  return at.map(({ x, y }) => ({ x, y }));
}

export function motion(
  bodies: readonly Body[],
  edges: readonly (readonly [number, number])[],
  held: number,
): Motion {
  const near = bodies.map(() => new Set<number>());
  for (const [source, target] of edges) {
    if (source === target) continue;
    near[source]?.add(target);
    near[target]?.add(source);
  }
  const pulled = shares(near, held);
  pulled.delete(held);
  const springs = new Map([...pulled.keys()].map((i) => [i, { ...(bodies[i] as Body) }]));
  const told: Spot[] = bodies.map(({ x, y }) => ({ x, y }));
  const mine = new Set([held]);

  /** Set for the rest of the move once a frame has not parted all: each then goes on from the last. */
  let crowded = false;
  let sprung = new Map<number, Spot>();

  return {
    step: (pointer, ease, last) => {
      const from = bodies[held] as Body;
      const [right, up] = [pointer.x - from.x, pointer.y - from.y];
      let still = true;
      for (const [i, spring] of springs) {
        const origin = bodies[i] as Body;
        const share = pulled.get(i) as number;
        const x = origin.x + right * share;
        const y = origin.y + up * share;
        const done = Math.hypot(x - spring.x, y - spring.y) * (1 - ease) < RESTING;
        spring.x = done ? x : spring.x + (x - spring.x) * ease;
        spring.y = done ? y : spring.y + (y - spring.y) * ease;
        still &&= done;
      }
      // From the springs' places, so that what was pushed aside comes back; among a crowd, which
      // takes more than one frame to part, from where the last frame got to.
      const at = bodies.map((body, i) => {
        const spring = springs.get(i);
        if (!crowded) return { ...(spring ?? body) };
        const was = sprung.get(i);
        const { x, y } = told[i] as Spot;
        if (!spring || !was) return { x, y, radius: body.radius };
        return { x: x + spring.x - was.x, y: y + spring.y - was.y, radius: body.radius };
      });
      sprung = new Map([...springs].map(([i, { x, y }]) => [i, { x, y }]));
      Object.assign(at[held] as Body, pointer);
      const stirred = new Set([held]);
      for (const [i, spring] of springs) {
        const origin = bodies[i] as Body;
        if (Math.hypot(spring.x - origin.x, spring.y - origin.y) > RESTING) stirred.add(i);
      }
      // In a crowd every circle that has been moved may still lie on another.
      if (crowded) {
        for (const [i, { x, y }] of at.entries()) {
          const origin = bodies[i] as Body;
          if (x !== origin.x || y !== origin.y) stirred.add(i);
        }
      }
      const parted = part(at, mine, stirred, last);
      crowded ||= !parted;
      still &&= parted;
      const moved = new Map<number, Spot>();
      for (const [i, { x, y }] of at.entries()) {
        const was = told[i] as Spot;
        if (i === held || (was.x === x && was.y === y)) continue;
        told[i] = { x, y };
        moved.set(i, { x, y });
      }
      return { moved, still };
    },
  };
}
