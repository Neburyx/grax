/** A plan as its tree is drawn: every figure spelled exactly. */
import type { Plan, PlanNode } from '@grax/wire';

export interface Operator {
  id: string;
  name: string;
  args: { name: string; value: string }[];
  /** `null` for an explained plan. */
  profile: { rows: string; work: string; time: string } | null;
  children: Operator[];
}

/** The largest first, each with the decimal places that hold a nanosecond of it. */
const UNITS = [
  ['s', 9],
  ['ms', 6],
  ['µs', 3],
] as const;

/** Nanoseconds in the largest unit they reach, with no digit rounded away. */
export function duration(nanos: string): string {
  // No time passes through a `Number`.
  const total = BigInt(nanos);
  for (const [unit, places] of UNITS) {
    const one = 10n ** BigInt(places);
    if (total < one) continue;
    const rest = `${total % one}`.padStart(places, '0').replace(/0+$/, '');
    return `${total / one}${rest && `.${rest}`} ${unit}`;
  }
  return `${total} ns`;
}

function operator({ id, name, args, profile, children }: PlanNode): Operator {
  return {
    id: `${id}`,
    name,
    args,
    profile: profile && {
      rows: `${profile.rows}`,
      work: `${profile.work}`,
      time: duration(profile.timeCoarse),
    },
    children: children.map(operator),
  };
}

/** One root for each segment of the plan, in order. */
export const planTree = ({ segments }: Plan): Operator[] => segments.map(operator);
