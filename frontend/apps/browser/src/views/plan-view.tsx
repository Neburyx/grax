/** A plan as a tree of its steps, in lists within lists: it is read, and nothing in it is chosen. */
import type { Plan } from '@grax/wire';
import { type ReactNode, useLayoutEffect, useMemo, useRef, useState } from 'react';
import { type Operator, planTree } from '../format/plan-tree.ts';
import { pieces } from '../format/text.ts';
import { DbText } from './db-text.tsx';
import '../styles/plan.css';

/** No more steps than this are drawn, */
const STEPS = 200;
/** nor arguments of one step, */
const ARGS = 20;
/** nor of all of them, */
const ALL_ARGS = 500;
/** nor more of a step's name, an argument's name or its value. */
const NAME = 200;
const ARG_NAME = 100;
const VALUE = 1_000;
/** The deepest level that is set further in than the one above it; the level of one below is said. */
const INDENTED = 12;

interface Step extends Operator {
  /** How many of its arguments are not drawn. */
  moreArgs: number;
  children: Step[];
}

const count = (steps: Operator[]): number =>
  steps.reduce((sum, { children }) => sum + 1 + count(children), 0);

/** The steps that are drawn, a parent before its children, and how many are not. */
function cut(roots: Operator[]) {
  let steps = STEPS;
  let args = ALL_ARGS;
  const take = (from: Operator[]): Step[] => {
    const taken: Step[] = [];
    for (const each of from) {
      if (steps === 0) break;
      steps--;
      const drawn = each.args.slice(0, Math.min(ARGS, args));
      args -= drawn.length;
      const moreArgs = each.args.length - drawn.length;
      taken.push({ ...each, args: drawn, moreArgs, children: take(each.children) });
    }
    return taken;
  };
  const taken = take(roots);
  const moreArgs = (from: Step[]): number =>
    from.reduce((sum, each) => sum + each.moreArgs + moreArgs(each.children), 0);
  return { steps: taken, more: count(roots) - (STEPS - steps), moreArgs: moreArgs(taken) };
}

/** What of a step its columns are measured by. */
interface Figured {
  profile: Operator['profile'];
  children: Figured[];
}

/** How many characters each column of figures needs: its longest drawn, or its name. */
export function widths(steps: Figured[]): [number, number, number] {
  return steps.reduce<[number, number, number]>(
    ([rows, work, time], { profile, children }) => {
      const below = widths(children);
      return [
        Math.max(rows, below[0], profile?.rows.length ?? 0),
        Math.max(work, below[1], profile?.work.length ?? 0),
        Math.max(time, below[2], profile?.time.length ?? 0),
      ];
    },
    [4, 4, 4],
  );
}

const counted = (more: number, one: string) =>
  `${more.toLocaleString('en-US')} more ${one}${more === 1 ? '' : 's'}`;
const said = (more: number, one: string) =>
  `${counted(more, one)} ${more === 1 ? 'is' : 'are'} not drawn.`;

/** The one line for all that is left out, where there is any. */
function leftOut(steps: number, args: number) {
  const named = [steps && counted(steps, 'step'), args && counted(args, 'argument')].filter(
    Boolean,
  );
  const one = steps + args === 1;
  return `${named.join(' and ')} ${one ? 'is' : 'are'} not drawn. The JSON view holds the whole plan.`;
}

/** A figure under its column, with the column's name for those who do not see it. */
const Figure = ({ name, value }: { name: string; value: string }) => (
  <span className="figure">
    <span className="named">{name} </span>
    {value}{' '}
  </span>
);

/** A step's name as part of a button's: what cannot be seen in it as its escape. */
const spoken = (name: string) =>
  pieces(name.slice(0, NAME))
    .map((piece) => piece.text)
    .join('')
    .replaceAll('\n', '\\u000A');

/** A step's arguments, two lines of them until the rest is asked for. */
function Args({ children, step }: { children: ReactNode; step: string }) {
  const box = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [cut, setCut] = useState(false);
  useLayoutEffect(() => {
    const element = box.current;
    if (!element || open || typeof ResizeObserver === 'undefined') return;
    const watch = new ResizeObserver(() => setCut(element.scrollHeight > element.clientHeight));
    watch.observe(element);
    return () => watch.disconnect();
  }, [open]);
  return (
    <>
      <div ref={box} className={open ? 'args' : 'args clamped'}>
        {children}
      </div>
      {(cut || open) && (
        <button
          type="button"
          className="all"
          aria-expanded={open}
          aria-label={`${open ? 'Show less' : 'Show all'} arguments of ${step}`}
          onClick={() => setOpen(!open)}
        >
          {open ? 'Show less' : 'Show all'}
        </button>
      )}
    </>
  );
}

/** The line from the step above to this one. */
function Elbow({ level }: { level: number }) {
  const width = (Math.min(level, INDENTED) - 1) * 18;
  return (
    <svg className="tree" width={width} height="18" aria-hidden="true">
      <path d={`M${width - 10} 0V10H${width - 1}`} />
    </svg>
  );
}

function Steps({ steps, level }: { steps: Step[]; level: number }) {
  return (
    // Said to be a list: WebKit takes a list with no markers for none.
    // biome-ignore lint/a11y/noRedundantRoles: see above.
    <ul className={level > INDENTED ? 'plan-steps flat' : 'plan-steps'} role="list">
      {steps.map(({ name, args, moreArgs, profile, children }, at) => (
        // Two steps may have one id: a step is known by where it stands.
        // biome-ignore lint/suspicious/noArrayIndexKey: the steps of one plan never move.
        <li key={at}>
          <div className="step">
            <div className="what">
              {level > 1 && <Elbow level={level} />}
              <div className="said">
                <span className={level > INDENTED ? 'level' : 'named'}>Level {level} </span>
                <b>
                  <DbText text={name} limit={NAME} />
                </b>{' '}
                {args.length + moreArgs > 0 && (
                  <Args step={spoken(name)}>
                    {args.map((arg, n) => (
                      // biome-ignore lint/suspicious/noArrayIndexKey: nor do a step's arguments.
                      <span className="arg" key={n}>
                        <DbText text={arg.name} limit={ARG_NAME} />
                        =
                        <DbText text={arg.value} limit={VALUE} />{' '}
                      </span>
                    ))}
                    {moreArgs > 0 && <span className="arg">{said(moreArgs, 'argument')}</span>}
                  </Args>
                )}
              </div>
            </div>
            {profile && (
              <div className="figures">
                <Figure name="Rows" value={profile.rows} />
                <Figure name="Work" value={profile.work} />
                <Figure name="Time" value={profile.time} />
              </div>
            )}
          </div>
          {children.length > 0 && <Steps steps={children} level={level + 1} />}
        </li>
      ))}
    </ul>
  );
}

export function PlanView({ id, plan }: { id: number; plan: Plan }) {
  const { steps, more, moreArgs } = useMemo(() => cut(planTree(plan)), [plan]);
  const box = useRef<HTMLElement>(null);
  // Set on the element by script: the content policy refuses a `style` attribute in markup.
  useLayoutEffect(() => {
    const [rows, work, time] = widths(steps);
    box.current?.style.setProperty('--rows', `${rows}ch`);
    box.current?.style.setProperty('--work', `${work}ch`);
    box.current?.style.setProperty('--time', `${time}ch`);
  }, [steps]);
  const profiled = steps.some(({ profile }) => profile);
  return (
    <section
      ref={box}
      className="plan"
      // biome-ignore lint/a11y/noNoninteractiveTabindex: a box that scrolls is scrolled by keys too.
      tabIndex={0}
      aria-label={`Plan of result ${id}`}
    >
      {/* Together, so that the headings are no narrower than the deepest step. */}
      <div className="rows">
        {profiled && (
          // Seen only: each figure has its name beside it.
          <div className="step heads" aria-hidden="true">
            <div className="what">Step</div>
            <div className="figures">
              <span className="figure">Rows</span>
              <span className="figure">Work</span>
              <span className="figure">Time</span>
            </div>
          </div>
        )}
        {steps.length > 0 ? <Steps steps={steps} level={1} /> : <p>The plan has no steps.</p>}
      </div>
      {more + moreArgs > 0 && <p className="left-out">{leftOut(more, moreArgs)}</p>}
      <p className="foot">
        {profiled
          ? 'Rows is what a step passed up. Work counts what a step did in storage. Time includes the steps below it, so the times do not add up to a total.'
          : 'EXPLAIN shows the steps without running the statement.'}
      </p>
    </section>
  );
}
