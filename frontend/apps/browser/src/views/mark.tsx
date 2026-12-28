/** The shape and tone of an end. The shape carries what the colour repeats and the name says. */
import type { ReactNode } from 'react';
import type { Mark } from '../format/words.ts';

export type Tone = 'run' | 'ok' | 'warn' | 'fail' | 'unk';

/** A line that reaches its node is a finished result. No other one gets there. */
const full = (
  <>
    <path d="M1 7H20" />
    <circle className="f" cx="24" cy="7" r="5" />
  </>
);

const MARKS: Record<Mark, { tone: Tone; shape: ReactNode }> = {
  Running: {
    tone: 'run',
    shape: (
      <>
        <path d="M1 7H20" />
        <circle className="f go" cx="22" cy="7" r="4" />
      </>
    ),
  },
  Complete: { tone: 'ok', shape: full },
  Saved: { tone: 'ok', shape: full },
  'Saved, no details': {
    tone: 'ok',
    shape: (
      <>
        <path d="M1 7H18" />
        <circle cx="24" cy="7" r="5" />
        <circle className="f" cx="24" cy="7" r="2" />
      </>
    ),
  },
  Cut: { tone: 'warn', shape: <path d="M1 7H16M17 1V13M22 7h.1M27 7h.1" /> },
  'Ended early': { tone: 'warn', shape: <path d="M1 7H10L13 2L16 12L18 7M23 7h.1M28 7h.1" /> },
  Stopped: {
    tone: 'warn',
    shape: (
      <>
        <path d="M1 7H15" />
        <rect className="f" x="18" y="2" width="10" height="10" rx="1" />
      </>
    ),
  },
  'Time limit reached': {
    tone: 'warn',
    shape: (
      <>
        <path d="M1 7H15" />
        <circle cx="23" cy="7" r="5.5" />
        <path d="M23 4V7L25 8.5" />
      </>
    ),
  },
  Failed: { tone: 'fail', shape: <path d="M1 7H14M18.5 2.5L27.5 11.5M27.5 2.5L18.5 11.5" /> },
  'Outcome unknown': {
    tone: 'unk',
    shape: (
      <>
        <path d="M1 7h.1M6 7h.1M11 7h.1M20.5 4.5a2.8 2.8 0 1 1 4 2.6c-.9.5-1.3.9-1.3 1.7" />
        <circle className="f" cx="23.2" cy="12.3" r="1.4" />
      </>
    ),
  },
};

/** `label` is for what ends in the same shape and is called otherwise, as an index that is online. */
export function EndMark({ mark, label = mark }: { mark: Mark; label?: string }) {
  const { tone, shape } = MARKS[mark];
  return (
    <span className={`end t-${tone}`}>
      <svg viewBox="0 0 30 14" aria-hidden="true">
        {shape}
      </svg>
      {label}
    </span>
  );
}

/**
 * The tone of the box that an end's sentences stand in, if they stand in one: every end but a whole
 * answer, and one that had rows dropped.
 */
export function boxOf(mark: Mark, partial?: boolean): Tone | undefined {
  if (mark === 'Complete' || mark === 'Saved') return partial ? 'warn' : undefined;
  return MARKS[mark].tone;
}
