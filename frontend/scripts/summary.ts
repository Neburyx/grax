/** The record of a whole gate run: one commit, and nothing changed outside `frontend/`. */
import { rmSync, writeFileSync } from 'node:fs';
import { gateSummary, type StageResult } from './checks.ts';

export interface Checkout {
  head(): string;
  /** `git status` lines for what is changed or new outside `frontend/`. */
  outside(): string[];
}

/** Called before anything is checked; what it returns is called when every stage has passed. */
export function wholeRun(summary: string, checkout: Checkout): (stages: StageResult[]) => void {
  // A summary stands for the run that wrote it and no earlier one, also one that fails from here.
  rmSync(summary, { force: true });
  const clean = () => {
    const changes = checkout.outside();
    if (changes.length === 0) return;
    const why =
      'A whole gate run records one commit for everything outside `frontend/`, so nothing there ' +
      'may be changed or new. Commit or set aside these first:';
    throw new Error([why, ...changes].join('\n'));
  };
  clean();
  const commit = checkout.head();
  return (stages) => {
    clean();
    if (checkout.head() !== commit)
      throw new Error('another commit was checked out during the run');
    writeFileSync(summary, `${JSON.stringify(gateSummary(commit, stages), null, 2)}\n`);
  };
}
