import { rmSync } from 'node:fs';
import { join } from 'node:path';
import {
  FULL_SIZE_ALLOWED,
  GATE,
  gateChoice,
  inventoryDifference,
  type StageResult,
  trackedBuildOutput,
} from './checks.ts';
import {
  changesOutsideWorkspace,
  head,
  inventory,
  REPOSITORY,
  strayIgnoredFiles,
  trackedFiles,
} from './repository.ts';
import { STAGES } from './stages.ts';
import { wholeRun } from './summary.ts';

const SUMMARY = join(REPOSITORY, 'target/frontend/gate-summary.json');

function checkOutputs(before: Map<string, string>): void {
  const problems = [
    ...trackedBuildOutput(trackedFiles()).map((path) => `tracked build output: ${path}`),
    ...strayIgnoredFiles().map((path) => `ignored file: ${path}`),
    ...inventoryDifference(before, inventory()).map((change) => `output out of place, ${change}`),
  ];
  if (problems.length > 0) throw new Error(problems.join('\n'));
}

async function gate(args: string[]): Promise<void> {
  const { only, fullSize } = gateChoice(
    args,
    STAGES.map(([name]) => name),
  );
  // Set only by what was asked here, never taken from around.
  if (fullSize) process.env[FULL_SIZE_ALLOWED] = '1';
  else delete process.env[FULL_SIZE_ALLOWED];
  const selected = STAGES.filter(([name]) => only === undefined || name === only);
  const checkout = { head, outside: changesOutsideWorkspace };
  const record = only === undefined ? wholeRun(SUMMARY, checkout) : undefined;
  const before = inventory();
  // Against itself: only the tracked and ignored files can be wrong before anything has run.
  checkOutputs(before);
  // A part of a run leaves no earlier summary standing either.
  rmSync(SUMMARY, { force: true });
  const results: StageResult[] = [];
  for (const [name, stage] of selected) {
    const started = Date.now();
    try {
      const count = await stage(fullSize);
      if (!(count > 0)) throw new Error('nothing to check');
      const seconds = Number(((Date.now() - started) / 1000).toFixed(1));
      results.push({ stage: name, count, seconds });
      console.log(`ok ${name}: ${count} in ${seconds} s`);
    } catch (error) {
      console.error(`FAILED ${name}`);
      throw error;
    }
    if (name === 'build') checkOutputs(before);
  }
  checkOutputs(before);
  if (!record) {
    console.log('partial run passed');
    return;
  }
  record(results);
  console.log(`${results.length} of ${GATE.length} stages passed`);
}

try {
  await gate(process.argv.slice(2));
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
}
