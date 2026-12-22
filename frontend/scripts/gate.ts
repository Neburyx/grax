import { inventoryDifference, trackedBuildOutput } from './checks.ts';
import { inventory, strayIgnoredFiles, trackedFiles } from './repository.ts';
import { STAGES } from './stages.ts';

const TOTAL_STAGES = 10;

function checkOutputs(before: Map<string, string>): void {
  const problems = [
    ...trackedBuildOutput(trackedFiles()).map((path) => `tracked build output: ${path}`),
    ...strayIgnoredFiles().map((path) => `ignored file: ${path}`),
    ...inventoryDifference(before, inventory()).map((change) => `output out of place, ${change}`),
  ];
  if (problems.length > 0) throw new Error(problems.join('\n'));
}

async function gate(args: string[]): Promise<void> {
  const only = args[0] === '--only' ? args[1] : undefined;
  const selected = STAGES.filter(([name]) => only === undefined || name === only);
  if ((args.length > 0 && (args.length !== 2 || only === undefined)) || selected.length === 0) {
    throw new Error(`usage: pnpm gate [--only ${STAGES.map(([name]) => name).join('|')}]`);
  }
  const before = inventory();
  // Against itself: only the tracked and ignored files can be wrong before anything has run.
  checkOutputs(before);
  for (const [name, stage] of selected) {
    const started = Date.now();
    try {
      const count = await stage();
      if (!(count > 0)) throw new Error('nothing to check');
      console.log(`ok ${name}: ${count} in ${((Date.now() - started) / 1000).toFixed(1)} s`);
    } catch (error) {
      console.error(`FAILED ${name}`);
      throw error;
    }
    if (name === 'build') checkOutputs(before);
  }
  checkOutputs(before);
  console.log(
    only === undefined
      ? `${selected.length} of ${TOTAL_STAGES} stages passed (incomplete)`
      : 'partial run passed',
  );
}

try {
  await gate(process.argv.slice(2));
} catch (error) {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
}
