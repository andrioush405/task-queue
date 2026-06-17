import { TaskQueue } from './queue.js';

interface EvalJob {
  model: string;
  prompt: string;
}

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

// A stand-in scorer. It's slow and flaky on purpose, to exercise retries and the
// dead-letter path the way a real external scoring service would.
const queue = new TaskQueue<EvalJob, number>(
  async (job) => {
    await delay(40 + Math.random() * 120);
    if (Math.random() < 0.3) throw new Error('scorer timed out');
    return Math.round(Math.random() * 100) / 100;
  },
  { concurrency: 3, maxAttempts: 3, baseDelayMs: 100 },
);

queue.on('completed', (job, score) => console.log(`  done   ${job.payload.model} -> ${score}`));
queue.on('retry', (job, err, ms) =>
  console.log(`  retry  ${job.payload.model} in ${ms}ms (${err.message})`),
);
queue.on('dead', (job, err) => console.log(`  dead   ${job.payload.model} (${err.message})`));
queue.on('drained', () => console.log('  -- queue idle --'));

const models = ['atlas-v2', 'orion-mini', 'nimbus-7', 'corvus-large'];

async function main() {
  console.log('enqueuing 12 eval jobs (concurrency 3)\n');

  const results = [];
  for (let i = 0; i < 12; i++) {
    const model = models[i % models.length];
    results.push(queue.add({ model, prompt: `case ${i}` }));
  }

  // Let every job reach a terminal state (success or dead) so retries play out.
  await Promise.allSettled(results);

  // Queue is idle by now, so this just closes it cleanly.
  await queue.shutdown();
  console.log('\nfinal metrics:', queue.metrics());
}

main();
