import { createInterface } from 'node:readline';
import { FluxEngine, OpenAICompatProvider, ToolRegistry, loadDotEnv } from './index.js';

loadDotEnv();

if (!process.env.LLM_API_KEY?.trim()) {
  console.error('Set LLM_API_KEY in your process environment before running demo:live.');
  process.exit(1);
}

function positive(value: string | undefined, fallback: number) {
  const n = Math.floor(Number(value));
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

const initial = process.env.INITIAL_ENERGY ?? process.env.FLUX_INITIAL_ENERGY;
function createEngine() {
  return new FluxEngine({
    provider: new OpenAICompatProvider(), tools: new ToolRegistry(),
    unlimitedEnergy: process.env.UNLIMITED_ENERGY?.toLowerCase() === 'true' ||
      (process.env.UNLIMITED_ENERGY === undefined && initial === undefined),
    maxConcurrency: positive(process.env.FLUX_MAX_CONCURRENCY, 4),
    defaultImpulseEnergy: positive(process.env.FLUX_IMPULSE_ENERGY, 60),
    autoReplenishOnIdle: true, enableQuiescenceGuard: true, quiet: true, traceFilePath: null,
    onSurface: output => console.log(output.message),
    onTrace: event => { if (event.type === 'THOUGHT_ERROR') console.error(event.summary); },
  });
}

let engine = createEngine();
console.log('flux-mind v2.0.0   /status  /board  /stop  /new  /exit');
const rl = createInterface({ input: process.stdin, output: process.stdout });
try {
  for await (const line of rl) {
    const text = line.trim();
    if (!text) continue;
    if (text === '/exit') break;
    if (text === '/status') console.log(engine.getStatus());
    else if (text === '/board') console.table(engine.blackboard.getActiveEntries());
    else if (text === '/stop') console.log(engine.stop());
    else if (text === '/new') {
      engine.dispose();
      engine = createEngine();
      console.log('New session');
    } else if (engine.getStatus().rootIntentId) engine.injectUserInput(text);
    else engine.startIntent(text, positive(initial, 100));
  }
} finally {
  rl.close();
  engine.dispose();
}
