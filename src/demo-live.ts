import { createInterface } from 'node:readline';
import { FluxEngine, createLLMProvider, createLiveDemoTools, loadDotEnv } from './index.js';

loadDotEnv();

if (![process.env.LLM_API_KEY, process.env.OPENAI_API_KEY, process.env.ANTHROPIC_API_KEY, process.env.GEMINI_API_KEY, process.env.GOOGLE_API_KEY].some(key => !!key?.trim())) {
  console.error('Set a supported provider API key before running demo:live.');
  process.exit(1);
}

function positive(value: string | undefined, fallback: number) {
  const n = Math.floor(Number(value));
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

const initial = process.env.INITIAL_ENERGY ?? process.env.FLUX_INITIAL_ENERGY;
let sandbox: ReturnType<typeof createLiveDemoTools> | undefined;
function createEngine() {
  sandbox = process.env.FLUX_SANDBOX_TOOLS?.toLowerCase() === 'false' ? undefined : createLiveDemoTools();
  const streamed = new Set<string>();
  return new FluxEngine({
    provider: createLLMProvider(), tools: sandbox?.tools,
    unlimitedEnergy: process.env.UNLIMITED_ENERGY?.toLowerCase() === 'true' ||
      (process.env.UNLIMITED_ENERGY === undefined && initial === undefined),
    maxConcurrency: positive(process.env.FLUX_MAX_CONCURRENCY, 4),
    defaultImpulseEnergy: positive(process.env.FLUX_IMPULSE_ENERGY, 60),
    autoReplenishOnIdle: true, enableQuiescenceGuard: true, quiet: true, traceFilePath: null,
    onSurface: output => {
      if (!streamed.delete(output.thoughtId)) console.log(output.message);
      else process.stdout.write('\n');
    },
    onStream: event => {
      if (event.parentId !== null) return;
      if (event.kind === 'text' || event.kind === 'surface_preview') {
        process.stdout.write(event.delta);
        streamed.add(event.thoughtId);
      } else if (event.kind === 'done' && streamed.delete(event.thoughtId)) process.stdout.write('\n');
    },
    onTrace: event => { if (event.type === 'THOUGHT_ERROR') console.error(event.summary); },
  });
}

let engine = createEngine();
console.log('flux-mind v2.2.0   /status  /board  /docs  /stop  /new  /exit');
const rl = createInterface({ input: process.stdin, output: process.stdout });
try {
  for await (const line of rl) {
    const text = line.trim();
    if (!text) continue;
    if (text === '/exit') break;
    if (text === '/status') console.log(engine.getStatus());
    else if (text === '/docs') console.table(sandbox?.workspace.list().map(({ content, ...meta }) => meta) ?? []);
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
