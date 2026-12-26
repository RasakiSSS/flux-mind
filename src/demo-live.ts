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
  const streamed = new Map<string, string>();
  return new FluxEngine({
    provider: createLLMProvider(), tools: sandbox?.tools,
    unlimitedEnergy: process.env.UNLIMITED_ENERGY?.toLowerCase() === 'true',
    maxConcurrency: positive(process.env.FLUX_MAX_CONCURRENCY, 4),
    defaultImpulseEnergy: positive(process.env.FLUX_IMPULSE_ENERGY, 200),
    autoReplenishOnIdle: true, enableQuiescenceGuard: true, quiet: true, traceFilePath: null,
    onSurface: output => {
      if (!streamed.get(output.thoughtId)?.trimEnd().endsWith(output.message)) console.log(output.message);
      else process.stdout.write('\n');
      streamed.delete(output.thoughtId);
    },
    onStream: event => {
      if (event.kind === 'text' || event.kind === 'surface_preview') {
        process.stdout.write(event.delta);
        streamed.set(event.thoughtId, (streamed.get(event.thoughtId) ?? '') + event.delta);
      } else if (event.kind === 'done' && streamed.has(event.thoughtId)) {
        process.stdout.write('\n');
      }
    },
    onTrace: event => {
      if (event.type === 'THOUGHT_ERROR') console.error(event.summary);
      if (event.type === 'ENGINE_QUIESCENT' || event.type === 'ENGINE_STOPPED') streamed.clear();
      if (event.type === 'SURFACE_BLOCKED' && event.thoughtId) streamed.delete(event.thoughtId);
    },
  });
}

let engine = createEngine();
console.log('flux-mind v3.0.0  /kill <thoughtId>   /status  /board  /docs  /stop  /new  /exit');
const rl = createInterface({ input: process.stdin, output: process.stdout });
try {
  for await (const line of rl) {
    const text = line.trim();
    if (!text) continue;
    if (text === '/exit') break;
    if (text === '/status') console.log(engine.getStatus());
    else if (text === '/docs') console.table(sandbox?.workspace.list().map(({ content, ...meta }) => meta) ?? []);
    else if (text === '/board') console.table(engine.blackboard.getActiveEntries());
    else if (text.startsWith('/kill ')) console.log(engine.killThought(text.slice(6).trim()));
    else if (text === '/stop') console.log(engine.stop());
    else if (text === '/new') {
      engine.dispose();
      engine = createEngine();
      console.log('New session');
    } else if (engine.getStatus().rootIntentId) engine.injectUserInput(text);
    else engine.startIntent(text, positive(initial, 400));
  }
} finally {
  rl.close();
  engine.dispose();
}
