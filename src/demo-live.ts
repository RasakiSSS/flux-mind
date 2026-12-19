import fs from 'node:fs';
import path from 'node:path';
import readline from 'node:readline';
import { FluxEngine } from './engine.js';
import { MockScenarioProvider, OpenAICompatProvider } from './llm.js';
import { createDefaultTools } from './tools.js';
import { createWorkspaceTools } from './workspace-tools.js';
import type { LLMProvider } from './types.js';

function loadDotEnv(filePath = path.resolve(process.cwd(), '.env')): boolean {
  if (!fs.existsSync(filePath)) return false;

  const content = fs.readFileSync(filePath, 'utf8');
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;

    const eqIdx = line.indexOf('=');
    if (eqIdx <= 0) continue;

    const key = line.slice(0, eqIdx).trim();
    let value = line.slice(eqIdx + 1).trim();

    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }

    if (key && process.env[key] === undefined) {
      process.env[key] = value;
    }
  }
  return true;
}

function parsePositiveInt(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const parsed = Number.parseInt(raw, 10);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : fallback;
}

async function main(): Promise<void> {
  const loadedEnv = loadDotEnv();
  const useMockFlag = process.argv.includes('--mock');

  const initialEnergySetting = process.env.INITIAL_ENERGY ?? process.env.FLUX_INITIAL_ENERGY;
  const initialEnergy = parsePositiveInt(initialEnergySetting, 100);
  const unlimitedEnergy =
    process.env.UNLIMITED_ENERGY === undefined
      ? initialEnergySetting === undefined
      : process.env.UNLIMITED_ENERGY.trim().toLowerCase() === 'true';
  const impulseEnergy = parsePositiveInt(process.env.FLUX_IMPULSE_ENERGY, 60);
  const maxConcurrency = parsePositiveInt(process.env.FLUX_MAX_CONCURRENCY, 4);

  let provider: LLMProvider;
  if (useMockFlag) {
    provider = new MockScenarioProvider();
  } else {
    if (!process.env.LLM_API_KEY) {
      console.error('\x1b[1m\x1b[91m[ERROR] 缺少 LLM_API_KEY 环境变量。\x1b[0m');
      console.error('请参考 .env.example 在当前目录创建 .env 并填写 LLM_BASE_URL / LLM_API_KEY / LLM_MODEL，');
      console.error('或使用 `npx tsx src/demo-live.ts --mock` 以本地 Mock 模式体验全双工交互 CLI。');
      process.exit(1);
    }
    provider = new OpenAICompatProvider();
  }

  const rl = readline.createInterface({
    input: process.stdin,
    output: process.stdout,
    prompt: '\x1b[1m\x1b[36mflux>\x1b[0m ',
  });

  const printLine = (text: string): void => {
    if (process.stdout.isTTY) {
      readline.clearLine(process.stdout, 0);
      readline.cursorTo(process.stdout, 0);
      process.stdout.write(`${text}\n`);
      rl.prompt(true);
    } else {
      process.stdout.write(`${text}\n`);
    }
  };

  const engine = new FluxEngine({
    provider,
    tools: useMockFlag ? createDefaultTools() : createWorkspaceTools(),
    cThink: 10,
    eMin: 10,
    maxConcurrency,
    defaultImpulseEnergy: impulseEnergy,
    unlimitedEnergy,
    autoReplenishOnIdle: !useMockFlag,
    preserveSerialRelayEnergy: !useMockFlag,
    enableQuiescenceGuard: !useMockFlag,
    toolDedupTtlMs: useMockFlag ? 5000 : 60_000,
    traceFilePath: path.resolve(process.cwd(), 'trace.jsonl'),
    onLogLine(formattedLine) {
      printLine(formattedLine);
    },
    onSurface(output) {
      printLine(
        `\n\x1b[1m\x1b[92m=== [AI 回复 ${output.id} | epoch=${output.epoch} | ${output.thoughtId}] ===\x1b[0m\n` +
          `\x1b[92m${output.message}\x1b[0m\n`
      );
    },
  });

  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log('\x1b[1m\x1b[36m  flux-mind Phase 1 — Interactive Full-Duplex Consciousness CLI\x1b[0m');
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log(
    `Provider: ${provider.name}` +
      (useMockFlag
        ? ' (mock mode)'
        : ` | Model: ${process.env.LLM_MODEL ?? 'gpt-4o-mini'} | .env: ${loadedEnv ? 'loaded' : 'env-only'}`)
  );
  console.log('使用说明：');
  console.log('  • 直接输入初始任务并回车启动意识流（例如：排查订单接口突然变慢）');
  console.log('  • 后台念头并发运转的【任意时刻】直接敲回车输入新指令，实时触发 epoch++ 非破坏性插话');
  console.log('  • 命令：/status 查看状态 | /board 查看活跃黑板 | /new <任务> 新建意图 | /exit 退出\n');

  console.log('  /stop aborts current thoughts and tools while preserving memory for continuation.');
  let hasStarted = false;

  rl.prompt();

  rl.on('line', (rawLine) => {
    const input = rawLine.trim();
    if (!input) {
      rl.prompt();
      return;
    }

    if (input === '/exit' || input === '/quit') {
      rl.close();
      return;
    }

    if (input === '/help') {
      printLine(
        '可用命令：\n' +
          '  /status       查看当前 epoch、活跃念头、在途工具与队列长度\n' +
          '  /board        查看当前黑板活跃条目（不含已 supersedes 废止条目）\n' +
          '  /new <任务>   以初始能量重新发起一个 root_intent\n' +
          '  /exit         退出交互 CLI'
      );
      return;
    }

    if (input === '/status') {
      const s = engine.getStatus();
      printLine(
        `\x1b[33m[STATUS]\x1b[0m epoch=${s.epoch} | activeThoughts=${s.activeThoughts} | activeTools=${s.activeTools} | queue=${s.queueLength} | totalThoughts=${s.totalThoughtsExecuted} | totalTools=${s.totalToolsExecuted} | quiescent=${s.isQuiescent}`
      );
      return;
    }

    if (input === '/stop') {
      const result = engine.stop('cli_manual_stop');
      printLine(
        `\x1b[33m[STOP]\x1b[0m stopped=${result.stopped} | abortedThoughts=${result.abortedThoughts} | droppedQueued=${result.droppedQueued} | cancelledTools=${result.cancelledTools}`
      );
      return;
    }

    if (input === '/board') {
      const entries = engine.blackboard.getActiveEntries();
      if (entries.length === 0) {
        printLine('\x1b[33m[BOARD]\x1b[0m (空)');
        return;
      }
      const lines = entries.map(
        (e) =>
          `  [${e.id}] (${e.type}, E${e.epoch}, sal=${e.salience.toFixed(2)}, tags=${e.tags.join(',') || '-'}) ${e.content}`
      );
      printLine(`\x1b[33m[BOARD] Active Entries (${entries.length}):\x1b[0m\n${lines.join('\n')}`);
      return;
    }

    if (input.startsWith('/new ')) {
      const prompt = input.slice(5).trim();
      if (!prompt) {
        printLine('\x1b[31m用法：/new <新任务描述>\x1b[0m');
        return;
      }
      hasStarted = true;
      engine.startIntent(prompt, initialEnergy);
      rl.prompt();
      return;
    }

    if (!hasStarted) {
      hasStarted = true;
      engine.startIntent(input, initialEnergy);
    } else {
      // Full-duplex non-destructive mid-flight interruption: bumps epoch without aborting running thoughts.
      engine.injectUserInput(input, impulseEnergy);
    }

    rl.prompt();
  });

  rl.on('close', () => {
    console.log('\n已退出 flux-mind CLI。');
    process.exit(0);
  });
}

void main();
