import { Blackboard } from './blackboard.js';
import { FluxEngine, ToolRunner } from './engine.js';
import { OpenAICompatProvider } from './llm.js';
import { createFluxServer } from './server.js';
import { canonicalizeArgs, ToolRegistry } from './tools.js';
import type {
  BlackboardEntry,
  LLMProvider,
  ThoughtAction,
  ThoughtPacket,
  ToolDescriptor,
} from './types.js';

interface AssertionResult {
  name: string;
  passed: boolean;
  detail: string;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function testBlackboardFixes(): Promise<AssertionResult> {
  const bb = new Blackboard({ maxPinnedImpulses: 5 });
  const root = bb.write({
    id: 'root_1',
    type: 'root_intent',
    content: '主任务',
    tags: ['root_intent'],
    createdBy: 'user',
  });

  // 1) Duplicate custom id must be rejected without mutating entries/entryMap.
  let duplicateRejected = false;
  try {
    bb.write({
      id: 'root_1',
      type: 'fact',
      content: '重复ID注入',
      createdBy: 'test',
    });
  } catch {
    duplicateRejected = true;
  }

  // 2) Pin 7 active impulses -> slice must keep LATEST 5 (imp_3..imp_7), and under tight maxEntries=3 keep LATEST 2 (imp_6..imp_7).
  for (let i = 1; i <= 7; i += 1) {
    const ep = bb.bumpEpoch();
    bb.write({
      id: `imp_${i}`,
      epoch: ep,
      type: 'user_impulse',
      content: `指令_${i}`,
      tags: ['user_impulse'],
      createdBy: 'user',
      timestamp: 1000 + i * 10,
    });
  }

  const slice10 = bb.getSlice(root.id, [], 10);
  const pinnedIds10 = slice10.filter((e) => e.type === 'user_impulse').map((e) => e.id);
  const keptLatest5 =
    pinnedIds10.length === 5 &&
    pinnedIds10[0] === 'imp_3' &&
    pinnedIds10[4] === 'imp_7';

  const sliceTight = bb.getSlice(root.id, [], 3);
  const tightIds = sliceTight.map((e) => e.id);
  const keptLatestUnderTightCap =
    tightIds.length === 3 &&
    tightIds[0] === 'root_1' &&
    tightIds[1] === 'imp_6' &&
    tightIds[2] === 'imp_7';

  // 3) Defensive cloning: mutating returned objects/tags must not corrupt internal state.
  const fact = bb.write({
    id: 'fact_immutable',
    type: 'fact',
    content: '原始事实内容',
    tags: ['alpha', 'beta'],
    createdBy: 'T1',
  });
  fact.content = '被外部篡改';
  fact.tags.push('poisoned');
  const sliceForMutate = bb.getSlice(root.id, ['alpha'], 12);
  const sliceFact = sliceForMutate.find((e) => e.id === 'fact_immutable');
  if (sliceFact) {
    sliceFact.content = '切片被篡改';
    sliceFact.tags.push('mutated');
  }
  const freshRead = bb.getEntry('fact_immutable');
  const immutabilityIntact =
    freshRead?.content === '原始事实内容' &&
    freshRead?.tags.length === 2 &&
    !freshRead.tags.includes('poisoned') &&
    !freshRead.tags.includes('mutated');

  // 4) New steering_summary automatically supersedes previous active steering_summary.
  const sum1 = bb.write({
    type: 'steering_summary',
    content: '旧摘要 v1',
    tags: ['steering'],
    createdBy: 'T2',
  });
  const sum2 = bb.write({
    type: 'steering_summary',
    content: '新摘要 v2',
    tags: ['steering'],
    createdBy: 'T3',
  });
  const activeSummaries = bb.getActiveEntries().filter((e) => e.type === 'steering_summary');
  const autoSupersededSummary =
    bb.isSuperseded(sum1.id) &&
    !bb.isSuperseded(sum2.id) &&
    activeSummaries.length === 1 &&
    activeSummaries[0]?.id === sum2.id;

  return {
    name: 'Blackboard Fixes (尾部置顶保留 / 防御拷贝 / 唯一ID / 自动废止旧摘要)',
    passed:
      duplicateRejected &&
      keptLatest5 &&
      keptLatestUnderTightCap &&
      immutabilityIntact &&
      autoSupersededSummary,
    detail: `dupRejected=${duplicateRejected}, latest5=${keptLatest5}, tightLatest2=${keptLatestUnderTightCap}, immutable=${immutabilityIntact}, autoSupersedeSummary=${autoSupersededSummary}`,
  };
}

async function testToolRunnerReentrancyAndWaiterIsolation(): Promise<AssertionResult> {
  const registry = new ToolRegistry();
  let executeCount = 0;

  registry.register({
    name: 'slow_probe',
    description: 'test tool',
    effect: 'read',
    parametersSchema: { type: 'object', properties: {} },
    async execute() {
      executeCount += 1;
      await sleep(50);
      return 'probe_ok';
    },
  });

  const runner = new ToolRunner(registry, { ttlMs: 5000 });
  const args = { env: 'prod' };
  const canonical = canonicalizeArgs(args);
  const cacheKey = `slow_probe::${canonical}`;

  let reentrantKind = '';
  let waiter1Called = false;
  let waiter2Called = false;

  await new Promise<void>((resolve) => {
    const job1 = {
      dispatchId: 'd1',
      toolName: 'slow_probe',
      args,
      canonicalArgs: canonical,
      cacheKey,
      effect: 'read' as const,
      allocatedEnergy: 15,
      originThoughtId: 'T1',
      rootIntentId: 'root',
      dispatchedEpoch: 1,
      relayFocusPrompt: 'relay1',
      relayContextTags: [],
    };
    const job2 = { ...job1, dispatchId: 'd2', originThoughtId: 'T2', relayFocusPrompt: 'relay2' };

    runner.submit(job1, {
      onWritePending: () => {
        // Re-entrant submission during synchronous onWritePending MUST coalesce instead of executing twice!
        const reentrantStatus = runner.submit(job2, {
          onWritePending: () => 'should_not_run',
          onWriteResult: () => 'should_not_run',
          onComplete: () => {
            waiter2Called = true;
            resolve();
          },
        });
        reentrantKind = reentrantStatus.kind;
        return 'bb_pending_1';
      },
      onWriteResult: () => 'bb_result_1',
      onComplete: () => {
        waiter1Called = true;
        // Throw inside first waiter callback; second waiter MUST still be notified!
        throw new Error('simulated waiter1 failure');
      },
    });
  });

  return {
    name: 'ToolRunner Fixes (单飞防同步重入 & 等待者回调异常隔离)',
    passed:
      reentrantKind === 'dedup_inflight' &&
      executeCount === 1 &&
      waiter1Called &&
      waiter2Called &&
      runner.getInFlightTools().length === 0,
    detail: `reentrant=${reentrantKind}, executions=${executeCount}, waiter1=${waiter1Called}, waiter2=${waiter2Called}, inFlightAfter=${runner.getInFlightTools().length}`,
  };
}

async function testQuiescenceGuardSynthesis(): Promise<AssertionResult> {
  let synthesisCalls = 0;

  const provider: LLMProvider = {
    name: 'SilentConclusionProvider',
    async infer(packet: ThoughtPacket, slice: BlackboardEntry[], _tools: ToolDescriptor[]): Promise<ThoughtAction[]> {
      await sleep(25);
      if (packet.contextTags.includes('quiescence_synthesis')) {
        synthesisCalls += 1;
        const hasEvidence = slice.some((e) => e.type === 'conclusion');
        return [
          {
            type: 'write_board',
            entryType: 'fact',
            content: '终局汇聚节点确认已吸收全部黑板结论。',
            tags: ['final-check'],
          },
          {
            type: 'surface',
            urgency: 'final',
            supersedesPrevious: true,
            message: hasEvidence
              ? '【静默兜底终局总结】已自动整合黑板上所有未汇报的核心结论并输出最终答复。'
              : '未找到证据',
          },
        ];
      }

      if (packet.parentId === null) {
        return [
          {
            type: 'spawn',
            focusPrompt: '末端分析任务（只写 conclusion 不调 surface）',
            contextTags: ['leaf'],
            energy: 10,
          },
        ];
      }

      // Leaf thought (E=10 -> rem=0) writes conclusion to blackboard and dies silently WITHOUT surface!
      return [
        {
          type: 'write_board',
          entryType: 'conclusion',
          content: '核心根因：energy 记账边界已全部验证通过。',
          tags: ['leaf', 'conclusion'],
        },
      ];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    enableQuiescenceGuard: true,
    quiescenceGuardEnergy: 20,
    resonanceEnergyPool: 60,
    traceFilePath: null,
    quiet: true,
  });

  engine.startIntent('验证静默兜底汇聚', 30);
  await engine.waitForQuiescence(5000);

  const events = engine.getTraceEvents();
  const guardFires = events.filter(
    (e) => e.type === 'RESONANCE_FIRE' && e.data?.ruleId === 'quiescence_synthesis'
  );
  const finalSurfaces = engine.gate
    .getPassedOutputs()
    .filter((s) => s.urgency === 'final' && s.supersedesPrevious);
  const ledger = engine.getEnergyLedger();

  return {
    name: 'Quiescence-Guard Synthesis (静默兜底防结论烂在黑板里 & 防二次循环)',
    passed:
      guardFires.length === 1 &&
      synthesisCalls === 1 &&
      finalSurfaces.length === 1 &&
      ledger.resonanceEnergyUsed === 20 &&
      engine.isQuiescent(),
    detail: `guardFires=${guardFires.length}, synthesisCalls=${synthesisCalls}, finalSurfaces=${finalSurfaces.length}, poolUsed=${ledger.resonanceEnergyUsed}`,
  };
}

async function testQueueEpochRefreshAndZombieEviction(): Promise<AssertionResult> {
  const executedPrompts: Array<{ id: string; prompt: string; baseEpoch: number; enqueuedEpoch: number }> = [];

  const provider: LLMProvider = {
    name: 'QueueEpochProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      executedPrompts.push({
        id: packet.id,
        prompt: packet.focusPrompt,
        baseEpoch: packet.baseEpoch,
        enqueuedEpoch: packet.enqueuedEpoch,
      });

      if (packet.parentId === null) {
        await sleep(20);
        return [
          { type: 'spawn', focusPrompt: 'Blocker1_占槽', contextTags: ['b1'], energy: 40 },
          { type: 'spawn', focusPrompt: 'QueuedA_滞后1E应刷新放行', contextTags: ['qa'], energy: 30 },
          { type: 'spawn', focusPrompt: 'QueuedB_滞后2E应被淘汰', contextTags: ['qb'], energy: 20 },
        ];
      }

      if (packet.focusPrompt.includes('Blocker1')) {
        await sleep(100);
        return [];
      }

      if (packet.focusPrompt.includes('QueuedA')) {
        await sleep(30);
        return [
          {
            type: 'surface',
            urgency: 'milestone',
            message: 'QueuedA 刷新 baseEpoch 后成功对外汇报，未被冤杀。',
          },
          {
            type: 'spawn',
            focusPrompt: 'Blocker2_占槽',
            contextTags: ['b2'],
            energy: 20, // Higher than QueuedB (20) + fresher baseEpoch (2 > 1) -> pops before QueuedB!
          },
        ];
      }

      if (packet.focusPrompt.includes('Blocker2')) {
        await sleep(90);
        return [];
      }

      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    maxConcurrency: 1,
    maxQueueEpochLag: 2,
    traceFilePath: null,
    quiet: true,
  });

  engine.startIntent('测试队列 Epoch 刷新与僵尸淘汰', 100);

  // While Blocker1 holds the sole concurrency slot, bump epoch 1 -> 2 (energy=5 avoids steering jump-ahead).
  await sleep(60);
  engine.injectUserInput('约束一：切到 E2', 5);

  // Wait until QueuedA has started & finished surfacing at E2 and Blocker2 is holding the slot, then bump 2 -> 3.
  await sleep(130);
  engine.injectUserInput('约束二：切到 E3', 5);

  await engine.waitForQuiescence(5000);

  const events = engine.getTraceEvents();
  const queuedARecord = executedPrompts.find((p) => p.prompt.includes('QueuedA'));
  const queuedBExecuted = executedPrompts.some((p) => p.prompt.includes('QueuedB'));
  const queuedASurfaced = engine.gate
    .getPassedOutputs()
    .some((s) => s.message.includes('QueuedA 刷新 baseEpoch'));
  const evictedEvents = events.filter(
    (e) =>
      e.type === 'THOUGHT_EVICTED_STALE' &&
      String(e.data?.focusPrompt ?? '').includes('QueuedB')
  );

  return {
    name: 'Queue Epoch Refresh & Zombie Eviction (滞后1E刷新放行 / 滞后>=2E零调用淘汰)',
    passed:
      queuedARecord?.enqueuedEpoch === 1 &&
      queuedARecord?.baseEpoch === 2 &&
      queuedASurfaced &&
      !queuedBExecuted &&
      evictedEvents.length === 1,
    detail: `queuedA(enq=${queuedARecord?.enqueuedEpoch}->base=${queuedARecord?.baseEpoch}, surfaced=${queuedASurfaced}), queuedBExecuted=${queuedBExecuted}, evicted=${evictedEvents.length}`,
  };
}

async function testImpulseIdempotentDedup(): Promise<AssertionResult> {
  const provider: LLMProvider = {
    name: 'SimpleProvider',
    async infer(): Promise<ThoughtAction[]> {
      await sleep(30);
      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    traceFilePath: null,
    quiet: true,
  });

  engine.startIntent('测试重复插话幂等去重', 100);
  const first = engine.injectUserInput('  只聚焦 src/engine.ts  ', 50);
  const energyAfterFirst = engine.getEnergyLedger().totalEnergyInjected;

  // Send duplicate with different casing & spacing immediately.
  const second = engine.injectUserInput('只聚焦   src/ENGINE.ts', 50);
  const energyAfterSecond = engine.getEnergyLedger().totalEnergyInjected;

  await engine.waitForQuiescence(3000);

  const dedupTraces = engine.getTraceEvents().filter((e) => e.type === 'IMPULSE_DEDUP');

  return {
    name: 'Idempotent Impulse Deduplication (重复插话不升 Epoch 不重复注能)',
    passed:
      first.epoch === 2 &&
      first.deduplicated === false &&
      second.epoch === 2 &&
      second.deduplicated === true &&
      energyAfterFirst === 150 &&
      energyAfterSecond === 150 &&
      dedupTraces.length === 1,
    detail: `first=(E${first.epoch},dedup=${first.deduplicated}), second=(E${second.epoch},dedup=${second.deduplicated}), energy=${energyAfterFirst}->${energyAfterSecond}, traces=${dedupTraces.length}`,
  };
}

async function testLiveDefaults(): Promise<AssertionResult> {
  const prevTimeoutEnv = process.env.LLM_TIMEOUT_MS;
  delete process.env.LLM_TIMEOUT_MS;

  const provider = new OpenAICompatProvider({ apiKey: 'dummy' });
  const defaultTimeout = provider.getTimeoutMs();

  const server = createFluxServer({
    port: 0,
    host: '127.0.0.1',
    traceFilePath: null,
    quiet: true,
  });
  const port = await server.start();

  try {
    const res = await fetch(`http://127.0.0.1:${port}/api/config`);
    const cfg = (await res.json()) as {
      liveDefaults?: {
        timeoutMs?: number;
        toolDedupTtlMs?: number;
        enableQuiescenceGuard?: boolean;
      };
    };

    const liveEngine = new FluxEngine({
      provider,
      tools: new ToolRegistry(),
      toolDedupTtlMs: 60_000,
      enableQuiescenceGuard: true,
      traceFilePath: null,
      quiet: true,
    });
    const status = liveEngine.getStatus();

    return {
      name: 'Live Production Defaults (90s 超时 / 60s 工具单飞缓存 / 静默兜底默认开启)',
      passed:
        defaultTimeout === 90_000 &&
        cfg.liveDefaults?.timeoutMs === 90_000 &&
        cfg.liveDefaults?.toolDedupTtlMs === 60_000 &&
        cfg.liveDefaults?.enableQuiescenceGuard === true &&
        status.toolDedupTtlMs === 60_000 &&
        status.enableQuiescenceGuard === true,
      detail: `providerTimeout=${defaultTimeout}ms, apiDefaults=${JSON.stringify(cfg.liveDefaults)}, engineTtl=${status.toolDedupTtlMs}ms`,
    };
  } finally {
    await server.close();
    if (prevTimeoutEnv !== undefined) {
      process.env.LLM_TIMEOUT_MS = prevTimeoutEnv;
    }
  }
}

async function main(): Promise<void> {
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log('\x1b[1m\x1b[36m  flux-mind Sprint 5 — Self-Healing, Quiescence-Guard & Queue Epoch\x1b[0m');
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m\n');

  const results: AssertionResult[] = [];
  results.push(await testBlackboardFixes());
  results.push(await testToolRunnerReentrancyAndWaiterIsolation());
  results.push(await testQuiescenceGuardSynthesis());
  results.push(await testQueueEpochRefreshAndZombieEviction());
  results.push(await testImpulseIdempotentDedup());
  results.push(await testLiveDefaults());

  console.log('\x1b[1m\x1b[36m===================== Sprint 5 Assertion Checks ====================\x1b[0m');
  let failed = 0;
  for (const item of results) {
    const badge = item.passed ? '\x1b[1m\x1b[92m[PASS]\x1b[0m' : '\x1b[1m\x1b[91m[FAIL]\x1b[0m';
    console.log(`${badge} ${item.name} — ${item.detail}`);
    if (!item.passed) failed += 1;
  }
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');

  if (failed > 0) {
    console.error(`\x1b[1m\x1b[91m${failed} Sprint 5 assertion(s) failed!\x1b[0m`);
    process.exitCode = 1;
  } else {
    console.log(`\x1b[1m\x1b[92mAll ${results.length}/${results.length} Sprint 5 assertions passed!\x1b[0m`);
  }
}

void main();
