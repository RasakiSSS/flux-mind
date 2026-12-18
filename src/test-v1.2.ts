import { WebSocket } from 'ws';
import { Blackboard } from './blackboard.js';
import { FluxEngine } from './engine.js';
import { OpenAICompatProvider } from './llm.js';
import { createFluxServer } from './server.js';
import { ToolRegistry } from './tools.js';
import type {
  BlackboardEntry,
  LLMProvider,
  SurfaceOutput,
  ThoughtAction,
  ThoughtPacket,
  WsServerMessage,
} from './types.js';

interface AssertionResult {
  name: string;
  passed: boolean;
  detail: string;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

// ============================================================================
// 1. plan_anchor Non-Decaying Blueprint, Auto-Supersede & Stale Protection
// ============================================================================
async function testPlanAnchorPrimitive(): Promise<AssertionResult> {
  // 1a) Blackboard unit check: immune to 100 half-lives + pinned + auto-supersede older plan_anchor
  const bb = new Blackboard({ halfLifeMs: 1000, maxPinnedImpulses: 5 });
  const t0 = 1_000_000;
  bb.write({ id: 'root_p', type: 'root_intent', content: '执行18步长任务', createdBy: 'user', timestamp: t0 });
  const plan1 = bb.write({
    id: 'plan_v1',
    type: 'plan_anchor',
    content: '蓝图 v1：共18步，进度 1/18',
    tags: ['plan'],
    createdBy: 'T1',
    timestamp: t0 + 10,
  });
  const plan2 = bb.write({
    id: 'plan_v2',
    type: 'plan_anchor',
    content: '蓝图 v2：共18步，进度 6/18，统一第三人称',
    tags: ['plan'],
    createdBy: 'T6',
    timestamp: t0 + 20,
  });

  // Flood 20 fresh facts 100 half-lives later (t0 + 100_000ms)
  const tLate = t0 + 100_000;
  for (let i = 1; i <= 20; i += 1) {
    bb.write({
      id: `noise_${i}`,
      type: 'fact',
      content: `新鲜局部记录 #${i}`,
      tags: ['noise', 'plan'],
      salience: 0.99,
      createdBy: 'T_noise',
      timestamp: tLate - 20 + i,
    });
  }

  const slice = bb.getSlice('root_p', ['noise'], 8, tLate);
  const pinnedPlan = slice.find((e) => e.id === plan2.id);
  const plan1Superseded = bb.isSuperseded(plan1.id);
  const plan2ImmuneSalience = (pinnedPlan?.salience ?? 0) >= 0.96;

  // 1b) Stale thought cannot write or supersede plan_anchor
  let activePlanId = '';
  const provider: LLMProvider = {
    name: 'PlanAnchorStaleTestProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('验证蓝图保护')) {
        return [
          {
            type: 'write_board',
            entryType: 'plan_anchor',
            content: 'E1 初始蓝图',
            tags: ['plan'],
          },
          {
            type: 'spawn',
            focusPrompt: '慢分支试图篡改蓝图',
            contextTags: ['slow'],
            energy: 25,
          },
        ];
      }
      if (packet.focusPrompt.includes('慢分支试图篡改蓝图')) {
        await sleep(80);
        return [
          {
            type: 'write_board',
            entryType: 'plan_anchor',
            content: '旧时空伪造蓝图（应被拦截）',
            tags: ['plan'],
          },
          {
            type: 'write_board',
            entryType: 'fact',
            content: '旧事实但试图废止 E2 蓝图',
            tags: ['fact'],
            supersedes: [activePlanId],
          },
        ];
      }
      if (packet.focusPrompt.includes('升级蓝图')) {
        return [
          {
            type: 'write_board',
            entryType: 'plan_anchor',
            content: 'E2 最新主蓝图',
            tags: ['plan'],
          },
        ];
      }
      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    traceFilePath: null,
    quiet: true,
  });
  engine.startIntent('验证蓝图保护', 100);
  await sleep(25);
  engine.injectUserInput('升级蓝图到 E2', 60);
  await sleep(20);
  activePlanId =
    engine.blackboard.getActiveEntries().find((e) => e.type === 'plan_anchor' && e.epoch === 2)?.id ?? '';
  await engine.waitForQuiescence(3000);

  const stalePlanBlocked = engine
    .getTraceEvents()
    .some((e) => e.type === 'BOARD_BLOCKED_STALE_CONTROL' && e.data?.entryType === 'plan_anchor');
  const e2PlanStillActive = Boolean(activePlanId) && !engine.blackboard.isSuperseded(activePlanId);

  const passed =
    plan1Superseded &&
    Boolean(pinnedPlan) &&
    plan2ImmuneSalience &&
    stalePlanBlocked &&
    e2PlanStillActive;

  return {
    name: 'plan_anchor Non-Decaying Blueprint, Auto-Supersede & Stale Protection',
    passed,
    detail: `v1Sup=${plan1Superseded}, pinnedSal=${pinnedPlan?.salience ?? 0}, staleBlocked=${stalePlanBlocked}, e2Active=${e2PlanStillActive}`,
  };
}

// ============================================================================
// 2. Serial Relay Energy Pass-Through (20 Hops Zero Evaporation) vs Parallel Fork
// ============================================================================
async function testSerialRelayPassThroughAndForkIsolation(): Promise<AssertionResult> {
  // 2a) 20-hop serial chain with E=200 where LLM lazily requests energy=40 on every hop -> completes all 20 hops!
  let serialHops = 0;
  const serialProvider: LLMProvider = {
    name: 'Serial20HopProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      serialHops += 1;
      const step = serialHops;
      if (step >= 20) {
        return [
          {
            type: 'surface',
            message: `第 ${step} 步完成，全任务收官。`,
            urgency: 'final',
          },
        ];
      }
      return [
        {
          type: 'surface',
          message: `已完成第 ${step} 步（剩余能量 ${packet.energy - 10}）。`,
          urgency: 'milestone',
        },
        {
          type: 'spawn',
          focusPrompt: `推进长任务第 ${step + 1} 步（唯一串行接力）`,
          contextTags: [`step_${step + 1}`],
          // Deliberately request an arbitrary smaller number (40) to verify pass-through prevents evaporation!
          energy: Math.min(40, Math.max(10, packet.energy - 10)),
        },
      ];
    },
  };

  const serialEngine = new FluxEngine({
    provider: serialProvider,
    tools: new ToolRegistry(),
    maxSessionEnergy: 500,
    preserveSerialRelayEnergy: true,
    traceFilePath: null,
    quiet: true,
  });
  serialEngine.startIntent('20步串行长任务测试', 200);
  await serialEngine.waitForQuiescence(5000);

  const passThroughCount = serialEngine
    .getTraceEvents()
    .filter((e) => e.type === 'THOUGHT_SPAWN' && e.data?.passedThrough === true).length;

  // 2b) Parallel 2-branch fork still respects explicit request amounts (NO artificial inflation!)
  const forkAllocated: number[] = [];
  const forkProvider: LLMProvider = {
    name: 'ParallelForkCheckProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('并行分叉不透传')) {
        return [
          { type: 'spawn', focusPrompt: '分支甲', contextTags: ['a'], energy: 20 },
          { type: 'spawn', focusPrompt: '分支乙', contextTags: ['b'], energy: 25 },
        ];
      }
      forkAllocated.push(packet.energy);
      return [];
    },
  };

  const forkEngine = new FluxEngine({
    provider: forkProvider,
    tools: new ToolRegistry(),
    preserveSerialRelayEnergy: true,
    traceFilePath: null,
    quiet: true,
  });
  forkEngine.startIntent('并行分叉不透传', 100);
  await forkEngine.waitForQuiescence(3000);

  const forkExact =
    forkAllocated.length === 2 &&
    forkAllocated.includes(20) &&
    forkAllocated.includes(25);

  const passed = serialHops === 20 && passThroughCount >= 10 && forkExact;

  return {
    name: 'Serial Relay Energy Pass-Through (20 跳零蒸发) vs Parallel Fork Isolation',
    passed,
    detail: `serialHops=${serialHops}/20, passThroughSpawns=${passThroughCount}, forkEnergies=${JSON.stringify(forkAllocated)}`,
  };
}

// ============================================================================
// 3. Mid-Chain Timeout Error Notice (Fixes Session #1 E1 Silent T2 Timeout)
// ============================================================================
async function testMidChainTimeoutErrorNotice(): Promise<AssertionResult> {
  const surfaces: SurfaceOutput[] = [];

  const provider: LLMProvider = {
    name: 'MidChainTimeoutProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('首章成功次章超时')) {
        return [
          {
            type: 'surface',
            message: '## 第一章 成功交付给用户',
            urgency: 'stream_chunk',
          },
          {
            type: 'spawn',
            focusPrompt: '第二章接力分支（将超时失败）',
            contextTags: ['chapter_2'],
            energy: 40,
          },
        ];
      }
      if (packet.focusPrompt.includes('第二章接力分支')) {
        throw new Error('LLM request timed out after 90000ms');
      }
      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    enableQuiescenceGuard: true,
    traceFilePath: null,
    quiet: true,
    onSurface(output) {
      surfaces.push(output);
    },
  });

  engine.startIntent('首章成功次章超时', 100);
  await engine.waitForQuiescence(3000);

  const chapter1Sent = surfaces.some((s) => s.message.includes('第一章 成功交付'));
  const midChainErrorNotice = surfaces.find(
    (s) => s.thoughtId === 'engine:quiescence_guard' && s.message.includes('T2') && s.message.includes('继续')
  );
  // Ensure engine error notice did NOT pollute surface_log slots
  const surfaceLogCount = engine.blackboard
    .getActiveEntries()
    .filter((e) => e.type === 'surface_log').length;

  const passed = chapter1Sent && Boolean(midChainErrorNotice) && surfaceLogCount === 1;

  return {
    name: 'Mid-Chain Timeout Error Notice (首章已发、次章超时仍主动报信且不污染 surface_log)',
    passed,
    detail: `chapter1=${chapter1Sent}, errorNotice=${Boolean(midChainErrorNotice)}, surfaceLogs=${surfaceLogCount}`,
  };
}

// ============================================================================
// 4. Energy-Depletion Checkpoint Notice (Zero False Positives on Final)
// ============================================================================
async function testEnergyCheckpointNotice(): Promise<AssertionResult> {
  // 4a) Multi-step task with plan_anchor runs out of energy at step 2 (non-final) -> emits checkpoint notice!
  const pausedSurfaces: SurfaceOutput[] = [];
  const pausedProvider: LLMProvider = {
    name: 'EnergyPausedProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('能量耗尽检查点测试')) {
        return [
          {
            type: 'write_board',
            entryType: 'plan_anchor',
            content: '10步长任务蓝图：当前 1/10',
            tags: ['plan'],
          },
          {
            type: 'surface',
            message: '已完成第 1 步。',
            urgency: 'milestone',
          },
          {
            type: 'spawn',
            focusPrompt: '继续第 2 步',
            contextTags: ['step_2'],
            energy: 10,
          },
        ];
      }
      return [
        {
          type: 'write_board',
          entryType: 'plan_anchor',
          content: '10步长任务蓝图：当前 2/10',
          tags: ['plan'],
        },
        {
          type: 'surface',
          message: '已完成第 2 步。',
          urgency: 'milestone',
        },
      ];
    },
  };

  const pausedEngine = new FluxEngine({
    provider: pausedProvider,
    tools: new ToolRegistry(),
    enableQuiescenceGuard: true,
    traceFilePath: null,
    quiet: true,
    onSurface(output) {
      pausedSurfaces.push(output);
    },
  });
  pausedEngine.startIntent('能量耗尽检查点测试', 20);
  await pausedEngine.waitForQuiescence(3000);

  const checkpointNotice = pausedSurfaces.find(
    (s) => s.thoughtId === 'engine:energy_checkpoint' && s.message.includes('继续')
  );
  const pausedSurfaceLogs = pausedEngine.blackboard
    .getActiveEntries()
    .filter((e) => e.type === 'surface_log').length;

  // 4b) Completed task ending with urgency='final' and E_rem=0 -> ZERO checkpoint notice!
  const finalSurfaces: SurfaceOutput[] = [];
  const finalProvider: LLMProvider = {
    name: 'FinalCompleteProvider',
    async infer(): Promise<ThoughtAction[]> {
      return [
        {
          type: 'write_board',
          entryType: 'plan_anchor',
          content: '1步任务蓝图：已完成 1/1',
          tags: ['plan'],
        },
        {
          type: 'surface',
          message: '全部任务已完成！',
          urgency: 'final',
        },
      ];
    },
  };

  const finalEngine = new FluxEngine({
    provider: finalProvider,
    tools: new ToolRegistry(),
    enableQuiescenceGuard: true,
    traceFilePath: null,
    quiet: true,
    onSurface(output) {
      finalSurfaces.push(output);
    },
  });
  finalEngine.startIntent('单步正常收官任务', 10);
  await finalEngine.waitForQuiescence(3000);

  const noFalsePositive = !finalSurfaces.some((s) => s.thoughtId === 'engine:energy_checkpoint');

  const passed =
    Boolean(checkpointNotice) &&
    pausedSurfaceLogs === 2 &&
    noFalsePositive &&
    finalSurfaces.length === 1;

  return {
    name: 'Energy-Depletion Checkpoint Notice (未完耗尽主动提醒 / final 收官零误报)',
    passed,
    detail: `checkpointEmitted=${Boolean(checkpointNotice)}, pausedSurfaceLogs=${pausedSurfaceLogs}, noFinalFalsePositive=${noFalsePositive}`,
  };
}

// ============================================================================
// 5. Configurable WS Energy Budget (200) via Server
// ============================================================================
async function testConfigurableWsEnergyBudget(): Promise<AssertionResult> {
  const server = createFluxServer({
    port: 0,
    host: '127.0.0.1',
    traceFilePath: null,
    quiet: true,
  });
  const port = await server.start();

  try {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
    let initialInjected = 0;

    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('WS energy budget test timeout')), 6000);
      ws.on('open', () => {
        ws.send(
          JSON.stringify({
            type: 'start',
            prompt: '排查订单接口突然变慢',
            mode: 'mock',
            scenario: 's1',
            energy: 200,
            timeScale: 0.5,
          })
        );
      });
      ws.on('message', (raw) => {
        const msg = JSON.parse(raw.toString('utf8')) as WsServerMessage;
        if (msg.type === 'state_snapshot' && msg.snapshot.energyLedger.totalEnergyInjected >= 200) {
          initialInjected = msg.snapshot.energyLedger.totalEnergyInjected;
        }
        if (msg.type === 'trace' && msg.event.type === 'ENGINE_QUIESCENT') {
          initialInjected = Number(msg.event.data?.totalEnergyInjected ?? initialInjected);
          clearTimeout(timer);
          ws.close();
          resolve();
        }
      });
      ws.on('error', (err) => {
        clearTimeout(timer);
        reject(err);
      });
    });

    return {
      name: 'Configurable WS Energy Budget (支持 200/300 长任务预算注入)',
      passed: initialInjected === 200,
      detail: `totalEnergyInjected=${initialInjected} (expected 200)`,
    };
  } finally {
    await server.close();
  }
}

// ============================================================================
// 6. OpenAICompatProvider Prompt Contract (plan_anchor + Anti-Self-Asking)
// ============================================================================
function testLongHorizonPromptContract(): AssertionResult {
  const provider = new OpenAICompatProvider({ apiKey: 'dummy' });
  const sysPrompt = provider.previewSystemPrompt([]);
  const hasPlanAnchor = sysPrompt.includes('entryType="plan_anchor"') && sysPrompt.includes('plan_anchor|fact');
  const hasAntiSelfAsk = sysPrompt.includes('禁止反问用户“要不要继续”');
  const hasSerialFullPass = sysPrompt.includes('直接把全部 E_rem 分配给该子节点');

  return {
    name: 'Long-Horizon Prompt Contract (plan_anchor 蓝图 / 禁止自问自答 / 串行全额透传)',
    passed: hasPlanAnchor && hasAntiSelfAsk && hasSerialFullPass,
    detail: `planAnchor=${hasPlanAnchor}, antiSelfAsk=${hasAntiSelfAsk}, serialFullPass=${hasSerialFullPass}`,
  };
}

async function main(): Promise<void> {
  console.log('====================================================================');
  console.log('  flux-mind v1.2.0 — Long-Horizon Agent Runtime Primitives Suite');
  console.log('====================================================================');

  const results: AssertionResult[] = [];
  results.push(await testPlanAnchorPrimitive());
  results.push(await testSerialRelayPassThroughAndForkIsolation());
  results.push(await testMidChainTimeoutErrorNotice());
  results.push(await testEnergyCheckpointNotice());
  results.push(await testConfigurableWsEnergyBudget());
  results.push(testLongHorizonPromptContract());

  console.log('\n====================== v1.2.0 Assertion Checks =====================');
  let passedCount = 0;
  for (const r of results) {
    if (r.passed) passedCount += 1;
    console.log(`[${r.passed ? 'PASS' : 'FAIL'}] ${r.name} — ${r.detail}`);
  }
  console.log('====================================================================');

  if (passedCount !== results.length) {
    console.error(`v1.2.0 verification FAILED: ${passedCount}/${results.length} passed.`);
    process.exitCode = 1;
    return;
  }

  console.log(`All ${passedCount}/${results.length} v1.2.0 assertions passed!`);
}

main().catch((err) => {
  console.error('Fatal error in test-v1.2:', err);
  process.exitCode = 1;
});
