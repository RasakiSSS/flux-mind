import fs from 'node:fs';
import path from 'node:path';
import { WebSocket } from 'ws';
import { FluxEngine } from './engine.js';
import { Sprint2ScenarioProvider } from './llm.js';
import { createProdSlowQueryResonanceRule } from './resonance.js';
import { createFluxServer } from './server.js';
import { createDefaultTools } from './tools.js';
import type {
  EngineSnapshot,
  SurfaceOutput,
  TraceEvent,
  WsServerMessage,
} from './types.js';

interface AssertionResult {
  name: string;
  passed: boolean;
  detail: string;
}

async function runStageAKernelAndResonance(): Promise<AssertionResult[]> {
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log('\x1b[1m\x1b[36m  flux-mind Sprint 2 — Stage A: Kernel Hardening & Resonance\x1b[0m');
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m\n');

  const tracePath = path.resolve(process.cwd(), 'trace-sprint2.jsonl');
  if (fs.existsSync(tracePath)) {
    fs.unlinkSync(tracePath);
  }

  const provider = new Sprint2ScenarioProvider();
  const engine = new FluxEngine({
    provider,
    tools: createDefaultTools(),
    cThink: 10,
    eMin: 10,
    maxConcurrency: 4,
    maxSliceEntries: 14,
    halfLifeMs: 30_000,
    maxPinnedImpulses: 5,
    maxSessionEnergy: 230,
    resonanceEnergyPool: 80,
    resonanceRules: [createProdSlowQueryResonanceRule({ triggerEnergy: 30 })],
    toolDedupTtlMs: 5000,
    dedupWindowMs: 8000,
    traceFilePath: tracePath,
    onSurface(output) {
      console.log(
        `\n\x1b[1m\x1b[92m>>> [SURFACE ${output.id} | E${output.epoch} | ${output.urgency}${output.upgradedFrom ? ` upgraded:${output.upgradedFrom}` : ''} | ${output.thoughtId}]\x1b[0m\n` +
          `\x1b[92m${output.message}\x1b[0m\n`
      );
    },
  });

  // 1) Start root intent (energy=100, totalInjected=100/230).
  const rootIntentId = engine.startIntent('排查订单接口变慢并评估索引修复方案', 100);

  // 2) First mid-flight interruption at 260ms: epoch 1 -> 2 (totalInjected=150/230).
  const t1 = setTimeout(() => {
    engine.injectUserInput('别查测试库了，只看生产库！', 50);
  }, 260);

  // 3) Second consecutive interruption at 320ms: epoch 2 -> 3 (totalInjected=200/230).
  const t2 = setTimeout(() => {
    engine.injectUserInput('确认缺索引后严禁直接改库，只输出 Online DDL 与回滚预案！', 50);
  }, 320);

  // Wait for resonance (uses 30 -> totalInjected=230/230) & convergence to finish first.
  await engine.waitForQuiescence(10_000);
  clearTimeout(t1);
  clearTimeout(t2);

  // 4) Trigger extra impulse after session budget reached 230/230 -> must hit SESSION_BUDGET_CAPPED while still writing blackboard!
  const beforeCapLedger = engine.getEnergyLedger();
  const { epoch: epochAfterCap } = engine.injectUserInput('顺便把去年归档表也全扫描一遍', 50);
  await engine.waitForQuiescence(5_000);

  const events = engine.getTraceEvents();
  const results: AssertionResult[] = [];

  // A1: pending_tool written & automatically superseded upon tool completion.
  const pendingWrites = events.filter(
    (e) => e.type === 'BOARD_WRITE' && e.data?.entryType === 'pending_tool'
  );
  const allPendingSuperseded =
    pendingWrites.length > 0 &&
    pendingWrites.every((ev) => {
      const id = String(ev.data?.entryId ?? '');
      return id.length > 0 && engine.blackboard.isSuperseded(id);
    });
  const activePendingRemaining = engine.blackboard
    .getActiveEntries()
    .filter((e) => e.type === 'pending_tool').length;
  results.push({
    name: 'Pending Tool Transparency & Auto-Supersede (在途工具透明化与自动废止)',
    passed:
      allPendingSuperseded &&
      activePendingRemaining === 0 &&
      provider.observations.pendingToolSeenByProdLogRelay,
    detail: `pendingWritten=${pendingWrites.length}, allSuperseded=${allPendingSuperseded}, activePending=${activePendingRemaining}, siblingSawPending=${provider.observations.pendingToolSeenByProdLogRelay}`,
  });

  // A2: Single-flight TOOL_DEDUP intercepted duplicate calls.
  const dedupEvents = events.filter((e) => e.type === 'TOOL_DEDUP');
  const status = engine.getStatus();
  results.push({
    name: 'ToolRunner Single-Flight Deduplication (工具单飞/幂等去重)',
    passed: dedupEvents.length >= 2 && status.totalToolsDeduped >= 2,
    detail: `dedupEvents=${dedupEvents.length}, actualExecutions=${status.totalToolsExecuted}, dedupCount=${status.totalToolsDeduped}`,
  });

  // A3: Multiple consecutive user impulses (epoch 1 -> 2 -> 3) retained simultaneously & merged via steering_summary.
  const steeringSummaries = engine.blackboard
    .getActiveEntries()
    .filter((e) => e.type === 'steering_summary');
  const sliceAfterAll = engine.blackboard.getSlice(rootIntentId, ['prod'], 10);
  results.push({
    name: 'Multi-Impulse Preservation & Steering Summary (连续插话不丢约束)',
    passed:
      provider.observations.multiImpulsePinnedCount >= 2 &&
      provider.observations.resonanceSawAllConstraints &&
      steeringSummaries.length >= 1 &&
      sliceAfterAll[0]?.type === 'root_intent' &&
      sliceAfterAll.some((e) => e.type === 'steering_summary') &&
      sliceAfterAll.some((e) => e.type === 'user_impulse' && e.epoch === epochAfterCap),
    detail: `maxPinnedImpulses=${provider.observations.multiImpulsePinnedCount}, resonanceSawBoth=${provider.observations.resonanceSawAllConstraints}, steeringSummaries=${steeringSummaries.length}`,
  });

  // A4: Greedy floor-preserving reallocation (E_rem=25 with [10,10,10] keeps 2, drops 1).
  const greedySpawns = events.filter(
    (e) =>
      e.type === 'THOUGHT_SPAWN' &&
      e.data?.reallocated === true &&
      String(e.data?.focusPrompt ?? '').includes('贪心保活')
  );
  const greedyDrops = events.filter(
    (e) => e.type === 'ENERGY_DROP' && e.data?.reason === 'greedy_reallocation_drop'
  );
  results.push({
    name: 'Greedy Floor-Preserving Reallocation (贪心保底防全军覆没)',
    passed: greedySpawns.length === 2 && greedyDrops.length >= 1,
    detail: `E_rem=25 req=[10,10,10] -> survived=${greedySpawns.length}, dropped=${greedyDrops.length}`,
  });

  // A5: Session energy budget cap (SESSION_BUDGET_CAPPED refuses extra energy while allowing board write).
  const capEvents = events.filter(
    (e) => e.type === 'SESSION_BUDGET_CAPPED' && e.data?.rejected === true
  );
  const afterCapLedger = engine.getEnergyLedger();
  const capImpulseWritten = engine.blackboard
    .getAllEntries()
    .some((e) => e.type === 'user_impulse' && e.content.includes('去年归档表'));
  results.push({
    name: 'Session Energy Budget Cap (会话总预算封顶拦截)',
    passed:
      capEvents.length >= 1 &&
      beforeCapLedger.totalEnergyInjected === 230 &&
      afterCapLedger.totalEnergyInjected === 230 &&
      capImpulseWritten &&
      epochAfterCap === 4,
    detail: `used=${afterCapLedger.totalEnergyInjected}/${afterCapLedger.maxSessionEnergy}, capEvents=${capEvents.length}, boardStillUpdated=${capImpulseWritten}`,
  });

  // A6: Write-tool Epoch Safety Guardrail (TOOL_BLOCKED_STALE_WRITE -> latest-epoch review thought).
  const blockedWriteEvents = events.filter((e) => e.type === 'TOOL_BLOCKED_STALE_WRITE');
  const ddlActuallyExecuted = events.some(
    (e) => e.type === 'TOOL_DISPATCH' && e.data?.toolName === 'apply_index_ddl'
  );
  results.push({
    name: 'Write-Tool Epoch Guardrail (过时写工具拦截并降级复核)',
    passed:
      blockedWriteEvents.length >= 1 &&
      !ddlActuallyExecuted &&
      provider.observations.writeReviewAbortedDdl,
    detail: `blockedStaleWrites=${blockedWriteEvents.length}, ddlExecuted=${ddlActuallyExecuted}, reviewAborted=${provider.observations.writeReviewAbortedDdl}`,
  });

  // A7: Associative Resonance auto-awakening (RESONANCE_FIRE).
  const resonanceEvents = events.filter((e) => e.type === 'RESONANCE_FIRE');
  results.push({
    name: 'Associative Resonance Awakening (黑板联想自动唤醒汇聚)',
    passed: resonanceEvents.length === 1 && afterCapLedger.resonanceEnergyUsed === 30,
    detail: `resonanceFires=${resonanceEvents.length}, poolUsed=${afterCapLedger.resonanceEnergyUsed}, poolRem=${afterCapLedger.resonanceEnergyPool}`,
  });

  // A8: Wall-clock exponential half-life salience decay + SurfaceGate final upgrade breakthrough.
  const sampleFact = engine.blackboard
    .getAllEntries()
    .find((e) => e.type === 'fact' && e.salience > 0.5);
  let halfLifeAccurate = false;
  if (sampleFact) {
    const salAtHalf = engine.blackboard.getEffectiveSalience(
      sampleFact,
      sampleFact.timestamp + 30_000
    );
    const salAtFull = engine.blackboard.getEffectiveSalience(
      sampleFact,
      sampleFact.timestamp + 60_000
    );
    const rootEntry = engine.blackboard.getEntry(rootIntentId);
    const rootAtHour = rootEntry
      ? engine.blackboard.getEffectiveSalience(rootEntry, rootEntry.timestamp + 3_600_000)
      : 0;
    halfLifeAccurate =
      Math.abs(salAtHalf - sampleFact.salience * 0.5) < 0.002 &&
      Math.abs(salAtFull - sampleFact.salience * 0.25) < 0.002 &&
      rootAtHour === 1.0;
  }

  const passedSurfaces = engine.gate.getPassedOutputs();
  const upgradedFinalSurface = passedSurfaces.find(
    (s) => s.urgency === 'final' && s.supersedesPrevious && Boolean(s.upgradedFrom)
  );
  results.push({
    name: 'Wall-Clock Half-Life Decay & Final Surface Upgrade (半衰期衰减与增量放行)',
    passed: halfLifeAccurate && Boolean(upgradedFinalSurface),
    detail: `halfLifeAccurate=${halfLifeAccurate}, passedSurfaces=${passedSurfaces.length}, finalUpgradedFrom=${upgradedFinalSurface?.upgradedFrom ?? 'none'} (${upgradedFinalSurface?.breakoutReason ?? 'n/a'})`,
  });

  return results;
}

async function runStageBWebSocketServer(): Promise<AssertionResult[]> {
  console.log('\n\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log('\x1b[1m\x1b[36m  flux-mind Sprint 2 — Stage B: Full-Duplex WebSocket Server Test\x1b[0m');
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m\n');

  const server = createFluxServer({
    port: 0,
    host: '127.0.0.1',
    traceFilePath: null,
    quiet: true,
  });

  const port = await server.start();
  const results: AssertionResult[] = [];

  try {
    // 1) Verify GET /health endpoint.
    const healthRes = await fetch(`http://127.0.0.1:${port}/health`);
    const healthJson = (await healthRes.json()) as {
      status?: string;
      service?: string;
      wsPath?: string;
    };
    results.push({
      name: 'HTTP Health Check (GET /health)',
      passed: healthRes.status === 200 && healthJson.status === 'ok' && healthJson.wsPath === '/ws',
      detail: `HTTP ${healthRes.status} on port ${port}, status=${healthJson.status}`,
    });

    // 2) Connect real WebSocket client & run full-duplex start + mid-flight impulse + snapshot.
    const receivedTraces: TraceEvent[] = [];
    const receivedSurfaces: SurfaceOutput[] = [];
    const receivedSnapshots: EngineSnapshot[] = [];
    const receivedErrors: string[] = [];

    await new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
      let impulseTimer: NodeJS.Timeout | undefined;
      let snapshotTimer: NodeJS.Timeout | undefined;
      const safetyTimer = setTimeout(() => {
        ws.terminate();
        reject(new Error('WebSocket integration test timed out after 10s'));
      }, 10_000);

      const cleanup = () => {
        if (impulseTimer) clearTimeout(impulseTimer);
        if (snapshotTimer) clearTimeout(snapshotTimer);
        clearTimeout(safetyTimer);
      };

      ws.on('error', (err) => {
        cleanup();
        reject(err);
      });

      ws.on('open', () => {
        console.log(`[WS Client] Connected to ws://127.0.0.1:${port}/ws`);
        ws.send(
          JSON.stringify({
            type: 'start',
            prompt: '排查订单接口突然变慢',
            mode: 'mock',
            energy: 100,
          })
        );

        impulseTimer = setTimeout(() => {
          console.log('[WS Client] Sending mid-flight impulse: "别查测试库了，只看生产库！"');
          ws.send(JSON.stringify({ type: 'impulse', text: '别查测试库了，只看生产库！' }));
        }, 350);

        snapshotTimer = setTimeout(() => {
          ws.send(JSON.stringify({ type: 'snapshot' }));
        }, 480);
      });

      ws.on('message', (raw) => {
        const msg = JSON.parse(raw.toString('utf8')) as WsServerMessage;
        if (msg.type === 'trace') {
          receivedTraces.push(msg.event);
          if (msg.event.type === 'ENGINE_QUIESCENT') {
            console.log(
              `[WS Client] Received ENGINE_QUIESCENT (traces=${receivedTraces.length}, surfaces=${receivedSurfaces.length}, snapshots=${receivedSnapshots.length})`
            );
            cleanup();
            ws.close();
          }
        } else if (msg.type === 'surface') {
          receivedSurfaces.push(msg.output);
          console.log(
            `[WS Client] Received live surface ${msg.output.id} (E${msg.output.epoch}): ${msg.output.message.slice(0, 64)}...`
          );
        } else if (msg.type === 'state_snapshot') {
          receivedSnapshots.push(msg.snapshot);
        } else if (msg.type === 'error') {
          receivedErrors.push(msg.message);
        }
      });

      ws.on('close', () => {
        cleanup();
        resolve();
      });
    });

    const hasEpochBump = receivedTraces.some((e) => e.type === 'EPOCH_BUMP' && e.epoch === 2);
    const hasStaleBlocked = receivedTraces.some(
      (e) => e.type === 'SURFACE_BLOCKED' && e.data?.reason === 'stale_epoch'
    );
    const hasQuiescent = receivedTraces.some((e) => e.type === 'ENGINE_QUIESCENT');
    const hasValidSurface = receivedSurfaces.some(
      (s) => s.epoch === 2 && s.message.includes('生产库') && s.message.includes('缺失复合索引')
    );
    const latestSnapshot = receivedSnapshots[receivedSnapshots.length - 1];
    const hasValidSnapshot =
      Boolean(latestSnapshot) &&
      latestSnapshot!.epoch === 2 &&
      latestSnapshot!.blackboard.activeEntries.length > 0 &&
      latestSnapshot!.energyLedger.totalEnergyInjected > 0;

    results.push({
      name: 'Full-Duplex WebSocket Streaming (start + 中途 impulse + 实时推送)',
      passed:
        receivedErrors.length === 0 &&
        hasEpochBump &&
        hasStaleBlocked &&
        hasQuiescent &&
        hasValidSurface &&
        hasValidSnapshot,
      detail: `traces=${receivedTraces.length}, surfaces=${receivedSurfaces.length}, snapshots=${receivedSnapshots.length}, errors=${receivedErrors.length}`,
    });
  } finally {
    await server.close();
    console.log('[WS Server] Gracefully closed.');
  }

  return results;
}

async function main(): Promise<void> {
  const stageAResults = await runStageAKernelAndResonance();
  const stageBResults = await runStageBWebSocketServer();
  const all = [...stageAResults, ...stageBResults];

  console.log('\n\x1b[1m\x1b[36m===================== Sprint 2 Assertion Checks ====================\x1b[0m');
  let failed = 0;
  for (const item of all) {
    const badge = item.passed ? '\x1b[1m\x1b[92m[PASS]\x1b[0m' : '\x1b[1m\x1b[91m[FAIL]\x1b[0m';
    console.log(`${badge} ${item.name} — ${item.detail}`);
    if (!item.passed) failed += 1;
  }

  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  if (failed > 0) {
    console.error(`\x1b[1m\x1b[91m${failed} Sprint 2 assertion(s) failed!\x1b[0m`);
    process.exitCode = 1;
  } else {
    console.log(`\x1b[1m\x1b[92mAll ${all.length}/${all.length} Sprint 2 assertions passed!\x1b[0m`);
  }
}

void main();
