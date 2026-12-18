import fs from 'node:fs';
import path from 'node:path';
import { FluxEngine } from './engine.js';
import { MockScenarioProvider } from './llm.js';
import { createDefaultTools } from './tools.js';
import type { TraceEvent } from './types.js';

interface AssertionResult {
  name: string;
  passed: boolean;
  detail: string;
}

async function main(): Promise<void> {
  const tracePath = path.resolve(process.cwd(), 'trace.jsonl');
  if (fs.existsSync(tracePath)) {
    fs.unlinkSync(tracePath);
  }

  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log('\x1b[1m\x1b[36m  flux-mind Phase 1 Kernel — End-to-End Deterministic Mock Demo\x1b[0m');
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m\n');

  const engine = new FluxEngine({
    provider: new MockScenarioProvider(),
    tools: createDefaultTools(),
    cThink: 10,
    eMin: 10,
    maxConcurrency: 4,
    maxSliceEntries: 12,
    halfLifeMs: 30_000,
    defaultImpulseEnergy: 60,
    dedupWindowMs: 8000,
    traceFilePath: tracePath,
    onSurface(output) {
      console.log(
        `\n\x1b[1m\x1b[92m>>> [USER SURFACE ${output.id} | epoch=${output.epoch} | from=${output.thoughtId}]\x1b[0m\n` +
          `\x1b[92m${output.message}\x1b[0m\n`
      );
    },
  });

  // 1) Launch initial task with energy=100.
  const rootIntentId = engine.startIntent('排查订单接口突然变慢', 100);

  // 2) Inject mid-flight user interruption at 350ms without aborting running thoughts.
  const interruptTimer = setTimeout(() => {
    engine.injectUserInput('别查测试库了，只看生产库！', 60);
  }, 350);

  // 3) Wait until the entire network reaches quiescence.
  await engine.waitForQuiescence(10_000);
  clearTimeout(interruptTimer);

  const events = engine.getTraceEvents();
  const status = engine.getStatus();
  const passedOutputs = engine.gate.getPassedOutputs();
  const blockedRecords = engine.gate.getBlockedRecords();
  const activeEntries = engine.blackboard.getActiveEntries();
  const supersededIds = engine.blackboard.getSupersededIds();

  console.log('\n\x1b[1m\x1b[36m--------------------------- Result Summary -------------------------\x1b[0m');
  console.log(`Final Epoch           : ${status.epoch}`);
  console.log(`Thoughts Executed     : ${status.totalThoughtsExecuted}`);
  console.log(`Tools Executed        : ${status.totalToolsExecuted}`);
  console.log(`Blackboard Entries    : ${engine.blackboard.getAllEntries().length} total (${activeEntries.length} active, ${supersededIds.length} superseded)`);
  console.log(`Surface Passed        : ${passedOutputs.length}`);
  console.log(`Surface Blocked       : ${blockedRecords.length}`);
  console.log(`Trace File            : ${tracePath} (${events.length} events)`);

  if (blockedRecords.length > 0) {
    console.log('\nIntercepted Surface Attempts:');
    for (const rec of blockedRecords) {
      console.log(`  - [${rec.reason}] ${rec.thoughtId} (baseE=${rec.baseEpoch}, curE=${rec.currentEpoch}): ${rec.message.slice(0, 72)}...`);
    }
  }

  // Run strict architectural assertions.
  const assertions = verifyAssertions(engine, rootIntentId, events, tracePath);

  console.log('\n\x1b[1m\x1b[36m------------------------- Assertion Checks -------------------------\x1b[0m');
  let failedCount = 0;
  for (const item of assertions) {
    const badge = item.passed ? '\x1b[1m\x1b[92m[PASS]\x1b[0m' : '\x1b[1m\x1b[91m[FAIL]\x1b[0m';
    console.log(`${badge} ${item.name} — ${item.detail}`);
    if (!item.passed) failedCount += 1;
  }

  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  if (failedCount > 0) {
    console.error(`\x1b[1m\x1b[91m${failedCount} assertion(s) failed!\x1b[0m`);
    process.exitCode = 1;
  } else {
    console.log(`\x1b[1m\x1b[92mAll ${assertions.length}/${assertions.length} architectural assertions passed!\x1b[0m`);
  }
}

function verifyAssertions(
  engine: FluxEngine,
  rootIntentId: string,
  events: TraceEvent[],
  tracePath: string
): AssertionResult[] {
  const results: AssertionResult[] = [];

  // 1. One-shot thought / async tool relay: parent dies before tool finishes.
  const dieByThought = new Map<string, number>();
  for (const ev of events) {
    if (ev.type === 'THOUGHT_DIE' && ev.thoughtId) {
      dieByThought.set(ev.thoughtId, ev.timestamp);
    }
  }
  const toolDoneEvents = events.filter((e) => e.type === 'TOOL_DONE');
  const allParentsDiedBeforeToolDone =
    toolDoneEvents.length > 0 &&
    toolDoneEvents.every((ev) => {
      const originId = typeof ev.data?.originThoughtId === 'string' ? ev.data.originThoughtId : '';
      const parentDieTs = dieByThought.get(originId);
      return parentDieTs !== undefined && parentDieTs <= ev.timestamp;
    });
  results.push({
    name: 'One-Shot Thought & Async Tool Relay (父死子不死)',
    passed: allParentsDiedBeforeToolDone,
    detail: `${toolDoneEvents.length} tool completion(s) all finished after their dispatching parent THOUGHT_DIE`,
  });

  // 2. Initial parallel branching (query_logs + inspect_schema overlapped).
  const initialDispatches = events.filter(
    (e) => e.type === 'TOOL_DISPATCH' && e.thoughtId === 'T1'
  );
  const initialToolNames = initialDispatches.map((e) => String(e.data?.toolName ?? ''));
  const hasParallelInitialFork =
    initialToolNames.includes('query_logs') && initialToolNames.includes('inspect_schema');
  results.push({
    name: 'Parallel Branching (并发分叉查日志与表结构)',
    passed: hasParallelInitialFork,
    detail: `T1 dispatched [${initialToolNames.join(', ')}] in parallel`,
  });

  // 3. Energy conservation, proportional scaling, and E_min drop.
  const dieEvents = events.filter((e) => e.type === 'THOUGHT_DIE');
  const energyConserved = dieEvents.every((ev) => {
    const rem = Number(ev.data?.remainingEnergy ?? 0);
    const alloc = Number(ev.data?.allocatedEnergy ?? 0);
    return alloc <= rem;
  });
  const scaledEvents = events.filter(
    (e) => (e.type === 'TOOL_DISPATCH' || e.type === 'THOUGHT_SPAWN') && e.data?.scaled === true
  );
  const dropEvents = events.filter((e) => e.type === 'ENERGY_DROP');
  results.push({
    name: 'Energy Conservation & Anti-Fork-Bomb (能量守恒与等比缩减)',
    passed: energyConserved && scaledEvents.length > 0 && dropEvents.length > 0,
    detail: `conserved=${energyConserved}, scaledAllocations=${scaledEvents.length}, energyDrops=${dropEvents.length}`,
  });

  // 4. Epoch bump at mid-flight interruption.
  const bumpEvents = events.filter((e) => e.type === 'EPOCH_BUMP');
  const hasExpectedBump = bumpEvents.some(
    (e) => e.epoch === 2 && String(e.data?.userText ?? '').includes('只看生产库')
  );
  results.push({
    name: 'Non-Destructive Mid-Flight Interruption (Epoch 升级)',
    passed: hasExpectedBump,
    detail: `epoch bumped ${bumpEvents[0]?.data?.previousEpoch ?? '?'} -> ${bumpEvents[0]?.epoch ?? '?'} at +${bumpEvents[0]?.elapsedMs ?? '?'}ms`,
  });

  // 5. Stale write_board allowed.
  const staleWrites = events.filter(
    (e) => e.type === 'BOARD_WRITE' && e.data?.staleSource === true
  );
  results.push({
    name: 'Stale Thought write_board Allowed (客观事实放行)',
    passed: staleWrites.length > 0,
    detail: `${staleWrites.length} stale-epoch write_board event(s) passed to blackboard`,
  });

  // 6. Stale spawn inherits latest currentEpoch.
  const upgradedSpawns = events.filter(
    (e) =>
      e.type === 'THOUGHT_SPAWN' &&
      e.data?.inheritedFromStaleParent === true &&
      e.data?.baseEpoch === 2
  );
  results.push({
    name: 'Stale Spawn Inherits Latest Epoch (下一跳自然拐弯)',
    passed: upgradedSpawns.length > 0,
    detail: `${upgradedSpawns.length} child thought(s) from epoch=1 parents inherited baseEpoch=2`,
  });

  // 7. Stale surface blocked by SurfaceGate.
  const staleSurfaceBlocked = events.filter(
    (e) => e.type === 'SURFACE_BLOCKED' && e.data?.reason === 'stale_epoch'
  );
  results.push({
    name: 'Stale Surface Intercepted by SurfaceGate (过时发言拦截)',
    passed: staleSurfaceBlocked.length > 0,
    detail: `${staleSurfaceBlocked.length} stale surface attempt(s) blocked`,
  });

  // 8. Duplicate surface blocked by SurfaceGate short-window dedup.
  const dupSurfaceBlocked = events.filter(
    (e) => e.type === 'SURFACE_BLOCKED' && e.data?.reason === 'duplicate_window'
  );
  results.push({
    name: 'Short-Window Deduplication (防刷屏去重)',
    passed: dupSurfaceBlocked.length > 0,
    detail: `${dupSurfaceBlocked.length} duplicate surface attempt(s) deduplicated`,
  });

  // 9. Final valid surface at epoch=2 with accurate prod conclusion.
  const passedOutputs = engine.gate.getPassedOutputs();
  const finalValidSurface =
    passedOutputs.length === 1 &&
    passedOutputs[0]?.epoch === 2 &&
    passedOutputs[0].message.includes('生产库') &&
    passedOutputs[0].message.includes('缺失复合索引') &&
    !passedOutputs[0].message.includes('MockPaymentGateway');
  results.push({
    name: 'Accurate Production Convergence Output (最终收敛正确结论)',
    passed: finalValidSurface,
    detail: `passedOutputs=${passedOutputs.length}, epoch=${passedOutputs[0]?.epoch ?? 'none'}`,
  });

  // 10. Blackboard supersedes filtering & pinned slice ordering.
  const supersededIds = engine.blackboard.getSupersededIds();
  const activeIds = new Set(engine.blackboard.getActiveEntries().map((e) => e.id));
  const noneSupersededActive =
    supersededIds.length > 0 && supersededIds.every((id) => !activeIds.has(id));
  const slice = engine.blackboard.getSlice(rootIntentId, ['prod', 'schema'], 6);
  const pinnedCorrectly =
    slice[0]?.type === 'root_intent' &&
    slice[0]?.id === rootIntentId &&
    slice[1]?.type === 'user_impulse';
  results.push({
    name: 'Blackboard Supersedes & Pinned Slice (废止过滤与置顶切片)',
    passed: noneSupersededActive && pinnedCorrectly,
    detail: `superseded=${supersededIds.join(',') || 'none'}, sliceTop=[${slice[0]?.type}, ${slice[1]?.type}]`,
  });

  // 11. Quiescence & valid trace.jsonl output.
  const hasQuiescent = events.some((e) => e.type === 'ENGINE_QUIESCENT');
  let validTraceFile = false;
  let traceLineCount = 0;
  if (fs.existsSync(tracePath)) {
    const lines = fs
      .readFileSync(tracePath, 'utf8')
      .split(/\r?\n/)
      .filter((line) => line.trim().length > 0);
    traceLineCount = lines.length;
    validTraceFile =
      traceLineCount === events.length &&
      lines.every((line) => {
        try {
          JSON.parse(line);
          return true;
        } catch {
          return false;
        }
      });
  }
  results.push({
    name: 'Quiescence & trace.jsonl Integrity (全网静默与日志落盘)',
    passed: hasQuiescent && validTraceFile,
    detail: `quiescent=${hasQuiescent}, traceLines=${traceLineCount}/${events.length}`,
  });

  return results;
}

void main();
