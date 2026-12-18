import http from 'node:http';
import { Blackboard } from './blackboard.js';
import { FluxEngine } from './engine.js';
import { OpenAICompatProvider } from './llm.js';
import { ToolRegistry } from './tools.js';
import type {
  BlackboardEntry,
  LLMProvider,
  ThoughtAction,
  ThoughtPacket,
  WritableEntryType,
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
// 1. Stale write_board Data/Control Isolation & Cross-Epoch Supersedes Strip
// ============================================================================
async function testStaleWriteBoardControlIsolation(): Promise<AssertionResult> {
  let oldHypId = '';
  let freshFactE2Id = '';
  let freshSteerE2Id = '';
  let rootIntentId = '';

  const provider: LLMProvider = {
    name: 'StaleWriteIsolationTestProvider',
    async infer(packet: ThoughtPacket, slice: BlackboardEntry[]): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('验证过时写入隔离')) {
        return [
          {
            type: 'write_board',
            entryType: 'hypothesis',
            content: 'E1 旧假设：待验证',
            tags: ['old-hyp'],
            salience: 0.8,
          },
          {
            type: 'spawn',
            focusPrompt: 'E1 慢分支（将在 E2 之后返回控制面与跨版本废止）',
            contextTags: ['slow-e1'],
            energy: 25,
          },
        ];
      }

      if (packet.focusPrompt.includes('E1 慢分支')) {
        // Wait until user impulse has bumped epoch to 2 and E2 steering/facts are written.
        await sleep(90);
        return [
          {
            type: 'write_board',
            entryType: 'steering_summary',
            content: '旧时空伪造的 steering_summary（必须拦截）',
            tags: ['steering'],
          },
          {
            type: 'write_board',
            // Runtime-cast attempt to forge user_impulse from stale thought
            entryType: 'user_impulse' as unknown as WritableEntryType,
            content: '旧时空伪造的 user_impulse（必须拦截）',
            tags: ['steering'],
          },
          {
            type: 'write_board',
            entryType: 'fact',
            content: 'E1 慢分支客观事实（应放行，但跨版本与控制面 supersedes 必须剥离）',
            tags: ['slow-e1', 'fact'],
            salience: 0.85,
            supersedes: [oldHypId, freshFactE2Id, freshSteerE2Id, rootIntentId],
          },
        ];
      }

      if (packet.focusPrompt.includes('用户刚刚插入新指令')) {
        return [
          {
            type: 'write_board',
            entryType: 'steering_summary',
            content: 'E2 有效全局校准摘要',
            tags: ['steering'],
            salience: 0.98,
          },
          {
            type: 'write_board',
            entryType: 'fact',
            content: 'E2 新事实：生产环境已锁定',
            tags: ['prod'],
            salience: 0.95,
          },
        ];
      }

      void slice;
      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    traceFilePath: null,
    quiet: true,
    maxConcurrency: 4,
  });

  rootIntentId = engine.startIntent('验证过时写入隔离', 100);

  // Give T1 time to finish and T2 (E1 slow branch) time to enter in-flight inference.
  await sleep(30);
  const oldHyp = engine.blackboard
    .getAllEntries()
    .find((e) => e.content.includes('E1 旧假设'));
  oldHypId = oldHyp?.id ?? '';

  // Bump to Epoch 2 while T2 is in-flight.
  engine.injectUserInput('E2 新约束：保持最新方向不可被旧时空污染', 60);
  await sleep(25);

  const steerE2 = engine.blackboard
    .getAllEntries()
    .find((e) => e.type === 'steering_summary' && e.epoch === 2);
  const factE2 = engine.blackboard
    .getAllEntries()
    .find((e) => e.type === 'fact' && e.epoch === 2);
  freshSteerE2Id = steerE2?.id ?? '';
  freshFactE2Id = factE2?.id ?? '';

  await engine.waitForQuiescence(4000);

  const traces = engine.getTraceEvents();
  const blockedControlEvents = traces.filter((e) => e.type === 'BOARD_BLOCKED_STALE_CONTROL');
  const staleFactWriteTrace = traces.find(
    (e) =>
      e.type === 'BOARD_WRITE' &&
      e.data?.staleSource === true &&
      String(e.summary).includes('E1 慢分支客观事实')
  );
  const strippedList = Array.isArray(staleFactWriteTrace?.data?.strippedSupersedes)
    ? (staleFactWriteTrace?.data?.strippedSupersedes as string[])
    : [];

  const staleControlNeverStored = !engine.blackboard
    .getAllEntries()
    .some((e) => e.content.includes('旧时空伪造'));
  const oldHypSuperseded = Boolean(oldHypId) && engine.blackboard.isSuperseded(oldHypId);
  const e2FactPreserved = Boolean(freshFactE2Id) && !engine.blackboard.isSuperseded(freshFactE2Id);
  const e2SteerPreserved =
    Boolean(freshSteerE2Id) && !engine.blackboard.isSuperseded(freshSteerE2Id);
  const rootPreserved = !engine.blackboard.isSuperseded(rootIntentId);
  const strippedCorrect =
    strippedList.includes(freshFactE2Id) &&
    strippedList.includes(freshSteerE2Id) &&
    strippedList.includes(rootIntentId) &&
    !strippedList.includes(oldHypId);

  const passed =
    blockedControlEvents.length === 2 &&
    staleControlNeverStored &&
    Boolean(staleFactWriteTrace) &&
    oldHypSuperseded &&
    e2FactPreserved &&
    e2SteerPreserved &&
    rootPreserved &&
    strippedCorrect;

  return {
    name: 'Stale write_board Control Isolation & Cross-Epoch Supersedes Strip',
    passed,
    detail: `blockedControl=${blockedControlEvents.length}, staleFactStored=${Boolean(staleFactWriteTrace)}, oldHypSup=${oldHypSuperseded}, e2Preserved=${e2FactPreserved && e2SteerPreserved && rootPreserved}, stripped=${JSON.stringify(strippedList)}`,
  };
}

// ============================================================================
// 2. Tool Relay pinnedEntryIds Immunity to Decay & maxEntries Eviction
// ============================================================================
async function testPinnedEntryIdsRelayImmunity(): Promise<AssertionResult> {
  // 2a) Unit check on Blackboard.getSlice() under extreme decay + tight maxEntries
  const bb = new Blackboard({ halfLifeMs: 1000, maxPinnedImpulses: 5 });
  const t0 = 1_000_000;
  bb.write({ id: 'root_1', type: 'root_intent', content: 'Root', createdBy: 'user', timestamp: t0 });
  bb.write({
    id: 'imp_1',
    type: 'user_impulse',
    content: 'Latest steering',
    createdBy: 'user',
    timestamp: t0 + 10,
  });
  const decayedToolEntry = bb.write({
    id: 'bb_target_tool',
    type: 'tool_result',
    content: 'CRITICAL_TOOL_RESULT_FOR_RELAY',
    tags: ['tool_result', 'target'],
    salience: 0.88,
    createdBy: 'tool:ws_search_text',
    timestamp: t0 + 20,
  });

  // Flood with 20 brand-new high-salience facts 60 half-lives later (t0 + 60_000ms)
  const tLate = t0 + 60_000;
  for (let i = 1; i <= 20; i += 1) {
    bb.write({
      id: `fresh_${i}`,
      type: 'fact',
      content: `Fresh high-salience fact #${i}`,
      tags: ['tool_result', 'target'],
      salience: 0.99,
      createdBy: 'T_flood',
      timestamp: tLate - 5 + i,
    });
  }

  const unitSlice = bb.getSlice('root_1', ['tool_result', 'target'], 6, tLate, [
    decayedToolEntry.id,
  ]);
  const unitHasTarget = unitSlice.some((e) => e.id === 'bb_target_tool');
  const unitOrderRight =
    unitSlice[0]?.id === 'root_1' &&
    unitSlice[1]?.id === 'imp_1' &&
    unitSlice[2]?.id === 'bb_target_tool';

  // Even when maxEntries=2 is already saturated by root_intent + user_impulse, pinnedEntryIds stays retained.
  const tightUnitSlice = bb.getSlice('root_1', ['tool_result'], 2, tLate, [decayedToolEntry.id]);
  const tightHasTarget = tightUnitSlice.some((e) => e.id === 'bb_target_tool');

  // 2b) End-to-end FluxEngine test: low-energy tool relay waits behind higher-energy flooder
  let relayPinnedIds: string[] = [];
  let relaySawOwnToolResult = false;
  let expectedToolEntryId = '';

  const tools = new ToolRegistry();
  tools.register({
    name: 'fast_probe',
    description: 'Fast read probe',
    effect: 'read',
    parametersSchema: { type: 'object', properties: {} },
    execute: async () => 'PROBE_UNIQUE_PAYLOAD_42',
  });

  const provider: LLMProvider = {
    name: 'PinnedRelayE2EProvider',
    async infer(packet: ThoughtPacket, slice: BlackboardEntry[]): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('验证接盘强置顶')) {
        return [
          {
            type: 'dispatch_tool',
            toolName: 'fast_probe',
            args: { scope: 'core' },
            energy: 10, // low energy -> queued behind flooder
            relayFocusPrompt: '分析 fast_probe 探针结果',
            relayContextTags: ['probe'],
          },
          {
            type: 'spawn',
            focusPrompt: '高优刷屏分支（制造黑板溢出与时间衰减）',
            contextTags: ['probe'],
            energy: 50,
          },
        ];
      }

      if (packet.focusPrompt.includes('高优刷屏分支')) {
        await sleep(60);
        const floodWrites: ThoughtAction[] = [];
        for (let i = 1; i <= 14; i += 1) {
          floodWrites.push({
            type: 'write_board',
            entryType: 'fact',
            content: `高显著性新事实 #${i}`,
            tags: ['probe', 'tool_result', 'fast_probe'],
            salience: 0.99,
          });
        }
        return floodWrites;
      }

      if (packet.focusPrompt.includes('分析 fast_probe 探针结果')) {
        relayPinnedIds = [...(packet.pinnedEntryIds ?? [])];
        relaySawOwnToolResult = slice.some(
          (e) =>
            e.id === expectedToolEntryId && e.content.includes('PROBE_UNIQUE_PAYLOAD_42')
        );
        return [];
      }

      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools,
    maxConcurrency: 1,
    maxSliceEntries: 6,
    halfLifeMs: 1000,
    traceFilePath: null,
    quiet: true,
    onTrace(event) {
      if (event.type === 'TOOL_DONE' && typeof event.data?.boardEntryId === 'string') {
        expectedToolEntryId = event.data.boardEntryId;
      }
    },
  });

  engine.startIntent('验证接盘强置顶', 100);
  await engine.waitForQuiescence(4000);

  const e2ePinnedMatch =
    Boolean(expectedToolEntryId) &&
    relayPinnedIds.includes(expectedToolEntryId) &&
    relaySawOwnToolResult;

  const passed = unitHasTarget && unitOrderRight && tightHasTarget && e2ePinnedMatch;

  return {
    name: 'Tool Relay pinnedEntryIds Immunity (无视半衰期衰减与 maxEntries 淘汰)',
    passed,
    detail: `unitHas=${unitHasTarget}, unitOrder=${unitOrderRight}, tightHas=${tightHasTarget}, e2eToolId=${expectedToolEntryId}, e2ePinned=${JSON.stringify(relayPinnedIds)}, relaySaw=${relaySawOwnToolResult}`,
  };
}

// ============================================================================
// 3. finally Slot Release Order & Fault-Isolated recordTrace
// ============================================================================
async function testFinallySlotReleaseWhenTraceThrows(): Promise<AssertionResult> {
  const executedPrompts: string[] = [];
  let traceThrowCount = 0;

  const provider: LLMProvider = {
    name: 'FaultyTraceTestProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      executedPrompts.push(packet.focusPrompt);
      if (packet.focusPrompt.includes('验证 Trace 抛错不泄漏槽位')) {
        return [
          {
            type: 'spawn',
            focusPrompt: '后续排队念头（验证 pump 仍能被拉起）',
            contextTags: ['followup'],
            energy: 20,
          },
        ];
      }
      return [
        {
          type: 'write_board',
          entryType: 'conclusion',
          content: '后续排队念头在 Trace 监听器抛错后依然顺利执行完成',
          tags: ['followup'],
        },
      ];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    maxConcurrency: 1,
    traceFilePath: null,
    quiet: true,
    onTrace(event) {
      if (event.type === 'THOUGHT_DIE' || event.type === 'ENGINE_QUIESCENT') {
        traceThrowCount += 1;
        throw new Error(`Injected trace sink failure on ${event.type}`);
      }
    },
  });

  engine.startIntent('验证 Trace 抛错不泄漏槽位', 100);
  await engine.waitForQuiescence(4000);

  const status = engine.getStatus();
  const hasQuiescentEvent = engine
    .getTraceEvents()
    .some((e) => e.type === 'ENGINE_QUIESCENT');
  const followupRan = executedPrompts.some((p) => p.includes('后续排队念头'));

  const passed =
    traceThrowCount >= 3 &&
    followupRan &&
    status.activeThoughts === 0 &&
    status.isQuiescent &&
    hasQuiescentEvent;

  return {
    name: 'finally Slot Release Order & Fault-Isolated recordTrace',
    passed,
    detail: `traceThrows=${traceThrowCount}, followupRan=${followupRan}, activeThoughts=${status.activeThoughts}, quiescent=${status.isQuiescent}, quiescentEvent=${hasQuiescentEvent}`,
  };
}

// ============================================================================
// 4. Blackboard Write Listeners Error Isolation & Independent Snapshots
// ============================================================================
async function testBlackboardListenerErrorAndSnapshotIsolation(): Promise<AssertionResult> {
  const bb = new Blackboard();
  bb.write({ id: 'root_iso', type: 'root_intent', content: 'Original Root', tags: ['root'], createdBy: 'user' });
  bb.write({ id: 'fact_iso', type: 'fact', content: 'Original Fact', tags: ['alpha'], createdBy: 'T1' });

  let listener1Called = false;
  let listener2Called = false;
  let listener2EntryIntact = false;
  let listener2SnapshotIntact = false;

  bb.onWrite((entry, activeEntries) => {
    listener1Called = true;
    // Maliciously mutate both entry and snapshot array, then throw!
    entry.content = 'CORRUPTED_ENTRY_CONTENT';
    entry.tags.push('corrupted_tag');
    if (activeEntries[0]) {
      activeEntries[0].content = 'CORRUPTED_ROOT_CONTENT';
      activeEntries[0].tags.push('corrupted_root_tag');
    }
    activeEntries.length = 0;
    throw new Error('Listener 1 exploded after mutating snapshot!');
  });

  bb.onWrite((entry, activeEntries) => {
    listener2Called = true;
    listener2EntryIntact =
      entry.content === 'Trigger Entry' &&
      entry.tags.includes('beta') &&
      !entry.tags.includes('corrupted_tag');
    listener2SnapshotIntact =
      activeEntries.length === 3 &&
      activeEntries[0]?.content === 'Original Root' &&
      !activeEntries[0]?.tags.includes('corrupted_root_tag') &&
      activeEntries[2]?.content === 'Trigger Entry';
  });

  let writeThrew = false;
  try {
    bb.write({
      id: 'trigger_iso',
      type: 'fact',
      content: 'Trigger Entry',
      tags: ['beta'],
      createdBy: 'T2',
    });
  } catch {
    writeThrew = true;
  }

  const internalSnapshot = bb.getActiveEntries();
  const internalIntact =
    internalSnapshot.length === 3 &&
    internalSnapshot[0]?.content === 'Original Root' &&
    internalSnapshot[2]?.content === 'Trigger Entry';

  const passed =
    !writeThrew &&
    listener1Called &&
    listener2Called &&
    listener2EntryIntact &&
    listener2SnapshotIntact &&
    internalIntact;

  return {
    name: 'Blackboard Write Listener Error Isolation & Independent Snapshot Clones',
    passed,
    detail: `writeThrew=${writeThrew}, l1=${listener1Called}, l2=${listener2Called}, entryIntact=${listener2EntryIntact}, snapIntact=${listener2SnapshotIntact}, internalIntact=${internalIntact}`,
  };
}

// ============================================================================
// 5. Client Timeout 0-Retry Fast Fail vs HTTP 500 Retry Preservation
// ============================================================================
async function testTimeoutZeroRetryVsHttp500Retry(): Promise<AssertionResult> {
  let timeoutBranchRequests = 0;
  let http500BranchRequests = 0;
  let timeoutBranchElapsedMs = 0;

  const server = http.createServer((req, res) => {
    if (req.method !== 'POST' || !req.url?.endsWith('/chat/completions')) {
      res.writeHead(404);
      res.end('Not Found');
      return;
    }

    let body = '';
    req.on('data', (chunk) => {
      body += chunk.toString('utf8');
    });
    req.on('end', () => {
      let userPrompt = '';
      try {
        const parsed = JSON.parse(body) as { messages?: Array<{ role?: string; content?: string }> };
        userPrompt = parsed.messages?.find((m) => m.role === 'user')?.content ?? '';
      } catch {
        userPrompt = '';
      }
      const focusMatch = userPrompt.match(/^- focusPrompt:\s*(.+)$/m);
      const focus = focusMatch?.[1]?.trim() ?? userPrompt;

      const replyJson = (status: number, content: string) => {
        if (res.writableEnded || res.destroyed) return;
        res.writeHead(status, { 'Content-Type': 'application/json' });
        if (status >= 400) {
          res.end(JSON.stringify({ error: { message: `Simulated HTTP ${status}` } }));
          return;
        }
        res.end(
          JSON.stringify({
            id: `chatcmpl-hotfix-${Date.now()}`,
            object: 'chat.completion',
            choices: [{ index: 0, message: { role: 'assistant', content }, finish_reason: 'stop' }],
          })
        );
      };

      if (focus.includes('验证超时零重试与500重试')) {
        replyJson(
          200,
          JSON.stringify([
            {
              type: 'spawn',
              focusPrompt: '超时快败分支',
              contextTags: ['timeout-branch'],
              energy: 20,
            },
            {
              type: 'spawn',
              focusPrompt: 'HTTP500瞬态重试分支',
              contextTags: ['retry-500'],
              energy: 20,
            },
          ])
        );
        return;
      }

      if (focus.includes('超时快败分支')) {
        timeoutBranchRequests += 1;
        setTimeout(() => {
          replyJson(200, '[]');
        }, 260);
        return;
      }

      if (focus.includes('HTTP500瞬态重试分支')) {
        http500BranchRequests += 1;
        if (http500BranchRequests <= 2) {
          replyJson(500, '');
          return;
        }
        replyJson(
          200,
          JSON.stringify([
            {
              type: 'write_board',
              entryType: 'fact',
              content: 'HTTP 500 经 2 次退避重试后恢复成功',
              tags: ['retry-500'],
            },
          ])
        );
        return;
      }

      replyJson(200, '[]');
    });
  });

  const port = await new Promise<number>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      const addr = server.address();
      resolve(addr && typeof addr === 'object' ? addr.port : 0);
    });
  });

  try {
    const provider = new OpenAICompatProvider({
      baseUrl: `http://127.0.0.1:${port}/v1`,
      apiKey: 'local-hotfix-key',
      model: 'mock-gpt',
      timeoutMs: 90,
      maxRetries: 2,
      retryBaseDelayMs: 25,
    });
    const overrideCheck = new OpenAICompatProvider({
      baseUrl: `http://127.0.0.1:${port}/v1`,
      apiKey: 'local-hotfix-key',
      timeoutRetries: 1,
    });

    const engine = new FluxEngine({
      provider,
      tools: new ToolRegistry(),
      traceFilePath: null,
      quiet: true,
      maxConcurrency: 4,
    });

    engine.startIntent('验证超时零重试与500重试', 100);
    await engine.waitForQuiescence(5000);

    const traces = engine.getTraceEvents();
    const timeoutErrorTrace = traces.find(
      (e) =>
        e.type === 'THOUGHT_ERROR' &&
        String(e.data?.error ?? '').includes('timed out')
    );
    timeoutBranchElapsedMs = Number(timeoutErrorTrace?.data?.durationMs ?? 0);
    const http500Recovered = engine.blackboard
      .getActiveEntries()
      .some((e) => e.content.includes('恢复成功'));
    const quiescent = engine.getStatus().isQuiescent && engine.getStatus().activeThoughts === 0;

    const passed =
      provider.getTimeoutRetries() === 0 &&
      overrideCheck.getTimeoutRetries() === 1 &&
      timeoutBranchRequests === 1 &&
      Boolean(timeoutErrorTrace) &&
      http500BranchRequests === 3 &&
      http500Recovered &&
      quiescent;

    return {
      name: 'Client Timeout Fast-Fail (0 Retries) vs HTTP 500 Retry Preservation',
      passed,
      detail: `defaultTimeoutRetries=${provider.getTimeoutRetries()}, override=${overrideCheck.getTimeoutRetries()}, timeoutReqs=${timeoutBranchRequests} (${timeoutBranchElapsedMs}ms), http500Reqs=${http500BranchRequests}, recovered=${http500Recovered}, quiescent=${quiescent}`,
    };
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

async function main(): Promise<void> {
  console.log('====================================================================');
  console.log('  flux-mind v1.0.0 — Surgical Hotfix Verification Suite');
  console.log('====================================================================');

  const results: AssertionResult[] = [];
  results.push(await testStaleWriteBoardControlIsolation());
  results.push(await testPinnedEntryIdsRelayImmunity());
  results.push(await testFinallySlotReleaseWhenTraceThrows());
  results.push(await testBlackboardListenerErrorAndSnapshotIsolation());
  results.push(await testTimeoutZeroRetryVsHttp500Retry());

  console.log('\n===================== Hotfix Assertion Checks ======================');
  let passedCount = 0;
  for (const r of results) {
    if (r.passed) passedCount += 1;
    console.log(`[${r.passed ? 'PASS' : 'FAIL'}] ${r.name} — ${r.detail}`);
  }
  console.log('====================================================================');

  if (passedCount !== results.length) {
    console.error(`Hotfix verification FAILED: ${passedCount}/${results.length} passed.`);
    process.exitCode = 1;
    return;
  }

  console.log(`All ${passedCount}/${results.length} v1.0.0 hotfix assertions passed!`);
}

main().catch((err) => {
  console.error('Fatal error in test-hotfix:', err);
  process.exitCode = 1;
});
