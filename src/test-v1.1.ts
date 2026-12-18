import http from 'node:http';
import { WebSocket } from 'ws';
import { FluxEngine } from './engine.js';
import { OpenAICompatProvider, parseThoughtActions } from './llm.js';
import { createFluxServer } from './server.js';
import { ToolRegistry } from './tools.js';
import type {
  ActiveSiblingInfo,
  BlackboardEntry,
  LLMProvider,
  SurfaceOutput,
  ThoughtAction,
  ThoughtPacket,
  TraceEvent,
  WritableEntryType,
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
// 1. Session Dispose & Ghost Cross-Talk Prevention (AbortSignal + WS Server)
// ============================================================================
async function testSessionDisposeAndGhostIsolation(): Promise<AssertionResult> {
  // 1a) Direct OpenAICompatProvider + engine.dispose() aborts in-flight fetch with 0 retries & 0 leaked callbacks.
  let httpRequestsReceived = 0;
  const hangingServer = http.createServer((_req, res) => {
    httpRequestsReceived += 1;
    // Never respond unless client aborts / server closes.
    const t = setTimeout(() => {
      if (!res.writableEnded && !res.destroyed) {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(
          JSON.stringify({
            choices: [{ index: 0, message: { role: 'assistant', content: '[]' } }],
          })
        );
      }
    }, 10_000);
    res.on('close', () => clearTimeout(t));
  });

  const httpPort = await new Promise<number>((resolve, reject) => {
    hangingServer.once('error', reject);
    hangingServer.listen(0, '127.0.0.1', () => {
      hangingServer.off('error', reject);
      const addr = hangingServer.address();
      resolve(addr && typeof addr === 'object' ? addr.port : 0);
    });
  });

  let ghostTraceAfterDispose = 0;
  let ghostSurfaceAfterDispose = 0;
  let abortedFastMs = 0;

  try {
    const provider = new OpenAICompatProvider({
      baseUrl: `http://127.0.0.1:${httpPort}/v1`,
      apiKey: 'local-dispose-key',
      timeoutMs: 5000,
      maxRetries: 2,
    });
    let disposedFlag = false;
    const engine = new FluxEngine({
      provider,
      tools: new ToolRegistry(),
      traceFilePath: null,
      quiet: true,
      onTrace() {
        if (disposedFlag) ghostTraceAfterDispose += 1;
      },
      onSurface() {
        if (disposedFlag) ghostSurfaceAfterDispose += 1;
      },
    });

    const tStart = Date.now();
    engine.startIntent('长时间挂起请求测试 dispose', 100);
    await sleep(60);
    disposedFlag = true;
    engine.dispose();
    abortedFastMs = Date.now() - tStart;
    await sleep(80);

    // 1b) WS Server restart isolation: start slow S2 session, then immediately start fast S1 session.
    const fluxServer = createFluxServer({
      port: 0,
      host: '127.0.0.1',
      traceFilePath: null,
      quiet: true,
    });
    const wsPort = await fluxServer.start();
    let oldEngineDisposed = false;
    let ghostEventsInSession2 = 0;
    let session2Finished = false;

    try {
      const ws = new WebSocket(`ws://127.0.0.1:${wsPort}/ws`);
      let session2Started = false;
      let session1EngineRef: FluxEngine | null = null;

      await new Promise<void>((resolve, reject) => {
        const timeout = setTimeout(() => reject(new Error('WS dispose test timeout')), 8000);
        ws.on('open', () => {
          ws.send(
            JSON.stringify({
              type: 'start',
              prompt: '旧会话慢放任务（即将被重启替换）',
              mode: 'mock',
              scenario: 's2',
              timeScale: 3.0,
            })
          );

          setTimeout(() => {
            session1EngineRef = fluxServer.getEngine();
            session2Started = true;
            ws.send(
              JSON.stringify({
                type: 'start',
                prompt: '排查订单接口突然变慢',
                mode: 'mock',
                scenario: 's1',
                timeScale: 0.5,
              })
            );
          }, 90);
        });

        ws.on('message', (raw) => {
          const msg = JSON.parse(raw.toString('utf8')) as WsServerMessage;
          if (!session2Started) return;
          if (msg.type === 'trace') {
            if (msg.event.summary.includes('旧会话慢放任务') || msg.event.summary.includes('测试库初步结论')) {
              ghostEventsInSession2 += 1;
            }
            if (msg.event.type === 'ENGINE_QUIESCENT') {
              session2Finished = true;
              oldEngineDisposed = session1EngineRef?.isDisposed() === true;
              clearTimeout(timeout);
              ws.close();
              resolve();
            }
          } else if (msg.type === 'surface') {
            if (msg.output.message.includes('测试库初步结论')) {
              ghostEventsInSession2 += 1;
            }
          }
        });

        ws.on('error', (err) => {
          clearTimeout(timeout);
          reject(err);
        });
      });
    } finally {
      await fluxServer.close();
    }

    const passed =
      httpRequestsReceived === 1 &&
      abortedFastMs < 500 &&
      ghostTraceAfterDispose === 0 &&
      ghostSurfaceAfterDispose === 0 &&
      oldEngineDisposed &&
      session2Finished &&
      ghostEventsInSession2 === 0;

    return {
      name: 'Session Dispose & Ghost Cross-Talk Prevention (AbortSignal + WS Generation Guard)',
      passed,
      detail: `httpReqs=${httpRequestsReceived}, abortMs=${abortedFastMs}, ghostTrace=${ghostTraceAfterDispose}, ghostSurf=${ghostSurfaceAfterDispose}, oldDisposed=${oldEngineDisposed}, wsGhosts=${ghostEventsInSession2}`,
    };
  } finally {
    hangingServer.closeAllConnections?.();
    await new Promise<void>((resolve) => hangingServer.close(() => resolve()));
  }
}

// ============================================================================
// 2. Surface Amnesia Cure (surface_log Auto-Echo & Cross-Turn Continuity)
// ============================================================================
async function testSurfaceLogEchoAndContinuity(): Promise<AssertionResult> {
  let turn2SawSurfaceLog = false;
  let turn2SliceSurfaceCount = 0;

  const provider: LLMProvider = {
    name: 'SurfaceContinuityProvider',
    async infer(packet: ThoughtPacket, slice: BlackboardEntry[]): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('写第一章')) {
        // Deliberately emit ONLY surface (no write_board) — just like the real novel run!
        return [
          {
            type: 'surface',
            message: '## 《潮汐城的失物》 第一章：主角林潮在废弃水族馆里听到海底广播。',
            urgency: 'stream_chunk',
            confidence: 0.95,
          },
        ];
      }

      if (packet.focusPrompt.includes('继续写第二章')) {
        const surfaceLogs = slice.filter((e) => e.type === 'surface_log');
        turn2SliceSurfaceCount = surfaceLogs.length;
        turn2SawSurfaceLog = surfaceLogs.some(
          (e) => e.content.includes('潮汐城的失物') && e.content.includes('林潮')
        );
        return [
          {
            type: 'surface',
            message: '## 第二章：林潮沿着潮汐城码头追寻旧船灯火。',
            urgency: 'milestone',
            confidence: 0.96,
          },
        ];
      }

      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    maxSliceEntries: 8,
    traceFilePath: null,
    quiet: true,
  });

  engine.startIntent('写第一章', 100);
  await engine.waitForQuiescence(3000);

  // Flood the blackboard with 12 unrelated high-salience facts before Turn 2.
  for (let i = 1; i <= 12; i += 1) {
    engine.blackboard.write({
      epoch: 1,
      type: 'fact',
      content: `干扰背景条目 #${i}`,
      tags: ['noise', 'user_impulse', 'steering'],
      salience: 0.99,
      createdBy: 'T_noise',
    });
  }

  engine.injectUserInput('继续写第二章', 60);
  await engine.waitForQuiescence(3000);

  const allSurfaceLogs = engine.blackboard
    .getActiveEntries()
    .filter((e) => e.type === 'surface_log');

  const passed =
    allSurfaceLogs.length === 2 &&
    turn2SliceSurfaceCount >= 1 &&
    turn2SawSurfaceLog;

  return {
    name: 'Surface Amnesia Cure (SURFACE_PASS 自动回写 surface_log 并跨轮置顶继承)',
    passed,
    detail: `storedSurfaceLogs=${allSurfaceLogs.length}, turn2SliceLogs=${turn2SliceSurfaceCount}, turn2SawLinChao=${turn2SawSurfaceLog}`,
  };
}

// ============================================================================
// 3. Fault Transparency (system_error Echo + Quiescence-Guard Error Notice)
// ============================================================================
async function testFaultTransparencyAndErrorNotice(): Promise<AssertionResult> {
  const surfacedOutputs: SurfaceOutput[] = [];
  let turn2SawSystemError = false;

  const provider: LLMProvider = {
    name: 'FaultTransparencyProvider',
    async infer(packet: ThoughtPacket, slice: BlackboardEntry[]): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('必然超时任务')) {
        throw new Error('LLM request timed out after 90000ms');
      }

      if (packet.focusPrompt.includes('发生什么故障了')) {
        turn2SawSystemError = slice.some(
          (e) =>
            e.type === 'system_error' &&
            e.content.includes('timed out after 90000ms')
        );
        return [
          {
            type: 'surface',
            message: '上一轮念头 T1 发生 90 秒请求超时异常，槽位已安全释放。',
            urgency: 'final',
            confidence: 1,
          },
        ];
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
      surfacedOutputs.push(output);
    },
  });

  engine.startIntent('必然超时任务', 100);
  await engine.waitForQuiescence(3000);

  const errorEntries = engine.blackboard
    .getActiveEntries()
    .filter((e) => e.type === 'system_error');
  const errorNoticeSurface = surfacedOutputs.find(
    (s) => s.thoughtId === 'engine:quiescence_guard' && s.message.includes('timed out')
  );

  // Follow-up: user asks what failed -> T2 MUST see the system_error entry!
  engine.injectUserInput('发生什么故障了', 60);
  await engine.waitForQuiescence(3000);

  const passed =
    errorEntries.length === 1 &&
    Boolean(errorNoticeSurface) &&
    turn2SawSystemError &&
    surfacedOutputs.length === 2;

  return {
    name: 'Fault Transparency (THOUGHT_ERROR 回写 system_error + 静默异常主动通知)',
    passed,
    detail: `errorEntries=${errorEntries.length}, errorNotice=${Boolean(errorNoticeSurface)}, turn2SawError=${turn2SawSystemError}, totalSurfaces=${surfacedOutputs.length}`,
  };
}

// ============================================================================
// 4. Active Sibling Visibility (activeSiblings without Snapshot Bloat)
// ============================================================================
async function testActiveSiblingVisibility(): Promise<AssertionResult> {
  let capturedSiblings: ActiveSiblingInfo[] = [];
  let snapshotHasNestedSiblings = false;

  const provider: LLMProvider = {
    name: 'SiblingVisibilityProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('后台长写作分支')) {
        await sleep(140);
        return [
          {
            type: 'write_board',
            entryType: 'fact',
            content: '后台长写作完成',
            tags: ['writing'],
          },
        ];
      }

      if (packet.focusPrompt.includes('写到哪儿了')) {
        capturedSiblings = [...(packet.activeSiblings ?? [])];
        return [
          {
            type: 'surface',
            message: `后台有 ${capturedSiblings.length} 个兄弟念头正在运行。`,
            urgency: 'milestone',
          },
        ];
      }

      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    maxConcurrency: 4,
    traceFilePath: null,
    quiet: true,
  });

  engine.startIntent('后台长写作分支', 100);
  await sleep(35);
  engine.injectUserInput('写到哪儿了', 60);
  await sleep(15);
  const snap = engine.getSnapshot('live');
  snapshotHasNestedSiblings = snap.activeThoughts.some(
    (t) => Array.isArray(t.activeSiblings) && t.activeSiblings.length > 0
  );
  await engine.waitForQuiescence(3000);

  const sawT1 = capturedSiblings.some(
    (s) => s.id === 'T1' && s.focusPrompt.includes('后台长写作分支') && s.runningMs >= 20
  );

  return {
    name: 'Active Sibling Visibility (兄弟念头进度感知且不污染 Snapshot)',
    passed: sawT1 && !snapshotHasNestedSiblings,
    detail: `capturedCount=${capturedSiblings.length}, sawT1=${sawT1}, snapshotClean=${!snapshotHasNestedSiblings}`,
  };
}

// ============================================================================
// 5. Idle Multi-Turn Auto-Replenishment vs Active Burst Cap Preservation
// ============================================================================
async function testIdleReplenishVsActiveBurstCap(): Promise<AssertionResult> {
  const provider: LLMProvider = {
    name: 'ReplenishTestProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('突发阻塞任务')) {
        await sleep(100);
      }
      return [
        {
          type: 'surface',
          message: `收到：${packet.focusPrompt.slice(0, 32)}`,
          urgency: 'final',
        },
      ];
    },
  };

  // 5a) Idle multi-turn replenishment: initial cap=120, turn1=100, then 3 idle follow-ups (60 each -> total 280) succeed without cap!
  const idleEngine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    maxSessionEnergy: 120,
    autoReplenishOnIdle: true,
    defaultImpulseEnergy: 60,
    traceFilePath: null,
    quiet: true,
  });

  idleEngine.startIntent('多轮闲聊第一回合', 100);
  await idleEngine.waitForQuiescence(2000);
  idleEngine.injectUserInput('第二回合追问', 60);
  await idleEngine.waitForQuiescence(2000);
  idleEngine.injectUserInput('第三回合追问', 60);
  await idleEngine.waitForQuiescence(2000);
  idleEngine.injectUserInput('第四回合追问', 60);
  await idleEngine.waitForQuiescence(2000);

  const idleLedger = idleEngine.getEnergyLedger();
  const idleCapEvents = idleEngine
    .getTraceEvents()
    .filter((e) => e.type === 'SESSION_BUDGET_CAPPED');

  // 5b) Active burst: while thought is actively running, rapid interrupts DO hit SESSION_BUDGET_CAPPED!
  const burstEngine = new FluxEngine({
    provider,
    tools: new ToolRegistry(),
    maxSessionEnergy: 120,
    autoReplenishOnIdle: true,
    defaultImpulseEnergy: 60,
    traceFilePath: null,
    quiet: true,
  });
  burstEngine.startIntent('突发阻塞任务', 100);
  await sleep(15);
  burstEngine.injectUserInput('高频打断A', 60);
  burstEngine.injectUserInput('高频打断B', 60);
  await burstEngine.waitForQuiescence(3000);
  const burstCapEvents = burstEngine
    .getTraceEvents()
    .filter((e) => e.type === 'SESSION_BUDGET_CAPPED');

  const passed =
    idleLedger.totalEnergyInjected === 280 &&
    idleLedger.maxSessionEnergy === 280 &&
    idleCapEvents.length === 0 &&
    burstCapEvents.length >= 1;

  return {
    name: 'Idle Multi-Turn Auto-Replenishment vs Active Burst Cap Preservation',
    passed,
    detail: `idleInjected=${idleLedger.totalEnergyInjected}/${idleLedger.maxSessionEnergy}, idleCaps=${idleCapEvents.length}, activeBurstCaps=${burstCapEvents.length}`,
  };
}

// ============================================================================
// 6. Stale Thought Cannot Forge or Supersede surface_log / system_error
// ============================================================================
async function testAuditEntryStaleProtection(): Promise<AssertionResult> {
  let surfaceLogId = '';

  const provider: LLMProvider = {
    name: 'AuditProtectionProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('保护审计条目')) {
        return [
          {
            type: 'surface',
            message: '已确认交付的首条结果',
            urgency: 'milestone',
          },
          {
            type: 'spawn',
            focusPrompt: '慢分支试图篡改审计条目',
            contextTags: ['audit'],
            energy: 25,
          },
        ];
      }

      if (packet.focusPrompt.includes('慢分支试图篡改审计条目')) {
        await sleep(80);
        return [
          {
            type: 'write_board',
            entryType: 'surface_log' as unknown as WritableEntryType,
            content: '伪造的 surface_log',
            tags: ['forge'],
          },
          {
            type: 'write_board',
            entryType: 'fact',
            content: '过时事实但试图废止 surface_log',
            tags: ['audit'],
            supersedes: [surfaceLogId],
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

  engine.startIntent('保护审计条目', 100);
  await sleep(30);
  surfaceLogId =
    engine.blackboard.getActiveEntries().find((e) => e.type === 'surface_log')?.id ?? '';
  engine.injectUserInput('升级到 E2 保护历史 surface_log', 60);
  await engine.waitForQuiescence(3000);

  const traces: TraceEvent[] = engine.getTraceEvents();
  const blockedForge = traces.some(
    (e) => e.type === 'BOARD_BLOCKED_STALE_CONTROL' && e.data?.entryType === 'surface_log'
  );
  const surfaceLogStillActive =
    Boolean(surfaceLogId) && !engine.blackboard.isSuperseded(surfaceLogId);

  return {
    name: 'Audit Entry Protection (过时念头禁止伪造或废止 surface_log / system_error)',
    passed: blockedForge && surfaceLogStillActive,
    detail: `surfaceLogId=${surfaceLogId}, blockedForge=${blockedForge}, stillActive=${surfaceLogStillActive}`,
  };
}

// ============================================================================
// 7. JSON Parser Resilience: Raw CRLF / LF / Tab in Strings & Truncated Array Rescue
// ============================================================================
function testJsonCrlfAndTruncatedRescue(): AssertionResult {
  // 7a) Raw Windows CRLF (\r\n), LF (\n), Tab (\t), and comma+] inside Chinese prose + trailing comma
  const rawCrlfJson =
    '[\r\n' +
    '  {"type":"surface","urgency":"milestone","message":"## 第二章 星期九不认路\r\n临潮城的警报没有声音。\n\t列表示例：[1, 2, ] 保留原样。"},\r\n' +
    '  {"type":"spawn","focusPrompt":"继续第三章","contextTags":["chapter_3"],"energy":30,},\r\n' +
    ']';
  const crlfActions = parseThoughtActions(rawCrlfJson, { remainingEnergy: 30, eMin: 10 });
  const crlfOk =
    crlfActions.length === 2 &&
    crlfActions[0]?.type === 'surface' &&
    crlfActions[0].message.includes('第二章 星期九不认路\n临潮城的警报没有声音。\n\t列表示例：[1, 2, ]') &&
    !crlfActions[0].fallbackParsed &&
    crlfActions[1]?.type === 'spawn' &&
    crlfActions[1].energy === 30;

  // 7b) Truncated JSON array inside unclosed ```json fence: first action complete, second cut off mid-string
  const truncatedJson =
    '```json\r\n' +
    '[\r\n' +
    '  {"type":"surface","urgency":"milestone","message":"## 第二章 完整正文\r\n林野与阿荧冲进雨幕。"},\r\n' +
    '  {"type":"write_board","entryType":"fact","content":"第二章锚点已保存","tags":["chapter_2"]},\r\n' +
    '  {"type":"spawn","focusPrompt":"第三章被 max_tokens 截断在半路';
  const rescuedActions = parseThoughtActions(truncatedJson, { remainingEnergy: 30, eMin: 10 });
  const rescueOk =
    rescuedActions.length === 2 &&
    rescuedActions[0]?.type === 'surface' &&
    rescuedActions[0].message.includes('第二章 完整正文') &&
    !rescuedActions[0].fallbackParsed &&
    rescuedActions[1]?.type === 'write_board' &&
    rescuedActions[1].content === '第二章锚点已保存';

  return {
    name: 'JSON Parser Resilience (字符串内裸 CRLF/LF/Tab 修复 + 截断数组逐对象抢救)',
    passed: crlfOk && rescueOk,
    detail: `crlfActions=${crlfActions.length} (ok=${crlfOk}), rescuedActions=${rescuedActions.length} (ok=${rescueOk})`,
  };
}

async function main(): Promise<void> {
  console.log('====================================================================');
  console.log('  flux-mind v1.1.0 — Memory Closure & Session Isolation Test Suite');
  console.log('====================================================================');

  const results: AssertionResult[] = [];
  results.push(await testSessionDisposeAndGhostIsolation());
  results.push(await testSurfaceLogEchoAndContinuity());
  results.push(await testFaultTransparencyAndErrorNotice());
  results.push(await testActiveSiblingVisibility());
  results.push(await testIdleReplenishVsActiveBurstCap());
  results.push(await testAuditEntryStaleProtection());
  results.push(testJsonCrlfAndTruncatedRescue());

  console.log('\n====================== v1.1.0 Assertion Checks =====================');
  let passedCount = 0;
  for (const r of results) {
    if (r.passed) passedCount += 1;
    console.log(`[${r.passed ? 'PASS' : 'FAIL'}] ${r.name} — ${r.detail}`);
  }
  console.log('====================================================================');

  if (passedCount !== results.length) {
    console.error(`v1.1.0 verification FAILED: ${passedCount}/${results.length} passed.`);
    process.exitCode = 1;
    return;
  }

  console.log(`All ${passedCount}/${results.length} v1.1.0 assertions passed!`);
}

main().catch((err) => {
  console.error('Fatal error in test-v1.1:', err);
  process.exitCode = 1;
});
