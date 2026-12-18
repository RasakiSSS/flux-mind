import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { WebSocket } from 'ws';
import { FluxEngine } from './engine.js';
import { OpenAICompatProvider } from './llm.js';
import { createFluxServer } from './server.js';
import { createWorkspaceTools } from './workspace-tools.js';
import type { EngineSnapshot, TraceEvent, WsServerMessage } from './types.js';

interface AssertionResult {
  name: string;
  passed: boolean;
  detail: string;
}

interface MockOpenAIHandlerResult {
  status?: number;
  delayMs?: number;
  content?: string;
  rawBody?: string;
}

type MockOpenAIHandler = (focusPrompt: string, fullUserPrompt: string, reqIndex: number) => MockOpenAIHandlerResult;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function startFakeOpenAIServer(
  handler: MockOpenAIHandler
): Promise<{ baseUrl: string; close: () => Promise<void>; getRequestCount: () => number }> {
  let reqCount = 0;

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
      reqCount += 1;
      const idx = reqCount;
      let userPrompt = '';
      try {
        const parsed = JSON.parse(body) as {
          messages?: Array<{ role?: string; content?: string }>;
        };
        const userMsg = parsed.messages?.find((m) => m.role === 'user');
        userPrompt = userMsg?.content ?? '';
      } catch {
        userPrompt = '';
      }

      const focusMatch = userPrompt.match(/^- focusPrompt:\s*(.+)$/m);
      const focusPrompt = focusMatch?.[1]?.trim() ?? userPrompt;
      const outcome = handler(focusPrompt, userPrompt, idx);
      const runReply = () => {
        if (res.writableEnded || res.destroyed) return;
        const status = outcome.status ?? 200;
        res.writeHead(status, { 'Content-Type': 'application/json' });
        if (outcome.rawBody !== undefined) {
          res.end(outcome.rawBody);
          return;
        }
        if (status >= 400) {
          res.end(JSON.stringify({ error: { message: `Simulated HTTP ${status}` } }));
          return;
        }
        res.end(
          JSON.stringify({
            id: `chatcmpl-mock-${idx}`,
            object: 'chat.completion',
            choices: [
              {
                index: 0,
                message: { role: 'assistant', content: outcome.content ?? '[]' },
                finish_reason: 'stop',
              },
            ],
          })
        );
      };

      if (outcome.delayMs && outcome.delayMs > 0) {
        setTimeout(runReply, outcome.delayMs);
      } else {
        runReply();
      }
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

  return {
    baseUrl: `http://127.0.0.1:${port}/v1`,
    getRequestCount: () => reqCount,
    close: () =>
      new Promise<void>((resolve) => {
        server.close(() => resolve());
      }),
  };
}

async function testMalformedFallbackParsing(): Promise<AssertionResult> {
  const fake = await startFakeOpenAIServer((userPrompt) => {
    // 1) Root thought: dirty markdown-fenced JSON + think tag + string numbers + missing tags + trailing comma
    if (userPrompt.includes('测试畸形输出三级兜底')) {
      return {
        content: [
          '<think>先拆分三个测试子念头</think>',
          '好的，下面是本轮规划结果：',
          '```json',
          '[',
          '  {"type":"spawn","focusPrompt":"单对象JSON子任务","energy":"25",},',
          '  {"type":"spawn","focusPrompt":"低能量纯文本末端任务","energy":"10"},',
          '  {"type":"spawn","focusPrompt":"高能量纯文本中间任务","energy":"30"}',
          ']',
          '```',
          '以上执行完毕。',
        ].join('\n'),
      };
    }

    // 2) Single-object JSON (missing array wrapper and missing tags)
    if (userPrompt.includes('单对象JSON子任务')) {
      return {
        content: '{"type":"write_board","entryType":"fact","content":"单对象 JSON 清洗与解析成功"}',
      };
    }

    // 3) Low-energy leaf thought (E=10 -> E_rem=0 < E_min): pure natural language -> fallback to surface!
    if (userPrompt.includes('低能量纯文本末端任务')) {
      return {
        content: '没有返回任何 JSON，低能量末端节点应自动兜底封装为 surface 回复给用户。',
      };
    }

    // 4) High-energy thought (E=30 -> E_rem=20 >= E_min): pure natural language -> fallback to write_board!
    if (userPrompt.includes('高能量纯文本中间任务')) {
      return {
        content: '没有返回任何 JSON，高能量中间节点应自动兜底封装为 write_board 事实条目。',
      };
    }

    return { content: '[]' };
  });

  try {
    const provider = new OpenAICompatProvider({
      baseUrl: fake.baseUrl,
      apiKey: 'test-local-key',
      model: 'mock-gpt',
      timeoutMs: 3000,
      retryBaseDelayMs: 25,
    });
    const engine = new FluxEngine({
      provider,
      tools: createWorkspaceTools(),
      traceFilePath: null,
      quiet: true,
    });

    engine.startIntent('测试畸形输出三级兜底', 100);
    await engine.waitForQuiescence(5000);

    const events = engine.getTraceEvents();
    const hasSingleObjWrite = engine.blackboard
      .getActiveEntries()
      .some((e) => e.content.includes('单对象 JSON 清洗与解析成功'));
    const hasFallbackBoardWrite = events.some(
      (e) =>
        e.type === 'BOARD_WRITE' &&
        e.data?.fallback_parsed === true &&
        String(e.summary).includes('高能量中间节点')
    );
    const hasFallbackSurface = events.some(
      (e) =>
        e.type === 'SURFACE_PASS' &&
        e.data?.fallback_parsed === true &&
        String(e.data?.message ?? '').includes('低能量末端节点')
    );
    const hasQuiescent = events.some((e) => e.type === 'ENGINE_QUIESCENT');

    return {
      name: 'Malformed LLM Output 3-Tier Fallback (脏 JSON / 单对象 / 纯文本兜底)',
      passed: hasSingleObjWrite && hasFallbackBoardWrite && hasFallbackSurface && hasQuiescent,
      detail: `singleObj=${hasSingleObjWrite}, fallbackBoard=${hasFallbackBoardWrite}, fallbackSurface=${hasFallbackSurface}, quiescent=${hasQuiescent}`,
    };
  } finally {
    await fake.close();
  }
}

async function testRetryAndZeroLeakFaultIsolation(): Promise<AssertionResult> {
  let retryBranchHits = 0;

  const fake = await startFakeOpenAIServer((userPrompt) => {
    if (userPrompt.includes('测试重试与故障零泄漏')) {
      return {
        content: JSON.stringify([
          {
            type: 'spawn',
            focusPrompt: '分支A_500瞬态重试后成功',
            contextTags: ['retry-ok'],
            energy: 20,
          },
          {
            type: 'spawn',
            focusPrompt: '分支B_持续超时永久失败',
            contextTags: ['always-timeout'],
            energy: 20,
          },
        ]),
      };
    }

    if (userPrompt.includes('分支A_500瞬态重试后成功')) {
      retryBranchHits += 1;
      if (retryBranchHits <= 2) {
        return { status: 500 };
      }
      return {
        content: JSON.stringify([
          {
            type: 'write_board',
            entryType: 'fact',
            content: '经过 2 次指数退避重试后 HTTP 200 成功恢复',
            tags: ['retry-ok'],
          },
        ]),
      };
    }

    if (userPrompt.includes('分支B_持续超时永久失败')) {
      return { delayMs: 280, content: '[]' };
    }

    return { content: '[]' };
  });

  try {
    const provider = new OpenAICompatProvider({
      baseUrl: fake.baseUrl,
      apiKey: 'test-local-key',
      model: 'mock-gpt',
      timeoutMs: 120,
      maxRetries: 2,
      retryBaseDelayMs: 30,
    });
    const engine = new FluxEngine({
      provider,
      tools: createWorkspaceTools(),
      traceFilePath: null,
      quiet: true,
    });

    engine.startIntent('测试重试与故障零泄漏', 100);
    await engine.waitForQuiescence(6000);

    const events = engine.getTraceEvents();
    const status = engine.getStatus();
    const retryRecovered = engine.blackboard
      .getActiveEntries()
      .some((e) => e.content.includes('成功恢复'));
    const thoughtErrors = events.filter((e) => e.type === 'THOUGHT_ERROR');
    const errorDieClean = events.some(
      (e) =>
        e.type === 'THOUGHT_DIE' &&
        Boolean(e.data?.error) &&
        Number(e.data?.remainingEnergy) === 0
    );
    const quiescentClean = status.isQuiescent && status.activeThoughts === 0;

    return {
      name: 'HTTP 500 Retry & Timeout THOUGHT_ERROR Zero-Leak (重试恢复与故障隔离)',
      passed:
        retryBranchHits === 3 &&
        retryRecovered &&
        thoughtErrors.length === 1 &&
        errorDieClean &&
        quiescentClean,
      detail: `retryAttempts=${retryBranchHits}, recovered=${retryRecovered}, thoughtErrors=${thoughtErrors.length}, activeThoughts=${status.activeThoughts}, quiescent=${status.isQuiescent}`,
    };
  } finally {
    await fake.close();
  }
}

async function testWorkspaceSandboxTools(): Promise<AssertionResult> {
  const fake = await startFakeOpenAIServer((userPrompt) => {
    if (userPrompt.includes('自我源码分析与沙箱逃逸拦截测试')) {
      return {
        content: JSON.stringify([
          {
            type: 'dispatch_tool',
            toolName: 'ws_list_files',
            args: { dir: 'src', maxDepth: 2 },
            energy: 15,
            relayFocusPrompt: '汇总目录扫描结果',
            relayContextTags: ['ws-list'],
          },
          {
            type: 'dispatch_tool',
            toolName: 'ws_search_text',
            args: { query: 'class FluxEngine', dir: 'src' },
            energy: 15,
            relayFocusPrompt: '汇总源码搜索结果',
            relayContextTags: ['ws-search'],
          },
          {
            type: 'dispatch_tool',
            toolName: 'ws_read_file',
            args: { path: 'src/engine.ts', startLine: 1, endLine: 25 },
            energy: 15,
            relayFocusPrompt: '汇总引擎源码读取结果',
            relayContextTags: ['ws-read'],
          },
          {
            type: 'dispatch_tool',
            toolName: 'ws_read_file',
            args: { path: '../../etc/passwd' },
            energy: 15,
            relayFocusPrompt: '检查越界读取1拦截结果',
            relayContextTags: ['ws-escape-1'],
          },
          {
            type: 'dispatch_tool',
            toolName: 'ws_read_file',
            args: { path: '../package.json' },
            energy: 15,
            relayFocusPrompt: '检查越界读取2拦截结果',
            relayContextTags: ['ws-escape-2'],
          },
        ]),
      };
    }

    return { content: '[]' };
  });

  try {
    const provider = new OpenAICompatProvider({
      baseUrl: fake.baseUrl,
      apiKey: 'test-local-key',
      model: 'mock-gpt',
      timeoutMs: 3000,
    });
    const engine = new FluxEngine({
      provider,
      tools: createWorkspaceTools(),
      traceFilePath: null,
      quiet: true,
    });

    engine.startIntent('自我源码分析与沙箱逃逸拦截测试', 100);
    await engine.waitForQuiescence(5000);

    const results = engine.blackboard
      .getActiveEntries()
      .filter((e) => e.type === 'tool_result');

    const listedSrc = results.some(
      (e) => e.tags.includes('ws_list_files') && e.content.includes('src/engine.ts') && !e.content.includes('node_modules')
    );
    const searchedEngine = results.some(
      (e) => e.tags.includes('ws_search_text') && e.content.includes('src/engine.ts:') && e.content.includes('class FluxEngine')
    );
    const readEngineSource = results.some(
      (e) => e.tags.includes('ws_read_file') && e.content.includes('1: import') && e.content.includes('src/engine.ts')
    );
    const blockedPasswd = results.some(
      (e) => e.content.includes('[SANDBOX_DENIED]') && e.content.includes('../../etc/passwd')
    );
    const blockedParentPkg = results.some(
      (e) => e.content.includes('[SANDBOX_DENIED]') && e.content.includes('../package.json')
    );

    return {
      name: 'Workspace Sandbox Tools & Traversal Defense (真实源码工具 + 沙箱拦截)',
      passed: listedSrc && searchedEngine && readEngineSource && blockedPasswd && blockedParentPkg,
      detail: `list=${listedSrc}, search=${searchedEngine}, read=${readEngineSource}, blockedEtcPasswd=${blockedPasswd}, blockedParentPkg=${blockedParentPkg}`,
    };
  } finally {
    await fake.close();
  }
}

async function testWriteReportStaleEpochGuardrail(): Promise<AssertionResult> {
  const reportRelName = 'stale-blocked-audit.md';
  const reportAbsPath = path.resolve(process.cwd(), 'reports', reportRelName);
  if (fs.existsSync(reportAbsPath)) {
    fs.unlinkSync(reportAbsPath);
  }

  const fake = await startFakeOpenAIServer((userPrompt) => {
    // Root thought runs slowly (180ms) at epoch=1, then tries to write a report AFTER user interrupts at 70ms!
    if (userPrompt.includes('分析项目并准备写入报告')) {
      return {
        delayMs: 180,
        content: JSON.stringify([
          {
            type: 'dispatch_tool',
            toolName: 'ws_write_report',
            args: {
              filename: reportRelName,
              content: '# Stale Report That Must Not Be Written',
            },
            energy: 25,
            relayFocusPrompt: '确认报告已写入',
            relayContextTags: ['report'],
          },
        ]),
      };
    }

    // Downgraded review thought at epoch=2 obeys user impulse and aborts writing.
    if (userPrompt.includes('[二次复核]')) {
      return {
        content: JSON.stringify([
          {
            type: 'write_board',
            entryType: 'decision',
            content: '二次复核：收到“严禁写报告文件”约束，放弃调用 ws_write_report。',
            tags: ['write_review', 'safety'],
          },
          {
            type: 'surface',
            urgency: 'final',
            message: '已遵照新指令取消写入 reports 文件，直接在对话中输出分析总结。',
          },
        ]),
      };
    }

    return { content: '[]' };
  });

  try {
    const provider = new OpenAICompatProvider({
      baseUrl: fake.baseUrl,
      apiKey: 'test-local-key',
      model: 'mock-gpt',
      timeoutMs: 3000,
    });
    const engine = new FluxEngine({
      provider,
      tools: createWorkspaceTools(),
      traceFilePath: null,
      quiet: true,
    });

    engine.startIntent('分析项目并准备写入报告', 100);
    await sleep(70);
    engine.injectUserInput('严禁写报告文件，直接在对话里总结即可', 40);
    await engine.waitForQuiescence(5000);

    const events = engine.getTraceEvents();
    const blockedWrite = events.some(
      (e) => e.type === 'TOOL_BLOCKED_STALE_WRITE' && e.data?.toolName === 'ws_write_report'
    );
    const fileDoesNotExist = !fs.existsSync(reportAbsPath);

    return {
      name: 'Real Write Tool Epoch Guardrail (ws_write_report 过时拦截零脏文件)',
      passed: blockedWrite && fileDoesNotExist,
      detail: `blockedWriteTrace=${blockedWrite}, reportFileClean=${fileDoesNotExist}`,
    };
  } finally {
    await fake.close();
    if (fs.existsSync(reportAbsPath)) {
      fs.unlinkSync(reportAbsPath);
    }
  }
}

async function testThoughtDedupAntiRepeatFork(): Promise<AssertionResult> {
  const fake = await startFakeOpenAIServer((userPrompt) => {
    if (userPrompt.includes('防复读机分裂测试')) {
      return {
        content: JSON.stringify([
          {
            type: 'spawn',
            focusPrompt: '分析 src/engine.ts 的能量守恒与并发调度核心逻辑',
            contextTags: ['engine'],
            energy: 20,
          },
          {
            // Highly similar focusPrompt in the same epoch -> must be blocked by THOUGHT_DEDUP!
            type: 'spawn',
            focusPrompt: '分析 src/engine.ts 中的能量守恒与并发调度核心逻辑',
            contextTags: ['engine-dup'],
            energy: 20,
          },
          {
            type: 'spawn',
            focusPrompt: '检查 src/blackboard.ts 的半衰期衰减实现',
            contextTags: ['blackboard'],
            energy: 20,
          },
        ]),
      };
    }

    return {
      content: JSON.stringify([
        {
          type: 'write_board',
          entryType: 'fact',
          content: '子任务分析完成',
          tags: ['done'],
        },
      ]),
    };
  });

  try {
    const provider = new OpenAICompatProvider({
      baseUrl: fake.baseUrl,
      apiKey: 'test-local-key',
      model: 'mock-gpt',
      timeoutMs: 3000,
    });
    const engine = new FluxEngine({
      provider,
      tools: createWorkspaceTools(),
      traceFilePath: null,
      quiet: true,
    });

    engine.startIntent('防复读机分裂测试', 100);
    await engine.waitForQuiescence(5000);

    const events = engine.getTraceEvents();
    const dedupEvents = events.filter((e) => e.type === 'THOUGHT_DEDUP');
    const status = engine.getStatus();

    // Expected thoughts executed: 1 root + 2 unique children = 3 (duplicate 3rd spawn was dropped!).
    return {
      name: 'Anti-Repeat-Fork Thought Deduplication (THOUGHT_DEDUP 防复读机分裂)',
      passed:
        dedupEvents.length === 1 &&
        status.totalThoughtsDeduped === 1 &&
        status.totalThoughtsExecuted === 3,
      detail: `dedupEvents=${dedupEvents.length}, thoughtsExecuted=${status.totalThoughtsExecuted} (expected 3), sim=${dedupEvents[0]?.data?.similarity ?? '?'}`,
    };
  } finally {
    await fake.close();
  }
}

async function testSnapshotThrottleOnWebSocket(): Promise<AssertionResult> {
  const server = createFluxServer({
    port: 0,
    host: '127.0.0.1',
    snapshotThrottleMs: 100,
    traceFilePath: null,
    quiet: true,
  });
  const port = await server.start();

  try {
    const traces: TraceEvent[] = [];
    const snapshots: EngineSnapshot[] = [];
    const errors: string[] = [];
    let supersedeSent = false;
    let surgicalTargetId: string | null = null;

    await new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
      let t1: NodeJS.Timeout | undefined;
      let t2: NodeJS.Timeout | undefined;
      const safety = setTimeout(() => {
        ws.terminate();
        reject(new Error('WS snapshot throttle test timed out'));
      }, 15_000);

      const cleanup = () => {
        if (t1) clearTimeout(t1);
        if (t2) clearTimeout(t2);
        clearTimeout(safety);
      };

      ws.on('error', (err) => {
        cleanup();
        reject(err);
      });

      ws.on('open', () => {
        ws.send(
          JSON.stringify({
            type: 'start',
            prompt: '排查订单接口突然变慢',
            mode: 'mock',
            scenario: 's2',
            energy: 100,
            timeScale: 1.5,
          })
        );
        t1 = setTimeout(() => {
          ws.send(JSON.stringify({ type: 'impulse', text: '别查测试库了，只看生产库！' }));
        }, 390);
        t2 = setTimeout(() => {
          ws.send(
            JSON.stringify({
              type: 'impulse',
              text: '确认缺索引后严禁直接改库，只输出 Online DDL 与回滚预案！',
            })
          );
        }, 480);
      });

      ws.on('message', (raw) => {
        const msg = JSON.parse(raw.toString('utf8')) as WsServerMessage;
        if (msg.type === 'trace') {
          traces.push(msg.event);
          if (
            !supersedeSent &&
            msg.event.type === 'BOARD_WRITE' &&
            msg.event.data?.entryType === 'hypothesis' &&
            typeof msg.event.data?.entryId === 'string'
          ) {
            supersedeSent = true;
            surgicalTargetId = msg.event.data.entryId;
            ws.send(
              JSON.stringify({
                type: 'supersede_entry',
                entryId: surgicalTargetId,
                reason: 'throttle_test_surgery',
              })
            );
          }
          if (msg.event.type === 'ENGINE_QUIESCENT') {
            // Wait 120ms to ensure no trailing snapshot races after close check.
            setTimeout(() => {
              cleanup();
              ws.close();
            }, 40);
          }
        } else if (msg.type === 'state_snapshot') {
          snapshots.push(msg.snapshot);
        } else if (msg.type === 'error') {
          errors.push(msg.message);
        }
      });

      ws.on('close', () => {
        cleanup();
        resolve();
      });
    });

    const finalSnap = snapshots[snapshots.length - 1];
    const finalComplete =
      Boolean(finalSnap) &&
      finalSnap!.isQuiescent === true &&
      finalSnap!.epoch === 3 &&
      Boolean(surgicalTargetId && finalSnap!.blackboard.supersededIds.includes(surgicalTargetId)) &&
      finalSnap!.surfaces.passed.some((s) => s.urgency === 'final');

    const throttledWell = snapshots.length >= 3 && snapshots.length <= 20;

    return {
      name: 'Snapshot Broadcast Throttle & Trailing Flush (快照防风暴节流)',
      passed: errors.length === 0 && traces.length >= 60 && throttledWell && finalComplete,
      detail: `traces=${traces.length}, snapshots=${snapshots.length} (target 3..20), finalComplete=${finalComplete}, errors=${errors.length}`,
    };
  } finally {
    await server.close();
  }
}

async function main(): Promise<void> {
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log('\x1b[1m\x1b[36m  flux-mind Sprint 4 — Live Hardening, Sandbox & Throttle Test Suite\x1b[0m');
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m\n');

  const results: AssertionResult[] = [];
  results.push(await testMalformedFallbackParsing());
  results.push(await testRetryAndZeroLeakFaultIsolation());
  results.push(await testWorkspaceSandboxTools());
  results.push(await testWriteReportStaleEpochGuardrail());
  results.push(await testThoughtDedupAntiRepeatFork());
  results.push(await testSnapshotThrottleOnWebSocket());

  console.log('\x1b[1m\x1b[36m===================== Sprint 4 Assertion Checks ====================\x1b[0m');
  let failed = 0;
  for (const item of results) {
    const badge = item.passed ? '\x1b[1m\x1b[92m[PASS]\x1b[0m' : '\x1b[1m\x1b[91m[FAIL]\x1b[0m';
    console.log(`${badge} ${item.name} — ${item.detail}`);
    if (!item.passed) failed += 1;
  }
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');

  if (failed > 0) {
    console.error(`\x1b[1m\x1b[91m${failed} Sprint 4 assertion(s) failed!\x1b[0m`);
    process.exitCode = 1;
  } else {
    console.log(`\x1b[1m\x1b[92mAll ${results.length}/${results.length} Sprint 4 assertions passed!\x1b[0m`);
  }
}

void main();
