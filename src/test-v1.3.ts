import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { WebSocket } from 'ws';
import { FluxEngine } from './engine.js';
import { OpenAICompatProvider, parseThoughtActions } from './llm.js';
import { createFluxServer } from './server.js';
import { ToolRegistry } from './tools.js';
import type { LLMProvider, ThoughtAction, ThoughtPacket, WsServerMessage } from './types.js';

const checks: Array<{ name: string; run: () => Promise<void> }> = [];

function addCheck(name: string, run: () => Promise<void>): void {
  checks.push({ name, run });
}

async function waitUntil(predicate: () => boolean, timeoutMs = 3000): Promise<void> {
  const started = Date.now();
  while (!predicate()) {
    if (Date.now() - started > timeoutMs) throw new Error(`Timed out after ${timeoutMs}ms`);
    await delay(5);
  }
}

function emptyTools(): ToolRegistry {
  return new ToolRegistry();
}

addCheck('Unlimited energy long chain, wide fan-out, and duplicate-focus guard', async () => {
  let observedPackets = 0;
  const provider: LLMProvider = {
    name: 'UnlimitedChainProvider',
    async infer(packet: ThoughtPacket): Promise<ThoughtAction[]> {
      observedPackets += 1;
      assert.equal(packet.unlimitedEnergy, true);
      assert.equal(packet.energy, 100);
      const chainMatch = packet.focusPrompt.match(/^serial hop (\d+)$/);
      if (packet.parentId === null) {
        const actions = [
          { type: 'spawn', focusPrompt: 'serial hop 0', contextTags: ['serial'] },
          ...Array.from({ length: 6 }, (_, index) => ({
            type: 'spawn',
            focusPrompt: `fanout branch ${index}`,
            contextTags: ['fanout'],
            ...(index === 1 ? { energy: 0 } : {}),
          })),
          { type: 'spawn', focusPrompt: 'fanout branch 0', contextTags: ['fanout'] },
        ];
        return parseThoughtActions(JSON.stringify(actions), { unlimitedEnergy: true });
      }
      if (chainMatch) {
        const hop = Number(chainMatch[1]);
        if (hop < 27) {
          return [{ type: 'spawn', focusPrompt: `serial hop ${hop + 1}`, contextTags: ['serial'], energy: 0 }];
        }
        return [{ type: 'surface', message: 'Serial chain complete', urgency: 'final' }];
      }
      return [];
    },
  };

  const engine = new FluxEngine({
    provider,
    tools: emptyTools(),
    unlimitedEnergy: true,
    maxSessionEnergy: 50,
    maxConcurrency: 6,
    enableQuiescenceGuard: true,
    quiet: true,
    traceFilePath: null,
  });
  engine.startIntent('Run a long chain and broad fan-out', 1);
  await engine.waitForQuiescence(5000);

  const traces = engine.getTraceEvents();
  assert.ok(observedPackets >= 33, `expected long chain and fan-out, got ${observedPackets} inferences`);
  assert.ok(traces.some((event) => event.type === 'THOUGHT_DEDUP'));
  assert.equal(traces.filter((event) => event.type === 'ENERGY_DROP').length, 0);
  assert.equal(traces.filter((event) => event.type === 'SESSION_BUDGET_CAPPED').length, 0);
  assert.equal(
    traces.filter((event) => event.type === 'SURFACE_PASS' && event.data?.energyCheckpoint).length,
    0
  );
  assert.equal(engine.getEnergyLedger().unlimitedEnergy, true);
  assert.equal(engine.getSnapshot().energyLedger.unlimitedEnergy, true);
  assert.ok(JSON.stringify(engine.getSnapshot()).includes('"energy":100'));
  engine.dispose();
});

addCheck('Manual stop aborts concurrent thoughts without errors or memory loss', async () => {
  let activeWaiters = 0;
  let abortEvents = 0;
  let guardCalls = 0;
  const provider: LLMProvider = {
    name: 'AbortAwareProvider',
    async infer(packet, _slice, _tools, signal): Promise<ThoughtAction[]> {
      if (packet.parentId === null) {
        return [
          { type: 'write_board', entryType: 'plan_anchor', content: 'Preserved plan', tags: ['plan'] },
          { type: 'write_board', entryType: 'fact', content: 'Preserved fact', tags: ['fact'] },
          { type: 'surface', message: 'Already delivered output', urgency: 'milestone' },
          ...Array.from({ length: 5 }, (_, index) => ({
            type: 'spawn' as const,
            focusPrompt: `blocking task ${index}`,
            contextTags: ['block'],
            energy: 40,
          })),
        ];
      }
      if (packet.parentId === 'resonance:quiescence_synthesis') {
        guardCalls += 1;
      }
      activeWaiters += 1;
      return new Promise<ThoughtAction[]>((_resolve, reject) => {
        if (signal?.aborted) {
          abortEvents += 1;
          reject(new Error('aborted before inference wait'));
          return;
        }
        signal?.addEventListener(
          'abort',
          () => {
            abortEvents += 1;
            reject(new Error('aborted by manual stop'));
          },
          { once: true }
        );
      });
    },
  };
  const engine = new FluxEngine({
    provider,
    tools: emptyTools(),
    maxConcurrency: 2,
    enableQuiescenceGuard: true,
    quiet: true,
    traceFilePath: null,
  });
  engine.startIntent('Begin work to stop');
  await waitUntil(() => activeWaiters === 2 && engine.getStatus().queueLength >= 2);
  const originalPlan = engine.blackboard.getActiveEntries().find((entry) => entry.type === 'plan_anchor');
  const originalSurface = engine.getSnapshot().surfaces.passed[0];
  assert.ok(originalPlan);
  assert.ok(originalSurface);

  const beforeStop = Date.now();
  const result = engine.stop('user_button');
  assert.equal(result.stopped, true);
  assert.equal(result.abortedThoughts, 2);
  assert.ok(result.droppedQueued >= 2);
  assert.ok(Date.now() - beforeStop < 100);
  await engine.waitForQuiescence(1000);

  assert.equal(abortEvents, 2);
  assert.equal(guardCalls, 0);
  assert.equal(engine.getTraceEvents().filter((event) => event.type === 'THOUGHT_ERROR').length, 0);
  assert.equal(engine.blackboard.getActiveEntries().filter((entry) => entry.type === 'system_error').length, 0);
  assert.ok(engine.getTraceEvents().some((event) => event.type === 'ENGINE_STOPPED'));
  assert.ok(engine.getTraceEvents().some((event) => event.type === 'ENGINE_QUIESCENT'));
  const snapshot = engine.getSnapshot();
  assert.equal(snapshot.isStopped, true);
  assert.equal(snapshot.isQuiescent, true);
  assert.ok(snapshot.blackboard.allEntries.some((entry) => entry.id === originalPlan.id));
  assert.ok(snapshot.surfaces.passed.some((output) => output.id === originalSurface.id));
  engine.dispose();
});

addCheck('Manual stop cancels tool waiters and suppresses late tool results', async () => {
  let toolFinished = false;
  const tools = new ToolRegistry();
  tools.register({
    name: 'slow_tool',
    description: 'slow deterministic test tool',
    effect: 'read',
    parametersSchema: { type: 'object' },
    async execute() {
      await delay(500);
      toolFinished = true;
      return 'late tool output';
    },
  });
  const provider: LLMProvider = {
    name: 'SlowToolProvider',
    async infer(): Promise<ThoughtAction[]> {
      return [
        {
          type: 'dispatch_tool',
          toolName: 'slow_tool',
          args: {},
          energy: 0,
          relayFocusPrompt: 'analyze slow tool result',
        },
      ];
    },
  };
  const engine = new FluxEngine({
    provider,
    tools,
    unlimitedEnergy: true,
    quiet: true,
    traceFilePath: null,
  });
  engine.startIntent('Call slow tool');
  await waitUntil(() => engine.getStatus().activeTools === 1);
  const pending = engine.blackboard.getActiveEntries().find((entry) => entry.type === 'pending_tool');
  assert.ok(pending);

  const result = engine.stop('cancel slow tool');
  assert.equal(result.cancelledTools, 1);
  assert.equal(engine.blackboard.isSuperseded(pending.id), true);
  assert.equal(engine.getSnapshot().isQuiescent, true);
  await engine.waitForQuiescence(100);
  await delay(550);

  assert.equal(toolFinished, true);
  assert.equal(engine.blackboard.getAllEntries().filter((entry) => entry.type === 'tool_result').length, 0);
  assert.equal(engine.getStatus().totalThoughtsExecuted, 1);
  assert.equal(engine.getSnapshot().inFlightTools.length, 0);
  engine.dispose();
});

addCheck('Post-stop user input resumes with prior Blackboard memory and a fresh signal', async () => {
  let blockedSignal: AbortSignal | undefined;
  let resumedSawMemory = false;
  let resumedSignalWasFresh = false;
  let guardCalls = 0;
  const provider: LLMProvider = {
    name: 'ResumeProvider',
    async infer(packet, slice, _tools, signal): Promise<ThoughtAction[]> {
      if (packet.focusPrompt.includes('same-epoch guard')) {
        return [{ type: 'write_board', entryType: 'fact', content: 'Unsurfaced same-epoch evidence', tags: ['fact'] }];
      }
      if (packet.parentId === 'resonance:quiescence_synthesis') {
        guardCalls += 1;
      }
      if (packet.parentId === null && packet.contextTags.includes('root_intent')) {
        return [
          { type: 'write_board', entryType: 'plan_anchor', content: 'Prior plan', tags: ['plan'] },
          { type: 'write_board', entryType: 'fact', content: 'Prior fact', tags: ['fact'] },
          { type: 'surface', message: 'Prior surface', urgency: 'milestone' },
          { type: 'spawn', focusPrompt: 'wait for manual stop', contextTags: ['waiting'], energy: 30 },
        ];
      }
      if (packet.contextTags.includes('waiting')) {
        blockedSignal = signal;
        return new Promise<ThoughtAction[]>((_resolve, reject) => {
          signal?.addEventListener('abort', () => reject(new Error('stopped')), { once: true });
        });
      }
      if (packet.contextTags.includes('user_impulse')) {
        resumedSawMemory = ['plan_anchor', 'surface_log', 'fact'].every((type) =>
          slice.some((entry) => entry.type === type)
        );
        resumedSignalWasFresh = Boolean(signal && !signal.aborted && signal !== blockedSignal);
        return [{ type: 'surface', message: 'Continued and completed', urgency: 'final' }];
      }
      return [];
    },
  };
  const engine = new FluxEngine({
    provider,
    tools: emptyTools(),
    enableQuiescenceGuard: true,
    quiet: true,
    traceFilePath: null,
  });
  engine.startIntent('Begin resumable task');
  await waitUntil(() => Boolean(blockedSignal));
  const stoppedEpoch = engine.blackboard.getEpoch();
  engine.stop('pause before continuation');
  await engine.waitForQuiescence(1000);
  assert.equal(engine.getSnapshot().isStopped, true);

  const guardCallsBeforeSameEpochRestart = guardCalls;
  engine.startIntent('same-epoch guard');
  await engine.waitForQuiescence(1000);
  assert.ok(guardCalls > guardCallsBeforeSameEpochRestart);
  const resumed = engine.injectUserInput('换个方向继续', 60);
  assert.equal(resumed.deduplicated, false);
  assert.ok(resumed.epoch > stoppedEpoch);
  await engine.waitForQuiescence(1000);
  assert.equal(engine.getSnapshot().isStopped, false);
  assert.equal(resumedSawMemory, true);
  assert.equal(resumedSignalWasFresh, true);
  assert.ok(engine.getSnapshot().surfaces.passed.some((output) => output.message === 'Continued and completed'));

  engine.dispose();
});

addCheck('Quiescent stop is idempotent and emits no stop event', async () => {
  const engine = new FluxEngine({
    provider: { name: 'IdleProvider', async infer() { return []; } },
    tools: emptyTools(),
    quiet: true,
    traceFilePath: null,
  });
  engine.startIntent('Finish immediately');
  await engine.waitForQuiescence(1000);
  const before = engine.getTraceEvents().length;
  const result = engine.stop();
  assert.deepEqual(result, {
    stopped: false,
    epoch: engine.blackboard.getEpoch(),
    abortedThoughts: 0,
    droppedQueued: 0,
    cancelledTools: 0,
  });
  assert.equal(engine.getTraceEvents().length, before);
  assert.equal(engine.getTraceEvents().some((event) => event.type === 'ENGINE_STOPPED'), false);
  engine.dispose();
});

addCheck('WebSocket unlimited-energy start, manual stop, and impulse recovery', async () => {
  const originalCwd = process.cwd();
  const isolatedCwd = fs.mkdtempSync(path.join(os.tmpdir(), 'flux-mind-v13-server-'));
  let server: ReturnType<typeof createFluxServer> | undefined;
  let socket: WebSocket | undefined;
  try {
    process.chdir(isolatedCwd);
    server = createFluxServer({
      port: 0,
      quiet: true,
      traceFilePath: null,
      workspaceRoot: originalCwd,
      maxSessionEnergy: 50,
    });
    const port = await server.start();
    process.chdir(originalCwd);
    socket = new WebSocket(`ws://127.0.0.1:${port}/ws`);
    const messages: WsServerMessage[] = [];
    socket.on('message', (data) => {
      try {
        messages.push(JSON.parse(data.toString()) as WsServerMessage);
      } catch {
        // Ignore malformed test frames and let the expectation time out.
      }
    });
    await new Promise<void>((resolve, reject) => {
      socket?.once('open', resolve);
      socket?.once('error', reject);
    });
    const waitMessage = async (
      predicate: (message: WsServerMessage) => boolean,
      timeoutMs = 4000
    ): Promise<WsServerMessage> => {
      await waitUntil(() => messages.some(predicate), timeoutMs);
      const found = messages.find(predicate);
      assert.ok(found);
      return found;
    };

    socket.send(
      JSON.stringify({
        type: 'start',
        prompt: 'WebSocket stop protocol test',
        mode: 'mock',
        scenario: 's1',
        unlimitedEnergy: true,
        timeScale: 10,
      })
    );
    const startedSnapshot = await waitMessage(
      (message) =>
        message.type === 'state_snapshot' && message.snapshot.energyLedger.unlimitedEnergy === true
    );
    assert.equal(startedSnapshot.type, 'state_snapshot');
    await waitMessage(
      (message) => message.type === 'trace' && message.event.type === 'THOUGHT_START'
    );
    socket.send(JSON.stringify({ type: 'stop' }));
    const stoppedTrace = await waitMessage(
      (message) => message.type === 'trace' && message.event.type === 'ENGINE_STOPPED'
    );
    assert.equal(stoppedTrace.type, 'trace');
    assert.ok((stoppedTrace.event.data?.abortedThoughts as number) >= 1);
    const stoppedSnapshot = await waitMessage(
      (message) => message.type === 'state_snapshot' && message.snapshot.isStopped
    );
    assert.equal(stoppedSnapshot.type, 'state_snapshot');

    const previousEpoch = stoppedSnapshot.snapshot.epoch;
    socket.send(JSON.stringify({ type: 'impulse', text: '继续' }));
    const resumedTrace = await waitMessage(
      (message) =>
        message.type === 'trace' &&
        message.event.type === 'EPOCH_BUMP' &&
        message.event.epoch > previousEpoch
    );
    assert.equal(resumedTrace.type, 'trace');
    const resumedSnapshot = await waitMessage(
      (message) =>
        message.type === 'state_snapshot' &&
        message.snapshot.epoch > previousEpoch &&
        !message.snapshot.isStopped
    );
    assert.equal(resumedSnapshot.type, 'state_snapshot');
  } finally {
    if (socket && socket.readyState !== WebSocket.CLOSED) {
      socket.close();
      await new Promise<void>((resolve) => socket?.once('close', resolve));
    }
    if (server) await server.close();
    process.chdir(originalCwd);
    fs.rmSync(isolatedCwd, { recursive: true, force: true });
  }
});

addCheck('Unlimited prompt and parser honor optional allocation energy', async () => {
  const provider = new OpenAICompatProvider({ apiKey: 'unused-test-key' });
  const prompt = provider.previewSystemPrompt([], true);
  assert.ok(prompt.includes('Unlimited Energy Mode (无限能量模式)'));
  assert.ok(prompt.includes('no budget ceiling'));
  assert.ok(prompt.includes('energy is optional in unlimited mode'));
  assert.equal(prompt.includes('C_think'), false);
  assert.equal(prompt.includes('E_rem'), false);

  const raw = JSON.stringify([
    { type: 'spawn', focusPrompt: 'missing energy child' },
    { type: 'dispatch_tool', toolName: 'read_tool', args: {}, relayFocusPrompt: 'relay' },
  ]);
  const unlimited = parseThoughtActions(raw, { unlimitedEnergy: true });
  assert.equal(unlimited.length, 2);
  assert.ok(unlimited.every((action) => action.type === 'spawn' || action.type === 'dispatch_tool'));
  assert.deepEqual(
    unlimited.map((action) => (action.type === 'spawn' || action.type === 'dispatch_tool' ? action.energy : null)),
    [100, 100]
  );
  const finite = parseThoughtActions(raw, { unlimitedEnergy: false });
  assert.equal(finite.some((action) => action.type === 'spawn' || action.type === 'dispatch_tool'), false);
});

async function main(): Promise<void> {
  const failures: Array<{ name: string; error: unknown }> = [];
  for (const check of checks) {
    try {
      await check.run();
      process.stdout.write(`PASS ${check.name}\n`);
    } catch (error) {
      failures.push({ name: check.name, error });
      process.stderr.write(`FAIL ${check.name}: ${error instanceof Error ? error.stack ?? error.message : String(error)}\n`);
    }
  }
  process.stdout.write(`\n${checks.length - failures.length}/${checks.length} v1.3 checks passed\n`);
  if (failures.length > 0) process.exitCode = 1;
}

void main();
