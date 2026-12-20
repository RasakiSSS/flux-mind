import assert from 'node:assert/strict';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { WebSocket } from 'ws';
import { FluxEngine, OpenAICompatProvider, ToolRegistry, createFluxServer } from './index.js';
import type {
  BlackboardEntry, CreateEngineParams, LLMProvider, SurfaceOutput, TraceEvent, WsServerMessage,
} from './index.js';

const silent = { quiet: true, traceFilePath: null };
const provider: LLMProvider = {
  name: 'one-hop',
  async infer(packet) {
    return [{ type: 'surface', message: packet.baseEpoch === 1 ? 'First result' : '继续完成', urgency: 'final' }];
  },
};

async function compiledPackage() {
  const sdk = await import('../dist/index.js');
  const server = await import('../dist/server.js');
  for (const key of [
    'FluxEngine', 'ToolRunner', 'Blackboard', 'ToolRegistry', 'ResonanceEngine', 'SurfaceGate',
    'OpenAICompatProvider', 'parseThoughtActions', 'createFluxServer', 'createWorkspaceTools',
    'canonicalizeArgs', 'clampTimeScale', 'bigramDiceSimilarity',
  ] as const) assert.equal(typeof sdk[key], 'function', key);
  assert.equal(sdk.createFluxServer, server.createFluxServer);
  const engine = new sdk.FluxEngine({ ...silent, tools: new sdk.ToolRegistry(), provider });
  engine.startIntent('One hop');
  await engine.waitForQuiescence(3000);
  assert.equal(engine.getStatus().totalThoughtsExecuted, 1);
  assert.equal(engine.getSnapshot().surfaces.passed.length, 1);
  engine.dispose();
}

async function hydration() {
  const engine = new FluxEngine({
    ...silent, tools: new ToolRegistry(),
    provider: {
      name: 'planner',
      async infer(packet) {
        return [
          { type: 'write_board', entryType: 'fact', content: 'evidence', tags: [] },
          { type: 'write_board', entryType: 'plan_anchor', content: 'step ' + packet.baseEpoch, tags: [] },
          { type: 'surface', message: packet.baseEpoch === 1 ? 'Started' : '第二阶段完成', urgency: 'final' },
        ];
      },
    },
  });
  const root = engine.startIntent('Plan');
  await engine.waitForQuiescence(3000);
  engine.injectUserInput('Next step');
  await engine.waitForQuiescence(3000);
  const state = engine.exportBlackboard();
  assert.equal(state.epoch, 2);
  for (const type of ['root_intent', 'user_impulse', 'plan_anchor', 'surface_log', 'fact']) {
    assert.ok(state.entries.some(entry => entry.type === type), type);
  }
  assert.ok(state.supersededIds.length);
  const seen: BlackboardEntry[] = [];
  const restored = new FluxEngine({
    ...silent, tools: new ToolRegistry(),
    provider: { name: 'resume', async infer(_, slice) { seen.push(...slice); return []; } },
  });
  restored.importBlackboard(JSON.parse(JSON.stringify(state)));
  assert.deepEqual(restored.exportBlackboard(), state);
  assert.equal(restored.getStatus().rootIntentId, root);
  assert.throws(() => restored.importBlackboard({ ...state, epoch: 0 }), /epoch/);
  assert.throws(() => restored.importBlackboard({ ...state, entries: state.entries.concat(state.entries) }), /duplicate/i);
  assert.deepEqual(restored.exportBlackboard(), state);
  restored.importBlackboard({ ...state, seq: 0, supersededIds: [...state.supersededIds, 'missing'] });
  state.entries[0]!.tags.push('mutated');
  assert.deepEqual(restored.exportBlackboard(), engine.exportBlackboard());
  const next = restored.blackboard.write({ type: 'fact', content: 'new', createdBy: 'test' });
  assert.equal(next.id, 'bb_' + (state.seq + 1));
  assert.equal(restored.injectUserInput('继续').epoch, 3);
  await restored.waitForQuiescence(3000);
  assert.ok(seen.some(entry => entry.type === 'plan_anchor' && entry.content === 'step 2'));
  assert.ok(seen.some(entry => entry.type === 'surface_log' && entry.content.includes('第二阶段完成')));
  engine.dispose();
  restored.dispose();
  assert.throws(() => restored.importBlackboard(state), /disposed/);
}

async function subscribers() {
  const traces: TraceEvent[] = [], received: TraceEvent[] = [];
  const surfaces: SurfaceOutput[] = [], passed: SurfaceOutput[] = [];
  const engine = new FluxEngine({
    ...silent, tools: new ToolRegistry(), provider,
    onTrace: event => traces.push(event), onSurface: output => surfaces.push(output),
  });
  let crashes = 0;
  const crash = () => { crashes++; throw new Error('listener crash'); };
  engine.onTrace(crash);
  engine.onSurface(crash);
  const offTrace = engine.onTrace(event => received.push(event));
  const offSurface = engine.onSurface(output => passed.push(output));
  engine.startIntent('First');
  await engine.waitForQuiescence(3000);
  assert.deepEqual(received, engine.getTraceEvents());
  assert.deepEqual(received, traces);
  assert.deepEqual(passed, surfaces);
  assert.equal(passed.length, 1);
  const count = received.length;
  offTrace();
  offSurface();
  engine.injectUserInput('Next');
  await engine.waitForQuiescence(3000);
  assert.deepEqual(traces, engine.getTraceEvents());
  assert.ok(traces.length > count);
  assert.equal(surfaces.length, 2);
  assert.equal(crashes, traces.length + surfaces.length);
  assert.equal(received.length, count);
  assert.equal(passed.length, 1);
  engine.dispose();
}

async function instructions() {
  const tools = new ToolRegistry();
  tools.register({
    name: 'ws_custom', description: 'custom', effect: 'read', parametersSchema: {}, async execute() { return 'ok'; },
  });
  const descriptors = tools.listDescriptors();
  const custom = new OpenAICompatProvider({ instructions: '  Cite evidence.  ', includeWorkspaceGuide: false });
  for (const unlimited of [false, true]) {
    const prompt = custom.previewSystemPrompt(descriptors, unlimited);
    assert.match(prompt, /One-Shot/);
    assert.match(prompt, /\nCite evidence\.\n\n可用动作 schema（只能输出纯 JSON 数组/);
    assert.match(prompt, /ws_custom/);
    assert.doesNotMatch(prompt, /工作区代码分析工具使用准则/);
  }
  assert.match(new OpenAICompatProvider().previewSystemPrompt(descriptors), /工作区代码分析工具使用准则/);
  assert.match(new OpenAICompatProvider({ includeWorkspaceGuide: true }).previewSystemPrompt(), /工作区代码分析工具使用准则/);
}

async function devtools() {
  const tools = new ToolRegistry();
  let calls = 0;
  tools.register({
    name: 'lookup', description: 'lookup', effect: 'read', parametersSchema: {},
    async execute() { calls++; return 'found'; },
  });
  const external = new FluxEngine({
    ...silent, tools,
    provider: {
      name: 'custom',
      async infer(packet, _, __, signal) {
        if (packet.baseEpoch > 1) {
          await once(signal!, 'abort');
          return [];
        }
        if (packet.parentId) return [{ type: 'surface', message: 'Lookup complete', urgency: 'final' }];
        return [{ type: 'dispatch_tool', toolName: 'lookup', args: {}, energy: 30, relayFocusPrompt: 'Report' }];
      },
    },
  });
  const created: FluxEngine[] = [];
  const requests: CreateEngineParams[] = [];
  const server = createFluxServer({
    ...silent, port: 0, engine: external,
    createEngine(params) {
      requests.push(params);
      const engine = new FluxEngine({ ...silent, tools, provider });
      if (created.length) engine.startIntent('Already started');
      created.push(engine);
      return engine;
    },
  });
  assert.equal(server.getEngine(), external);
  const port = await server.start();
  const ws = new WebSocket('ws://127.0.0.1:' + port + '/ws');
  const messages: WsServerMessage[] = [];
  ws.on('message', data => messages.push(JSON.parse(data.toString())));
  async function waitFor(predicate: (msg: WsServerMessage) => boolean) {
    const deadline = Date.now() + 4000;
    while (!messages.some(predicate)) {
      const error = messages.find(msg => msg.type === 'error');
      if (error) throw new Error(error.message);
      if (Date.now() > deadline) throw new Error('Missing WS message for ' + String(predicate));
      await delay(5);
    }
  }
  try {
    await once(ws, 'open');
    await waitFor(m => m.type === 'state_snapshot' && m.snapshot.mode === 'live');
    const detach = server.attachEngine(external);
    detach();
    await waitFor(m => m.type === 'state_snapshot' && m.snapshot.mode === 'idle');
    server.attachEngine(external);
    detach();
    assert.equal(server.getEngine(), external);
    const root = external.startIntent('Lookup');
    await waitFor(m => m.type === 'trace' && m.event.type === 'TOOL_DONE');
    await waitFor(m => m.type === 'surface' && m.output.message === 'Lookup complete');
    await waitFor(m => m.type === 'state_snapshot' && m.snapshot.rootIntentId === root && m.snapshot.isQuiescent);
    assert.equal(calls, 1);
    const entryId = external.exportBlackboard().entries.find(e => e.type === 'surface_log')!.id;
    ws.send(JSON.stringify({ type: 'supersede_entry', entryId }));
    await waitFor(m => m.type === 'trace' && m.event.type === 'BOARD_SUPERSEDE');
    assert.ok(external.blackboard.isSuperseded(entryId));
    external.injectUserInput('Hold');
    await waitFor(m => m.type === 'trace' && m.event.type === 'THOUGHT_START' && m.event.epoch === 2);
    ws.send(JSON.stringify({ type: 'stop' }));
    await waitFor(m => m.type === 'state_snapshot' && m.snapshot.isStopped);
    assert.equal(external.getStatus().isStopped, true);

    for (const prompt of ['Factory', 'Already started']) {
      ws.send(JSON.stringify({ type: 'start', mode: 'live', scenario: 's2', prompt, energy: 80 }));
      await waitFor(m => m.type === 'state_snapshot' && m.snapshot.isQuiescent &&
        m.snapshot.blackboard.allEntries.some(e => e.type === 'root_intent' && e.content === prompt));
      assert.deepEqual(requests.at(-1), {
        mode: 'live', scenario: 's2', prompt, timeScale: 1, unlimitedEnergy: false, initialEnergy: 80,
      });
      assert.equal(server.getEngine()!.getStatus().totalThoughtsExecuted, 1);
    }
    assert.ok(created[0]!.isDisposed());
    server.attachEngine(external);
    assert.ok(created[1]!.isDisposed());
  } finally {
    ws.terminate();
    await server.close();
  }
  assert.equal(external.isDisposed(), false);
  external.dispose();
}

for (const check of [compiledPackage, hydration, subscribers, instructions, devtools]) {
  await check();
  console.log('PASS v1.4 ' + check.name);
}
