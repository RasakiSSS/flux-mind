import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
import { once } from 'node:events';
import { setTimeout as delay } from 'node:timers/promises';
import { WebSocket } from 'ws';
import { FluxEngine, OpenAICompatProvider, ToolRegistry, createFluxServer, loadDotEnv } from './index.js';
import type {
  FluxEngineOptions, LLMInferInput, LLMInferOutput, LLMToolCall, ToolDefinition,
  TraceEventType, WsServerMessage,
} from './index.js';

type Infer = (input: LLMInferInput, signal?: AbortSignal) => LLMInferOutput | Promise<LLMInferOutput>;
const options = { quiet: true, traceFilePath: null, unlimitedEnergy: true };
function engine(infer: Infer, extra: Partial<FluxEngineOptions> = {}) {
  return new FluxEngine({ ...options, provider: { name: 'script', async inferStep(i, s) { return infer(i, s); } }, ...extra });
}
let seq = 0;
const call = (name: string, args: Record<string, unknown> = {}): LLMToolCall => ({ id: 'c' + ++seq, name, args });
const calls = (...toolCalls: LLMToolCall[]) => ({ content: '', toolCalls });
const reply = (content: string) => ({ content, toolCalls: [] });
const fact = (content: string, tags?: string[]) => call('write_board', { entryType: 'fact', content, tags });
const fork = (focusPrompt: string) => call('spawn', { focusPrompt });
const die = () => call('die');
const events = (e: FluxEngine, type: TraceEventType) => e.getTraceEvents().filter(t => t.type === type);
function registry(execute: ToolDefinition['execute'], effect: ToolDefinition['effect'] = 'read') {
  const tools = new ToolRegistry();
  tools.register({ name: 'probe', description: 'offline probe', parametersSchema: { type: 'object' }, effect, execute });
  return tools;
}
async function run(e: FluxEngine, energy = 100) {
  e.startIntent('investigate', energy);
  await e.waitForQuiescence(4000);
  assert.deepEqual(events(e, 'THOUGHT_ERROR'), []);
  return e.getSnapshot();
}
async function check(name: string, test: () => Promise<void>) {
  await test();
  console.log('[PASS]', name);
}

await check('One-step chat and explicit probe', async () => {
  const e = engine(() => reply('hello'));
  const snapshot = await run(e);
  assert.equal(snapshot.surfaces.passed[0]?.message, 'hello');
  assert.equal(events(e, 'THOUGHT_DIE')[0]?.data?.scratchpadClearedMessages, 2);
  const probe = engine(() => calls(fact('found'), call('die', { summary: 'redundant' })));
  const board = (await run(probe)).blackboard.activeEntries;
  assert.deepEqual(board.slice(1).map(b => b.content), ['found']);
  assert.equal(events(probe, 'THOUGHT_DIE')[0]?.data?.stepsExecuted, 1);
});

await check('Five-step private history, ordered tool results and GC', async () => {
  const history: LLMInferInput[] = [];
  const e = engine(i => {
    history.push(i);
    return i.step < 5 ? { content: 'private reasoning', toolCalls: [call('probe', { n: i.step }), call('wake', { targetId: 'none' })] }
      : calls(call('die', { summary: 'distilled' }));
  }, { tools: registry(async args => 'read ' + args.n) });
  const snap = await run(e);
  assert.deepEqual(history.map(i => i.messages.length), [1, 4, 7, 10, 13]);
  assert.deepEqual(history[4]!.messages.slice(-2).map(m => m.content), ['read 4', 'No sleeping fiber matching none']);
  assert.equal(events(e, 'THOUGHT_DIE')[0]?.data?.scratchpadClearedMessages, 15);
  assert.equal(snap.blackboard.activeEntries.at(-1)?.content, 'distilled');
  assert(!JSON.stringify(snap).includes('private reasoning'));
  assert.equal(snap.blackboard.activeEntries.filter(b => b.type === 'tool_result').length, 4);
});

await check('Four immutable inference prefixes with sibling and Epoch tail deltas', async () => {
  const inputs: LLMInferInput[] = [];
  const e = engine(i => {
    if (i.packet.id === 'T2') return reply('sibling evidence');
    if (i.packet.role === 'steering') return calls(die());
    inputs.push(i);
    if (i.step === 1) return calls(fork('research'));
    if (i.step === 2) e.injectUserInput('pivot now');
    return i.step === 4 ? reply('done') : calls(fact('own'));
  }, { maxConcurrency: 1, defaultMaxSteps: 4 });
  await run(e);
  assert.equal(inputs.length, 4);
  inputs.slice(1).forEach((i, k) => {
    const prefix = inputs[k]!.messages;
    assert.equal(JSON.stringify(i.messages.slice(0, prefix.length)), JSON.stringify(prefix));
    assert.equal(i.messages.at(-1)?.role, 'user');
  });
  assert.match(inputs[1]!.messages.at(-1)!.content, /sibling evidence/);
  assert.match(inputs[2]!.messages.at(-1)!.content, /pivot now/);
  assert.equal(inputs[2]!.packet.observedEpoch, 2);
  assert.match(inputs[3]!.messages.at(-1)!.content, /Last step/);
});

await check('Parent step two overlaps child step one', async () => {
  let active = 0;
  let peak = 0;
  const e = engine(async i => {
    if (i.packet.id === 'T1' && i.step === 1) return calls(fork('research'));
    peak = Math.max(peak, ++active);
    await delay(20);
    active--;
    return calls(die());
  }, { maxConcurrency: 2 });
  await run(e);
  assert.equal(peak, 2);
});

await check('Two parents release both slots for two children and join', async () => {
  let peak = 0;
  const e = engine(async ({ packet: p, step }) => {
    if (p.id === 'T1') return calls(fork('left'), fork('right'), die());
    if (p.id === 'T2' || p.id === 'T3') {
      return step === 1 ? calls(fork('child ' + p.id), call('sleep', { waitForFibers: ['T4', 'T5'] })) : calls(die());
    }
    await delay(5);
    const snap = e.getSnapshot();
    if (snap.sleepingThoughts.length === 2) peak = Math.max(peak, snap.activeThoughts.length);
    return calls(die());
  }, { maxConcurrency: 2 });
  await run(e);
  assert.equal(peak, 2);
  assert.deepEqual(events(e, 'FIBER_WAKE').map(t => t.data?.wakeReason), ['children_completed', 'children_completed']);
  assert.equal(events(e, 'FIBER_STEP').length, 2);
});

await check('Tag, manual role, timer and already-completed wake paths', async () => {
  for (const reason of ['tag_match', 'manual_wake', 'timeout', 'children_completed']) {
    const e = engine(({ packet: p, step, messages }) => {
      if (p.parentId) return calls(reason === 'tag_match' ? fact('fresh', ['ready']) :
        call('wake', { targetId: 'coordinator', message: 'manual note' }), die());
      if (step === 2) return reply(messages.at(-1)!.content);
      if (reason === 'timeout') return calls(call('sleep', { timeoutMs: 10 }));
      if (reason === 'children_completed') return calls(call('sleep', { waitForFibers: ['gone'] }));
      return calls(fork('notify'), call('sleep', { wakeOnTags: [' READY '] }));
    }, { maxConcurrency: 1 });
    const snap = await run(e);
    assert.equal(events(e, 'FIBER_WAKE')[0]?.data?.wakeReason, reason);
    assert(snap.surfaces.passed[0]?.message.includes(reason === 'manual_wake' ? 'manual note' : reason));
  }
});

await check('Orphaned sleep wakes once at idle', async () => {
  const e = engine(i => i.packet.parentId ? calls(die()) : i.step === 1 ?
    calls(fork('quiet'), call('sleep', { wakeOnTags: ['never_written'] })) : reply('finished'));
  await run(e);
  assert.deepEqual(events(e, 'FIBER_WAKE').map(t => t.data?.wakeReason), ['quiescence_fallback']);
});

await check('Mid-inference stale control and write interception with live pivot', async () => {
  let writes = 0;
  const e = engine(i => {
    if (i.packet.role === 'steering') return calls(die());
    if (i.step === 1) return calls(fact('first'));
    if (i.step === 2) {
      e.injectUserInput('cancel write');
      return calls(call('write_board', { entryType: 'plan_anchor', content: 'obsolete' }),
        call('probe'), call('surface', { message: 'obsolete' }), die());
    }
    assert.match(i.messages.at(-1)!.content, /cancel write/);
    assert(i.messages.some(m => m.role === 'tool' && m.content.includes('KERNEL_EPOCH_GUARD')));
    return reply('revised');
  }, { tools: registry(async () => String(++writes), 'write') });
  const snap = await run(e);
  assert.equal(writes, 0);
  assert.equal(events(e, 'TOOL_BLOCKED_STALE_WRITE').length, 1);
  assert.equal(events(e, 'BOARD_BLOCKED_STALE_CONTROL').length, 1);
  assert.equal(snap.surfaces.blocked[0]?.reason, 'stale_epoch');
  assert.equal(snap.surfaces.passed[0]?.message, 'revised');
});

await check('Last-step stale write creates a funded review fiber', async () => {
  let executed = false;
  const e = engine(i => {
    if (i.packet.role === 'steering') return calls(die());
    if (i.packet.role === 'review') return reply('review complete');
    e.injectUserInput('halt');
    return calls(call('probe'), die());
  }, { unlimitedEnergy: false, defaultMaxSteps: 1,
    tools: registry(async () => { executed = true; return 'unexpected'; }, 'write') });
  const snap = await run(e, 10);
  assert(!executed);
  assert(snap.blackboard.activeEntries.some(b => b.content === 'review complete'));
  assert.equal(events(e, 'THOUGHT_START').filter(t => t.data?.role === 'review').length, 1);
});

await check('Sleeping coordinator receives user impulse and fresh steering runs', async () => {
  const e = engine(i => {
    if (i.packet.role === 'steering') return reply('acknowledged');
    if (i.step === 1) return calls(call('sleep', { wakeOnTags: ['user_impulse'], timeoutMs: 5000 }));
    assert.match(i.messages.at(-1)!.content, /change course/);
    return calls(die());
  });
  e.onTrace(t => {
    if (t.type === 'FIBER_SLEEP') queueMicrotask(() => e.injectUserInput('change course'));
  });
  const snap = await run(e);
  assert.equal(events(e, 'FIBER_WAKE')[0]?.data?.wokenBy, 'user');
  assert.equal(snap.surfaces.passed[0]?.message, 'acknowledged');
});

await check('TTL and finite versus unlimited inference budgets', async () => {
  for (const [unlimitedEnergy, expected] of [[true, 22], [false, 3]] as const) {
    const e = engine(() => calls(fact('repeat')), { unlimitedEnergy, defaultMaxSteps: 22, cThink: 10 });
    await run(e, 30);
    const data = events(e, 'THOUGHT_DIE')[0]!.data!;
    assert.equal(data.stepsExecuted, expected);
    assert.equal(data.thinkCost, unlimitedEnergy ? 0 : 10);
    assert(Number(data.scratchpadClearedMessages) > expected);
    assert.equal(events(e, 'ENERGY_DROP').length, unlimitedEnergy ? 0 : 1);
  }
});

await check('Stop running, waiting and sleeping fibers, then continue from memory', async () => {
  let aborted = 0;
  const wait = (signal?: AbortSignal) => new Promise<string>(resolve => {
    signal!.addEventListener('abort', () => { aborted++; resolve('late'); }, { once: true });
  });
  const e = engine(async (i, signal) => {
    if (i.packet.role === 'steering') return reply('continued');
    if (i.packet.id === 'T1') return calls(fact('keep'), fork('worker'), fork('tool'), call('sleep', { timeoutMs: 30000 }));
    return i.packet.id === 'T2' ? reply(await wait(signal)) : calls(call('probe'));
  }, { tools: registry((_, signal) => wait(signal)) });
  e.startIntent('stop me');
  await delay(10);
  assert.equal(e.getSnapshot().sleepingThoughts.length, 1);
  assert.equal(e.stop().cancelledTools, 1);
  assert.equal(aborted, 2);
  assert.equal(e.getSnapshot().sleepingThoughts.length, 0);
  e.injectUserInput('continue');
  await e.waitForQuiescence(1000);
  const snap = e.getSnapshot();
  assert(!snap.isStopped && snap.blackboard.activeEntries.some(b => b.content === 'keep'));
  assert(!snap.blackboard.activeEntries.some(b => b.type === 'pending_tool' || b.content === 'late'));
  assert.equal(snap.surfaces.passed[0]?.message, 'continued');
});

await check('Native OpenAI requests, argument repair, retry, timeout and abort', async () => {
  const requests: string[] = [];
  let hang = false;
  const server = http.createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    requests.push(body);
    if (hang) return;
    if (requests.length === 1) { res.writeHead(500).end(); return; }
    const message = requests.length === 2 ? { content: null, tool_calls: [{
      id: 'abc', type: 'function', function: { name: 'write_board',
        arguments: '{"entryType":"fact","content":"line1\nline2,}",}' },
    }] } : { content: 'done' };
    res.end(JSON.stringify({ choices: [{ message }] }));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const addr = server.address();
    assert(addr && typeof addr !== 'string');
    const config = { apiKey: 'offline', baseUrl: 'http://127.0.0.1:' + addr.port,
      instructions: 'Custom directive', retryBaseDelayMs: 20, timeoutRetries: 0, timeoutMs: 2000 };
    const provider = new OpenAICompatProvider(config);
    let input!: LLMInferInput;
    const e = engine(i => { input = i; return provider.inferStep(i); });
    const snap = await run(e);
    assert.equal(requests.length, 3);
    assert.equal(requests[0], requests[1]);
    const { messages, tools } = JSON.parse(requests[2]!);
    assert.equal(tools.length, 6);
    assert.equal(tools[0].type, 'function');
    assert.equal(tools[0].function.parameters.type, 'object');
    assert.match(messages[0].content, /Custom directive/);
    assert.doesNotMatch(messages[0].content, /ws_/);
    assert.equal(messages[2].tool_calls[0].id, 'abc');
    assert.equal(messages[2].content, null);
    assert.equal(messages[3].role, 'tool');
    assert.equal(messages[3].tool_call_id, 'abc');
    assert(snap.blackboard.activeEntries.some(b => b.content === 'line1\nline2,}'));
    assert.equal(snap.surfaces.passed[0]?.message, 'done');
    hang = true;
    const short = new OpenAICompatProvider({ ...config, timeoutMs: 100 });
    await assert.rejects(short.inferStep(input), /timed out/);
    assert.equal(requests.length, 4);
    const controller = new AbortController();
    const pending = provider.inferStep(input, controller.signal);
    controller.abort();
    await assert.rejects(pending, /aborted/);
  } finally {
    server.closeAllConnections();
    server.close();
  }
});

await check('Compiled ESM, isolated listeners, hydration and monotonic cursor', async () => {
  const sdk = await import('../dist/index.js');
  const devtools = await import('../dist/server.js');
  assert.equal(sdk.createFluxServer, devtools.createFluxServer);
  const provider = { name: 'esm', async inferStep() { return reply('ok'); } };
  const e = new sdk.FluxEngine({ ...options, provider });
  let traces = 0;
  let surfaces = 0;
  const throws = () => { throw new Error('subscriber'); };
  e.onTrace(throws);
  e.onSurface(throws);
  e.onTrace(() => traces++);
  e.onSurface(() => surfaces++);
  e.startIntent('hydrate');
  await e.waitForQuiescence(1000);
  assert(traces > 1 && surfaces === 1);
  const restored = new sdk.FluxEngine({ ...options, provider });
  restored.importBlackboard(e.exportBlackboard());
  assert.deepEqual(restored.exportBlackboard(), e.exportBlackboard());
  const b = restored.blackboard;
  const cursor = b.getLatestWriteSeq();
  assert.equal(cursor, b.getAllEntries().length);
  for (const content of ['old', 'new']) b.write({ type: 'plan_anchor', content, createdBy: 'a', tags: ['plan'] });
  const tail = b.getEntriesSince(cursor);
  assert.deepEqual(tail.map(x => x.seq), [cursor + 2]);
  tail[0]!.entry.tags.push('mutation');
  assert.deepEqual(b.getEntriesSince(cursor)[0]?.entry.tags, ['plan']);
});

await check('Studio WebSocket snapshots, events, attachEngine and stop', async () => {
  const server = createFluxServer({ port: 0, host: '127.0.0.1', traceFilePath: null, quiet: true,
    createEngine: () => engine(i => i.step === 1 ? calls(call('sleep', { timeoutMs: 50 })) : reply('awake')) });
  const port = await server.start();
  const ws = new WebSocket('ws://127.0.0.1:' + port + '/ws');
  const received: WsServerMessage[] = [];
  ws.on('message', raw => received.push(JSON.parse(raw.toString())));
  const until = async (predicate: (m: WsServerMessage) => boolean) => {
    const start = Date.now();
    while (!received.some(predicate)) {
      if (Date.now() - start > 3000) throw new Error('WS timeout ' + JSON.stringify(received.slice(-1)));
      await delay(5);
    }
  };
  const attached = engine(() => calls(call('sleep', { timeoutMs: 30000 })));
  try {
    await once(ws, 'open');
    await until(m => m.type === 'state_snapshot' && m.snapshot.mode === 'idle' && !m.snapshot.sleepingThoughts.length);
    ws.send(JSON.stringify({ type: 'start', mode: 'mock', scenario: 's1', prompt: 'round trip' }));
    await until(m => m.type === 'surface' && m.output.message === 'awake');
    for (const type of ['FIBER_SLEEP', 'FIBER_WAKE', 'FIBER_STEP']) {
      assert(received.some(m => m.type === 'trace' && m.event.type === type));
    }
    assert(received.some(m => m.type === 'state_snapshot' && m.snapshot.sleepingThoughts.length === 1));
    const detach = server.attachEngine(attached);
    attached.startIntent('pause');
    await until(m => m.type === 'state_snapshot' && m.snapshot.mode === 'live' && m.snapshot.sleepingThoughts.length === 1);
    ws.send(JSON.stringify({ type: 'stop' }));
    await until(m => m.type === 'state_snapshot' && m.snapshot.isStopped && !m.snapshot.sleepingThoughts.length);
    assert(attached.getStatus().isStopped);
    detach();
    assert.equal(server.getEngine(), null);
    assert(!attached.isDisposed());
    assert(!received.some(m => m.type === 'error'));
  } finally {
    attached.dispose();
    ws.terminate();
    await server.close();
  }
});

await check('loadDotEnv parses UTF-8 BOM, CRLF, quotes, export prefix, and respects non-empty overrides', async () => {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'flux-dotenv-'));
  const file = path.join(tmpDir, 'fixture.env');
  const keys = ['FLUX_TEST_DOTENV_FIRST', 'FLUX_TEST_DOTENV_EMPTY', 'FLUX_TEST_DOTENV_KEEP'];
  const previous = keys.map(key => process.env[key]);
  try {
    delete process.env.FLUX_TEST_DOTENV_FIRST;
    process.env.FLUX_TEST_DOTENV_EMPTY = '';
    process.env.FLUX_TEST_DOTENV_KEEP = 'existing';
    assert.equal(loadDotEnv(file), false);
    fs.writeFileSync(file, [
      '\uFEFFexport FLUX_TEST_DOTENV_FIRST = "你好=a=b"',
      '',
      '  # ignored',
      " FLUX_TEST_DOTENV_EMPTY = '  filled  ' ",
      'FLUX_TEST_DOTENV_KEEP=ignored',
    ].join('\r\n'), 'utf8');
    assert.equal(loadDotEnv(file), true);
    assert.equal(process.env.FLUX_TEST_DOTENV_FIRST, '你好=a=b');
    assert.equal(process.env.FLUX_TEST_DOTENV_EMPTY, '  filled  ');
    assert.equal(process.env.FLUX_TEST_DOTENV_KEEP, 'existing');
  } finally {
    keys.forEach((key, i) => {
      const value = previous[i];
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    });
    fs.rmSync(tmpDir, { recursive: true, force: true });
  }
});
