import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mock } from 'node:test';
import { setImmediate as tick } from 'node:timers/promises';
import { WebSocketServer } from 'ws';
import { FluxEngine, type FluxEngineOptions } from './engine.js';
import { SurfaceGate } from './gate.js';
import { Blackboard } from './blackboard.js';
import { InMemoryWorkspace, ToolRegistry, createLiveDemoTools } from './tools.js';
import { OpenAICompatProvider, OpenAIResponsesProvider, AnthropicMessagesProvider, GeminiProvider, createLLMProvider } from './llm.js';
import { createFluxServer } from './server.js';
import { createZipBuffer, readZipBuffer, encodeSessionArchiveZip, decodeSessionArchiveZip } from './session.js';
import type { FiberStreamEvent, LLMStreamDelta, ContentPart, LLMInferInput, LLMInferOutput,
  LLMProvider, LLMToolCall, SpawnPriority, UserInputOptions, TraceEventType, WsServerMessage } from './types.js';

let checks = 0;
function check(label: string, condition: unknown) {
  assert.ok(condition, label);
  checks++;
}

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>(r => { resolve = r; });
  return { promise, resolve };
}

const action = (name: string, args: Record<string, unknown> = {}) => ({ name, args, id: name });
const spawn = (focusPrompt: string, priority?: SpawnPriority) => action('spawn', priority ? { focusPrompt, priority } : { focusPrompt });
const write = (entryType: string, content: string) => action('write_board', { entryType, content });
const surface = (message: string, urgency = 'final') => action('surface', { message, urgency });
const events = (engine: FluxEngine, type: TraceEventType) => engine.getTraceEvents().filter(e => e.type === type);
type Script = (input: LLMInferInput, signal?: AbortSignal) => LLMToolCall[] | string | Promise<LLMToolCall[] | string>;
function scenario(script: Script, energy: number | UserInputOptions = 100, options: Omit<FluxEngineOptions, 'provider'> = {}, parts?: ContentPart[]) {
  const inputs: LLMInferInput[] = [];
  const engine = new FluxEngine({ quiet: true, traceFilePath: null, ...options,
    provider: { name: 'offline', async inferStep(input, signal) {
      inputs.push(input);
      const result = await script(input, signal);
      return typeof result === 'string' ? { content: result, toolCalls: [], reasoning: 'analysis' } :
        { content: '', toolCalls: result };
    } },
  });
  engine.startIntent('test', typeof energy === 'number' ? { energy, parts } : energy);
  return { engine, inputs, async finish() {
    await engine.waitForQuiescence(2000);
    assert.equal(engine.getStatus().totalThoughtErrors, 0);
    return engine.getSnapshot();
  } };
}
const imagePart: ContentPart = { type: 'image_url', image_url: { url: 'data:image/png;base64,AAAA', detail: 'low' } };
const pdfPart: ContentPart = { type: 'input_file', input_file: {
  data: 'JVBE\nRg==', mimeType: 'application/pdf', filename: 'report.pdf',
} };
const pdfRef: ContentPart = { type: 'asset_ref', asset: {
  id: 'pdf', kind: 'file', mimeType: 'application/pdf', label: 'later', byteLength: 4, url: 'https://example.org/report.pdf',
} };
const files = scenario(() => 'done', {
  assets: [{ id: ' pdf ', kind: 'file', label: 'first', byteLength: 0 }, { id: 'other', kind: 'image' }],
  parts: [pdfRef, pdfPart],
});
const fileRoot = (await files.finish()).blackboard.activeEntries.find(e => e.type === 'root_intent');
assert.deepEqual(fileRoot?.assets, [
  { ...pdfRef.asset, label: 'first', byteLength: 0 },
  { id: 'other', kind: 'image' },
  { id: 'asset_1', kind: 'file', mimeType: 'application/pdf', label: 'report.pdf', byteLength: pdfPart.input_file.data.length },
], 'startIntent merges duplicate references in order and records native file metadata');

function envelope(input: LLMInferInput) {
  const content = input.messages[0]!.content;
  return JSON.parse(typeof content === 'string' ? content : content[0]?.type === 'text' ? content[0].text : '');
}

const huge = 'head' + 'x'.repeat(6000) + 'tail';
const tools = new ToolRegistry();
const slow = deferred<string>();
const fast = deferred<string>();
const receivedArgs: Record<string, unknown>[] = [];
const schema = { type: 'object', properties: { key: { type: 'string' } }, required: ['key'] };
tools.register({ name: 'lookup', effect: 'read', description: 'lookup', parametersSchema: schema,
  async execute(args) {
    receivedArgs.push(args);
    if (args.key === 'slow') return { output: await slow.promise, parts: [imagePart], assets: [{ id: 'img', kind: 'image' }] };
    if (args.key === 'fast') return fast.promise;
    return String(args.key);
  } });
const batch = scenario(({ packet }) => packet.incomingRelay ? '  finished  ' : [
  action('lookup', { key: 'slow', onResultFocus: 'one' }),
  action('lookup', { key: 'fast', onResultFocus: 'two' }),
], 100, { tools, maxConcurrency: 1, maxSliceEntries: 1 }, [imagePart]);
await tick();
const status = batch.engine.getStatus();
check('finite by default', !status.unlimitedEnergy && status.maxSessionEnergy === null);
check('zero held slots', status.activeThoughts === 0);
check('both submissions in flight', status.activeTools === 2 && receivedArgs.length === 2);
check('waiting for tools', !batch.engine.isQuiescent());
check('scratchpad released', events(batch.engine, 'THOUGHT_DIE')[0]?.data?.scratchpadClearedMessages === 2);
check('pending board', batch.engine.blackboard.getActiveEntries().filter(e => e.type === 'pending_tool').length === 2);
check('clean execution', receivedArgs.every(a => Object.keys(a).join() === 'key'));
check('clean dispatch', events(batch.engine, 'TOOL_DISPATCH').every(e => Object.keys(e.data!.args as object).join() === 'key'));
check('original schema untouched', Object.keys(schema.properties).join() === 'key');
const first = batch.inputs[0]!;
check('native tools', first.tools.map(t => t.name).join() === 'write_board,surface,spawn,lookup');
const spawnProps = first.tools[2]!.parametersSchema.properties as Record<string, { enum?: string[] }>;
check('spawn priority schema', spawnProps.priority?.enum?.join() === 'high,normal,low' && !('energy' in spawnProps));
check('only focus added to lookup', Object.keys(first.tools[3]!.parametersSchema.properties as object).sort().join() === 'key,onResultFocus');
check('initial media', Array.isArray(first.messages[0]?.content) && first.messages[0].content.length === 2);
check('base metabolism', envelope(first).thought.remainingEnergyAfterThink === 90);
fast.resolve('quick');
await tick();
check('immediate result', batch.engine.blackboard.getActiveEntries().some(e => e.type === 'tool_result' && e.content === 'quick'));
check('barrier waits for slow result', batch.inputs.length === 1 && batch.engine.getStatus().activeTools === 1);
slow.resolve(huge);
const snapshot = await batch.finish();
const second = batch.inputs[1]!;
const incoming = envelope(second);
check('only one successor', batch.inputs.length === 2 && second.packet.parentId === 'T1');
check('stateless calls', batch.inputs.every(i => i.step === 1 && i.maxSteps === 1 && i.messages.length === 1 && i.messages[0]?.role === 'user'));
check('stable tools', JSON.stringify(first.tools) === JSON.stringify(second.tools));
check('envelope order', Object.keys(incoming).join() === 'blackboard,incomingRelay,thought');
check('joined focus in submission order', second.packet.focusPrompt === 'one\ntwo');
check('previous focus', incoming.incomingRelay.previousFocus === 'test' && incoming.incomingRelay.fromThoughtId === 'T1');
check('two completed tools', incoming.incomingRelay.completedTools.length === 2);
check('both results pinned', second.packet.pinnedEntryIds?.length === 2 && incoming.blackboard.length === 3);
check('lossless tool result', incoming.blackboard[1].content === huge && incoming.blackboard[1].assets[0].id === 'img');
check('media handoff', Array.isArray(second.messages[0]?.content) && second.messages[0].content[1]?.type === 'image_url');
check('relay inherits full balance', second.packet.energy === 90);
check('single ID reserved', events(batch.engine, 'TOOL_DONE').every(e => e.data?.relayThoughtId === second.packet.id && e.data?.relayEnergy === 90));
check('no lingering pending entries', !snapshot.blackboard.activeEntries.some(e => e.type === 'pending_tool'));
check('plain text implicit final', snapshot.surfaces.passed[0]?.message === 'finished' && snapshot.surfaces.passed[0].reasoning === 'analysis');
check('one quiescence', events(batch.engine, 'ENGINE_QUIESCENT').length === 1);

const collisions = new ToolRegistry();
let businessArgs: unknown;
collisions.register({ name: 'custom', description: '', effect: 'read',
  parametersSchema: { properties: { allocatedEnergy: { type: 'string' }, onResultFocus: { type: 'boolean' } } },
  async execute(args) { businessArgs = args; return 'ok'; } });
const customArgs = { allocatedEnergy: 'native', onResultFocus: true };
const custom = scenario(i => i.packet.parentId ? [] : [action('custom', customArgs)], 80, { tools: collisions });
await custom.finish();
check('colliding business fields preserved', JSON.stringify(businessArgs) === JSON.stringify(customArgs));
check('automatic focus', custom.inputs[1]?.packet.focusPrompt.includes('test'));
check('automatic share', custom.inputs[1]?.packet.energy === 70);

const peers = scenario(({ packet: p }) => p.id === 'T1' ? [write('plan_anchor', 'A'), spawn('phase 1')] :
  p.id === 'T2' ? [write('plan_anchor', 'B'), write('steering_summary', 'direction'), surface('progress', 'milestone'), spawn('phase 2')] :
    [surface('complete'), write('fact', 'later evidence')], 100, { enableQuiescenceGuard: true });
const peersState = await peers.finish();
check('unassigned root', peers.inputs[0]?.packet.role === undefined);
check('grandchild', peers.inputs[2]?.packet.parentId === 'T2');
check('peer plan superseded', peersState.blackboard.activeEntries.filter(e => e.type === 'plan_anchor').map(e => e.content).join() === 'B');
check('peer steering', peersState.blackboard.activeEntries.some(e => e.type === 'steering_summary' && e.createdBy === 'T2'));
check('peer can surface', peersState.surfaces.passed.map(s => s.thoughtId).join() === 'T2,T3');
check('no fake synthesis', !events(peers.engine, 'RESONANCE_FIRE').length);
const observer = scenario(i => i.packet.parentId ? [action('lookup', { key: 'blocked' }), surface('checkpoint')] :
  [write('decision', 'evidence')], 10, { tools, enableQuiescenceGuard: true });
const observed = await observer.finish();
check('observer fired', events(observer.engine, 'RESONANCE_FIRE')[0]?.data?.ruleId === 'quiescence_synthesis');
check('observer on silent evidence', observer.inputs.length === 2 && observer.inputs[1]?.packet.focusPrompt.includes('未完成'));
check('observer system calls only', observer.inputs[1]?.tools.map(t => t.name).join() === 'write_board,surface,spawn');
assert.deepEqual(observer.inputs[1]?.packet.constraints, { allowSurface: true, allowedTools: [] });
check('observer lookup blocked', !events(observer.engine, 'TOOL_DISPATCH').length);
check('observer checkpoint passed', observed.surfaces.passed[0]?.message === 'checkpoint');
const scaled = scenario(i => i.packet.parentId ? [] : [spawn('core', 'high'), spawn('other', 'normal'), spawn('core', 'high')]);
await scaled.finish();
check('duplicate before division', events(scaled.engine, 'THOUGHT_DEDUP').length === 1);
check('proportional scaling', scaled.inputs.slice(1).map(i => i.packet.energy).join() === '60,30');
check('scaling trace', events(scaled.engine, 'THOUGHT_SPAWN').slice(1).every(e => e.data?.scaled));

for (const [label, energy, calls, expected] of [
  ['single low priority', 390, [spawn('ch2', 'low')], '380'],
  ['high and low', 110, [spawn('core', 'high'), spawn('side', 'low')], '80,20'],
  ['three priorities', 80, [spawn('main', 'high'), spawn('sub', 'normal'), spawn('guess', 'low')], '40,20,10'],
  ['normal relay', 100, [spawn('side', 'low'), action('lookup', { key: 'parallel' })], '30,60'],
  ['normalize priorities', 100, [action('spawn', { focusPrompt: 'a', priority: 'HIGH' }),
    action('spawn', { focusPrompt: 'b', priority: 'invalid' })], '60,30'],
] as const) {
  const split = scenario(i => i.packet.parentId ? [] : [...calls], energy, { tools });
  await split.finish();
  check(label, split.inputs.slice(1).map(i => i.packet.energy).join() === expected);
}
const pruned = scenario(i => i.packet.parentId ? [] : [spawn('core', 'high'), spawn('noise', 'low')], 50);
await pruned.finish();
const drop = events(pruned.engine, 'ENERGY_DROP')[0]?.data;
check('core survives', pruned.inputs.length === 2 && pruned.inputs[1]?.packet.energy === 32 &&
  events(pruned.engine, 'THOUGHT_SPAWN')[1]?.data?.priority === 'high');
check('noise pruned', drop?.target === 'noise' && drop.priority === 'low' &&
  drop.allocatedEnergy === 8 && drop.reason === 'below_E_min');

const ordered = scenario(i => i.packet.parentId ? [] : [spawn('low first', 'low'), spawn('high second', 'high')],
  110, { maxConcurrency: 1 });
await ordered.finish();
check('highest energy runs first', ordered.inputs.slice(1).map(i => i.packet.focusPrompt).join() === 'high second,low first');
for (const energy of [200, 45]) {
  const pause = deferred<LLMToolCall[]>();
  const redirect = scenario(({ packet }) => packet.id === 'T1' ? [spawn('first'), spawn('second')] :
    packet.id === 'T2' ? pause.promise : [], 100, { maxConcurrency: 1 });
  await tick();
  check('FIFO for equal peers', redirect.inputs[1]?.packet.id === 'T2');
  redirect.engine.injectUserInput('urgent redirect', energy);
  check('queued order ' + energy, redirect.engine.getSnapshot().queuedThoughts.map(p => p.id).join() === 'T4,T3');
  pause.resolve([]);
  await redirect.finish();
  check('redirect order ' + energy, redirect.inputs.map(i => i.packet.id).join() === 'T1,T2,T4,T3');
}

const quick = scenario(() => [], { depth: 'quick' });
await quick.finish();
check('quick depth', quick.inputs[0]?.packet.energy === 30);
const deep = scenario(() => [], { depth: 'deep' });
await deep.finish();
check('deep depth', deep.inputs[0]?.packet.energy === 250);
for (let turn = 1; turn <= 5; turn++) {
  deep.engine.injectUserInput('follow up ' + turn, { depth: 'long' });
  await deep.finish();
}
const ledger = deep.engine.getEnergyLedger();
check('uncapped turns', ledger.totalEnergyInjected === 2250 && ledger.remainingSessionBudget === null &&
  !events(deep.engine, 'SESSION_BUDGET_CAPPED').length);
const capped = scenario(() => [], 100, { maxSessionEnergy: 150 });
await capped.finish();
capped.engine.injectUserInput('follow up', { depth: 'standard' });
await capped.finish();
check('explicit session cap', capped.inputs[1]?.packet.energy === 50 && capped.engine.getStatus().remainingSessionBudget === 0 &&
  events(capped.engine, 'SESSION_BUDGET_CAPPED').length === 1);

const low = scenario(() => [spawn('too little', 'low')], 16);
await low.finish();
const lowDrop = events(low.engine, 'ENERGY_DROP')[0]?.data;
check('single path below minimum', low.inputs.length === 1 && lowDrop?.reason === 'below_E_min' && lowDrop.allocatedEnergy === 6);
for (const maxConcurrency of [1, 2]) {
  const siblings = scenario(({ packet }) => {
    if (packet.id === 'T1') return [spawn('probe'), spawn('shared focus')];
    if (packet.id === 'T2') return [spawn('shared focus'), spawn('retry')];
    if (packet.focusPrompt === 'retry') return [spawn('shared focus')];
    return [];
  }, 100, { maxConcurrency });
  await siblings.finish();
  const duplicates = events(siblings.engine, 'THOUGHT_DEDUP');
  const attempts = siblings.inputs.filter(i => i.packet.focusPrompt === 'shared focus');
  check('dedup only while sibling is live, concurrency ' + maxConcurrency,
    duplicates.length === 1 && duplicates[0]?.data?.parentId === 'T2' && duplicates[0].data.matchedThoughtId === 'T3' &&
    attempts.length === 2 && attempts[1]?.packet.parentId === 'T4');
}
const mixed = scenario(i => i.packet.parentId ? [] : [spawn('alpha', 'low'), spawn('beta'), action('lookup', { key: 'simple' })], 120, { tools });
await mixed.finish();
check('default normal weights', mixed.inputs.slice(1).map(i => i.packet.energy).join() === '44,22,44');
const tiny = scenario(() => [spawn('tiny'), action('lookup', { key: 'tiny' })], 28, { tools });
await tiny.finish();
check('two drops', events(tiny.engine, 'ENERGY_DROP').map(e => e.data?.kind).join() === 'spawn,tool_relay');
check('no unfunded work', tiny.inputs.length === 1 && !events(tiny.engine, 'TOOL_DISPATCH').length);
const linear = scenario(i => [action('lookup', { key: i.packet.id })], 210, { tools });
await linear.finish();
check('20 sequential relays', events(linear.engine, 'TOOL_DONE').length === 20);
check('linear conservation', linear.inputs.every((i, n) => i.packet.energy === 210 - n * 10));
check('single default relay prefix', linear.inputs.length === 21 && linear.inputs.slice(1).every(i =>
  i.packet.focusPrompt === 'Review the completed tools on the blackboard and continue: test'));
const branching = scenario(({ packet }) => Array.from({ length: 5 }, (_, n) => spawn(packet.id + ' branch ' + n)), 210);
await branching.finish();
check('five-way extinction', branching.inputs.length === 6 && events(branching.engine, 'ENERGY_DROP').length === 25);
const unlimited = scenario(() => [spawn('repeat', 'low')], 1, { unlimitedEnergy: true, maxAutoRelays: 4 });
await unlimited.finish();
check('unlimited SDK', unlimited.inputs.length === 5 && unlimited.inputs.every(i => i.packet.energy === 100));
check('depth safety', events(unlimited.engine, 'ENERGY_DROP')[0]?.data?.reason === 'max_relay_depth');
for (const kind of ['fact', 'hypothesis', 'decision', 'conclusion', 'steering_summary', 'plan_anchor', 'milestone', 'stream_chunk']) {
  const call = kind === 'milestone' || kind === 'stream_chunk' ? surface('stage', kind) : write(kind, 'evidence');
  const energy = kind === 'fact' ? 330 : 100;
  const orphan = scenario(i => i.packet.parentId ? 'done' : [call], energy, { enableQuiescenceGuard: true });
  await orphan.finish();
  check('one automatic continuation ' + kind, orphan.inputs.length === 2 && orphan.inputs[1]?.packet.focusPrompt.startsWith('[自动续接]'));
  check('automatic allocation ' + kind, orphan.inputs[1]?.packet.energy === energy - 10);
  check('no synthesis for ' + kind, !events(orphan.engine, 'RESONANCE_FIRE').length);
}

const factWrites = (engine: FluxEngine) => events(engine, 'BOARD_WRITE').filter(e => e.data?.entryType === 'fact').length;
const repeat = scenario(({ packet }) => packet.parentId === 'resonance:quiescence_synthesis' ? [surface('checkpoint')] :
  [write('fact', packet.id)], 100, { tools, enableQuiescenceGuard: true });
await repeat.finish();
check('only one automatic continuation after repeated writes', repeat.inputs.length === 3 &&
  repeat.inputs[1]?.packet.focusPrompt.startsWith('[自动续接]') && factWrites(repeat.engine) === 2);
check('silent continuation falls back to synthesis', repeat.inputs[2]?.packet.parentId === 'resonance:quiescence_synthesis' &&
  events(repeat.engine, 'RESONANCE_FIRE').length === 1);
assert.deepEqual(repeat.inputs[2]?.packet.constraints, { allowSurface: true, allowedTools: [] });

const tail = scenario(({ packet }) => !packet.parentId ? [spawn('answer'), spawn('record')] :
  packet.focusPrompt === 'answer' ? [surface('done')] : [write('fact', 'late')], 100, { maxConcurrency: 1 });
const tailState = await tail.finish();
check('late fact cannot revive a finished epoch', tail.inputs.length === 3 && tail.inputs[2]?.packet.focusPrompt === 'record' &&
  tailState.surfaces.passed[0]?.urgency === 'final' && factWrites(tail.engine) === 1);

const silent = scenario(() => [write('fact', 'evidence')], { energy: 100, constraints: { allowSurface: false } });
await silent.finish();
check('no automatic continuation for restricted worker', silent.inputs.length === 1 && factWrites(silent.engine) === 1);

let writes = 0;
tools.register({ name: 'mutate', effect: 'write', description: '', parametersSchema: { properties: {} },
  async execute() { writes++; return 'changed'; } });
const restricted = { allowSurface: false, allowedTools: ['lookup'], maxSliceEntries: 2, maxTokens: 256 };
const limited = scenario(({ packet }) => {
  if (packet.incomingRelay) return [surface('relay'), action('mutate')];
  if (packet.parentId) return 'implicit child answer';
  return [write('fact', 'one'), write('fact', 'two'), surface('explicit'), action('mutate'),
    action('spawn', { focusPrompt: 'child', constraints: { allowSurface: true, allowedTools: ['mutate'] } }),
    action('lookup', { key: 'allowed' })];
}, { constraints: restricted }, { tools });
const limitedState = await limited.finish();
check('spawn and relay inherit limits', limited.inputs.length === 3 &&
  limited.inputs.some(i => i.packet.incomingRelay) && limited.inputs.some(i => i.packet.focusPrompt === 'child'));
for (const input of limited.inputs) {
  assert.deepEqual(input.packet.constraints, restricted);
  check('physical tool and inference limits', input.tools.map(t => t.name).join() === 'write_board,spawn,lookup' &&
    input.maxTokens === 256 && envelope(input).blackboard.length <= 2);
}
const denied = events(limited.engine, 'SURFACE_BLOCKED');
check('explicit and implicit answers blocked', denied.length === 3 &&
  denied.every(e => e.data?.reason === 'surface_disallowed') && !limitedState.surfaces.passed.length);
check('unauthorized calls never dispatched', writes === 0 && events(limited.engine, 'TOOL_DISPATCH').length === 1);

const verified: string[] = [];
const synthesized: LLMInferInput[] = [];
const smallProvider: LLMProvider = { name: 'small', async inferStep({ packet }) {
  verified.push(packet.focusPrompt);
  return { content: '', toolCalls: [write('fact', packet.focusPrompt)] };
} };
const strongProvider: LLMProvider = { name: 'strong', async inferStep(input) {
  synthesized.push(input);
  return { content: '', toolCalls: [action('lookup'), surface('confirmed')] };
} };
const fanout = new FluxEngine({ quiet: true, traceFilePath: null, tools, provider: smallProvider,
  resolveProvider: p => p.role === 'synthesizer' ? strongProvider : smallProvider,
  resonanceRules: [{
    id: 'join', name: 'join', description: 'combine evidence', role: 'synthesizer',
    match: (entries, latest) => latest.type === 'fact' && entries.filter(e => e.type === 'fact').length === 2,
    cooldownMs: 1000, triggerEnergy: 50, focusPrompt: 'combine', contextTags: [],
    constraints: { allowSurface: true, allowedTools: [] },
  }],
});
const worker = { allowSurface: false, allowedTools: ['lookup'] };
const fanoutRoot = fanout.startIntent('check A', { constraints: worker });
const branch = fanout.spawnThought({ focusPrompt: 'check B', role: 'verifier', priority: 'high',
  depth: 'quick', constraints: worker });
check('same epoch and root', branch?.rootIntentId === fanoutRoot && branch.baseEpoch === 1 &&
  branch.energy === 30 && branch.priority === 'high' && verified.join() === 'check A,check B');
await fanout.waitForQuiescence(2000);
const joined = fanout.getSnapshot();
check('convergence can only use system calls', synthesized.length === 1 &&
  synthesized[0]!.tools.map(t => t.name).join() === 'write_board,surface,spawn' && !events(fanout, 'TOOL_DISPATCH').length);
check('single epoch convergence', joined.epoch === 1 && joined.surfaces.passed.length === 1 &&
  joined.surfaces.passed[0]?.message === 'confirmed');
const starts = events(fanout, 'THOUGHT_START');
check('per-node providers traced', starts.map(e => e.data?.provider).join() === 'small,small,strong');
assert.deepEqual(starts[1]?.data?.constraints, worker);

const directInputs: LLMInferInput[] = [];
const direct = new FluxEngine({ quiet: true, traceFilePath: null, maxSessionEnergy: 30,
  resolveProvider: () => null, provider: { name: 'fallback', async inferStep(input) {
    directInputs.push(input);
    return { content: '', toolCalls: [] };
  } },
});
check('empty spawn ignored', direct.spawnThought({ focusPrompt: ' ' }) === null);
const initial = direct.spawnThought({ focusPrompt: '', parts: [imagePart], depth: 'quick',
  constraints: { allowedTools: [' lookup ', '', 'lookup'], maxTokens: 128.9, maxSliceEntries: Infinity } });
await direct.waitForQuiescence(2000);
check('attachment starts root with fallback provider', initial?.baseEpoch === 1 &&
  initial.rootIntentId === direct.getSnapshot().rootIntentId && Array.isArray(directInputs[0]?.messages[0]?.content));
assert.deepEqual(directInputs[0]?.packet.constraints, { allowedTools: ['lookup'], maxTokens: 128 });
check('same epoch spawn respects session budget', direct.spawnThought({ focusPrompt: 'over budget' }) === null &&
  events(direct, 'ENERGY_DROP').length === 1);

const pivot = deferred<LLMToolCall[]>();
const stale = scenario(i => i.packet.id === 'T1' ? pivot.promise : [],
  { constraints: { maxTokens: 400, maxSliceEntries: 2 } }, { tools });
stale.engine.injectUserInput('new instructions', { constraints: restricted });
pivot.resolve([write('fact', 'evidence'), write('plan_anchor', 'obsolete'), write('steering_summary', 'obsolete'),
  surface('obsolete'), spawn('fresh'), action('mutate'), action('lookup', { key: huge })]);
const fresh = await stale.finish();
const staleRelay = stale.inputs.find(i => i.packet.incomingRelay)!;
const relaySlice = envelope(staleRelay).blackboard;
check('two regular entries plus the full pinned relay result', relaySlice.length === 3 &&
  relaySlice[0].type === 'root_intent' && relaySlice[1].type === 'user_impulse' &&
  relaySlice[2].type === 'tool_result' && relaySlice[2].id === staleRelay.packet.pinnedEntryIds?.[0] &&
  relaySlice[2].content === huge);
check('default impulse grant', stale.inputs[1]?.packet.energy === 200);
check('old fact allowed', fresh.blackboard.activeEntries.some(e => e.content === 'evidence' && e.epoch === 1));
check('control rejected', events(stale.engine, 'BOARD_BLOCKED_STALE_CONTROL').length === 2);
check('surface rejected', fresh.surfaces.blocked[0]?.reason === 'stale_epoch');
check('write never executed', writes === 0 && events(stale.engine, 'TOOL_BLOCKED_STALE_WRITE').length === 1);
const review = stale.inputs.find(i => i.packet.role === 'review')!.packet;
check('review inherits its origin and impulse has separate limits', review.constraints?.maxTokens === 400 &&
  stale.inputs[1]?.maxTokens === 256);
check('spawn, relay and review split equally', stale.inputs.slice(2).map(i => i.packet.energy).join() === '30,30,30' &&
  fresh.energyLedger.totalEnergyInjected === 300);
const death = events(stale.engine, 'THOUGHT_DIE').find(e => e.thoughtId === 'T1')?.data;
check('death accounts for spawn, relay and review without session top-up',
  death?.initialEnergy === 100 && death.thinkCost === 10 && death.remainingEnergy === 90 && death.allocatedEnergy === 90);
check('dropped paths consume no allocation', events(tiny.engine, 'THOUGHT_DIE')[0]?.data?.allocatedEnergy === 0);
check('review details', review.focusPrompt.includes('mutate') && review.contextTags.includes('user_impulse'));
check('review link', events(stale.engine, 'TOOL_BLOCKED_STALE_WRITE')[0]?.data?.reviewThoughtId === review.id);
check('fresh spawns', stale.inputs.slice(2).every(i => i.packet.baseEpoch === 2 && i.packet.enqueuedEpoch === 2));
check('stale parent marker', events(stale.engine, 'THOUGHT_SPAWN').filter(e => e.data?.inheritedFromStaleParent).length === 3);
check('relay current epoch', events(stale.engine, 'TOOL_DONE')[0]?.data?.relayEpoch === 2);
check('deduplicated impulse', stale.engine.injectUserInput('new instructions').deduplicated);

const lowPivot = deferred<LLMToolCall[]>();
const lowStale = scenario(i => i.packet.id === 'T1' ? lowPivot.promise : [], 12, { tools });
lowStale.engine.injectUserInput('new instructions');
lowPivot.resolve([action('mutate')]);
const funded = await lowStale.finish();
check('review borrows eight from session', writes === 0 && funded.energyLedger.totalEnergyInjected === 12 + 200 + 8 &&
  lowStale.inputs.find(i => i.packet.role === 'review')?.packet.energy === 10);
check('parent funds only two', events(lowStale.engine, 'THOUGHT_DIE').find(e => e.thoughtId === 'T1')?.data?.allocatedEnergy === 2);

const gate = new SurfaceGate();
const req = { thoughtId: 'a', message: 'hello there', currentEpoch: 1, baseEpoch: 1 };
const concurrent = { concurrentActive: true };
const single = gate.evaluateAsync(req);
check('zero latency', gate.getPendingCount() === 0 && gate.getPassedOutputs().length === 1 && (await single).passed);
const duplicate = await gate.evaluateAsync(req, concurrent);
check('8s duplicate', !duplicate.passed && duplicate.record.detail.includes('8000ms'));
check('breakout', gate.evaluate({ ...req, message: 'hello there!', urgency: 'final' }).passed);
check('empty immediate', !(await gate.evaluateAsync({ ...req, message: ' ' }, concurrent)).passed);
check('stale immediate', !(await gate.evaluateAsync({ ...req, currentEpoch: 2 }, concurrent)).passed);
check('stream bypass', (await gate.evaluateAsync({ ...req, message: 'delta', urgency: 'stream_chunk' }, concurrent)).passed);
const begin = Date.now();
const losing = gate.evaluateAsync({ ...req, message: 'thermal result confirmed' }, concurrent);
const winning = gate.evaluateAsync({ ...req, thoughtId: 'b', message: 'thermal result confirmed at noon', urgency: 'final' }, concurrent);
check('one pending', gate.getPendingCount() === 1);
const loser = await losing;
check('merged', !loser.passed && loser.record.reason === 'debounced_merged');
check('300ms default', (await winning).passed && Date.now() - begin >= 290);
const cancelled = gate.evaluateAsync({ ...req, message: 'cancel' }, concurrent);
gate.cancelAll();
check('cancel settles', !(await cancelled).passed && gate.getPendingCount() === 0);
const wave = scenario(i => i.packet.parentId ? [surface('common final answer ' + i.packet.id)] :
  [spawn('question 1'), spawn('question 2')], 100, { debounceWindowMs: 60000 });
const waveState = await wave.finish();
check('flush on quiet', waveState.surfaces.passed.length === 1 && wave.engine.gate.getPendingCount() === 0);
check('merge recorded', waveState.surfaces.blocked[0]?.reason === 'debounced_merged');

const board = new Blackboard();
const result = board.write({ type: 'tool_result', content: huge, createdBy: 'test' });
check('tool salience', result.salience === 0.68);
const ambient = board.getSlice('', [])[0]!.content;
check('ambient omission count', ambient.includes('AMBIENT_TOOL_RESULT_EXCERPT_OMITTED_4408_CHARS'));
check('head and tail', ambient.startsWith('head') && ambient.endsWith('tail'));
check('pin lossless', board.getSlice('', [], 1, { pinnedEntryIds: [result.id] })[0]?.content === huge);
check('stored lossless', board.getEntry(result.id)?.content === huge);
for (const type of ['fact', 'hypothesis', 'decision', 'conclusion'] as const) {
  check(type + ' salience', board.write({ type, content: type, createdBy: 'test' }).salience === 0.78);
}
board.bumpEpoch();
board.markSuperseded(result.id);
const copy = new Blackboard();
copy.importState(board.exportState());
check('restore epoch', copy.getEpoch() === 2);
check('restore tombstones', copy.isSuperseded(result.id));
check('restore content', copy.getEntry(result.id)?.content === huge);

const signals = new Map<string, AbortSignal>();
const held = deferred<string>();
const kill = scenario(({ packet: p }, signal) => {
  if (!p.parentId) return [spawn('one'), spawn('two'), spawn('three')];
  signals.set(p.id, signal!);
  return held.promise;
}, 100, { maxConcurrency: 2 });
await tick();
check('queued kill', kill.engine.killThought('T4').status === 'queued');
check('running kill', kill.engine.killThought('T2').status === 'running');
check('signal isolation', signals.get('T2')?.aborted && !signals.get('T3')?.aborted);
check('immediate release', kill.engine.getStatus().activeThoughts === 1 && !kill.engine.getStatus().queueLength);
held.resolve('sibling');
const survived = await kill.finish();
check('late completion ignored', survived.surfaces.passed.map(s => s.thoughtId).join() === 'T3');
check('kill trace', events(kill.engine, 'THOUGHT_KILL').length === 2);
check('unknown id', !kill.engine.killThought('missing').ok);
const waiting = deferred<string>();
let ioSignal: AbortSignal | undefined;
tools.register({ name: 'wait', description: '', effect: 'read', parametersSchema: {},
  async execute(_, signal) { ioSignal = signal; return waiting.promise; } });
const killed = scenario(() => [action('wait')], 100, { tools });
await tick();
check('kill reserved relay ID', killed.engine.killThought('T2').status === 'tool_relay');
check('abandoned I/O aborted', ioSignal?.aborted);
check('pending removed', !(await killed.finish()).blackboard.activeEntries.some(e => e.type === 'pending_tool'));
const shared = scenario(i => !i.packet.parentId ? [spawn('left'), spawn('right')] : i.packet.incomingRelay ? 'ok' :
  [action('wait', { onResultFocus: i.packet.focusPrompt })], 100, { tools });
await tick();
check('coalesced despite focus', events(shared.engine, 'TOOL_DEDUP').length === 1);
check('per-request pending markers', shared.engine.blackboard.getActiveEntries().filter(e => e.type === 'pending_tool').length === 2);
check('kill by origin', shared.engine.killThought('T2').status === 'tool_relay');
check('only surviving marker remains', shared.engine.blackboard.getActiveEntries().filter(e => e.type === 'pending_tool')
  .map(e => e.createdBy).join() === 'T3');
check('shared read stays live', !ioSignal?.aborted);
waiting.resolve('done');
await shared.finish();
check('surviving relay', shared.inputs.length === 4 && shared.inputs[3]?.packet.parentId === 'T3');
check('killed relay never runs', killed.inputs.length === 1 && !events(killed.engine, 'TOOL_DONE').length);

const handoff = deferred<LLMToolCall[]>();
const steered = scenario(i => i.packet.id === 'T1' ? handoff.promise : [], 100, { tools });
steered.engine.blackboard.onWrite(entry => {
  if (entry.type === 'pending_tool') steered.engine.injectUserInput('pause writes');
});
handoff.resolve([action('mutate')]);
await steered.finish();
check('steered at submission', writes === 0 && events(steered.engine, 'TOOL_BLOCKED_STALE_WRITE').length === 1);
check('late review', steered.inputs.some(i => i.packet.role === 'review' && i.packet.baseEpoch === 2));

const cache = scenario(({ packet }) => packet.relayDepth === 2 ? 'done' : [
  action('lookup', { key: 'same', onResultFocus: packet.id }),
], 100, { tools });
await cache.finish();
check('TTL cache reuses clean args', events(cache.engine, 'TOOL_DISPATCH').length === 1 &&
  events(cache.engine, 'TOOL_DEDUP')[0]?.data?.kind === 'dedup_cache');
check('cached pin', cache.inputs[1]?.packet.pinnedEntryIds?.[0] === cache.inputs[2]?.packet.pinnedEntryIds?.[0]);
check('cached focus independent', cache.inputs[2]?.packet.focusPrompt === 'T2');

tools.register({ name: 'fail', effect: 'read', parametersSchema: {}, description: '',
  execute() { throw new Error('tool failure'); } });
const failure = scenario(i => i.packet.parentId ? 'handled' : [action('fail'), action('lookup', { key: 'ok' })], 100, { tools });
await failure.finish();
check('failure joins successful result', failure.inputs[1]?.packet.incomingRelay?.completedTools.map(t => t.ok).join() === 'false,true');
check('failed tool supersedes pending', !failure.engine.blackboard.getActiveEntries().some(e => e.type === 'pending_tool'));
check('failure remains evidence', failure.engine.blackboard.getActiveEntries().some(e => e.content.includes('tool failure')));
const saturated = scenario(() => [write('plan_anchor', 'unfunded'), spawn('unfunded')], 10, { enableQuiescenceGuard: true });
await saturated.finish();
check('energy checkpoint', events(saturated.engine, 'SURFACE_PASS')[0]?.data?.energyCheckpoint);
const fault = scenario(() => { throw new Error('test fault'); }, 100, { enableQuiescenceGuard: true });
await fault.engine.waitForQuiescence(1000);
check('error notice', events(fault.engine, 'SURFACE_PASS')[0]?.data?.errorNotice);
check('fault releases', fault.engine.getStatus().activeThoughts === 0);

const inFlight = deferred<string>();
tools.register({ name: 'delayed', description: '', effect: 'read', parametersSchema: {},
  async execute() { return inFlight.promise; } });
const midway = scenario(i => i.packet.id === 'T1' ? [action('delayed')] : [], 100, { tools });
await tick();
midway.engine.injectUserInput('pivot during I/O');
inFlight.resolve('after pivot');
await midway.finish();
check('mid-I/O refresh', midway.inputs.find(i => i.packet.incomingRelay)?.packet.baseEpoch === 2);
check('mid-I/O edge refreshed', events(midway.engine, 'TOOL_DONE')[0]?.data?.relayEpoch === 2);

const late = deferred<string>();
const cutoff = scenario(({ packet }) => packet.parentId ? packet.id === 'T2' ? 'buffered' : late.promise :
  [spawn('first'), spawn('second')], 100, { debounceWindowMs: 60000 });
await tick();
check('buffer outlives thought', cutoff.engine.gate.getPendingCount() === 1 && cutoff.engine.getStatus().activeThoughts === 1);
check('stop aborts active thought', cutoff.engine.stop().abortedThoughts === 1);
late.resolve('late');
await tick();
check('stop clears timers', !cutoff.engine.gate.getPendingCount() && cutoff.engine.isQuiescent());
check('no ghost delivery', !cutoff.engine.gate.getPassedOutputs().length);

const lateEpoch = deferred<string>();
const buffering = scenario(({ packet }) => packet.id === 'T1' ? [spawn('first'), spawn('second')] :
  packet.id === 'T2' ? 'buffered' : packet.id === 'T3' ? lateEpoch.promise : [],
  100, { debounceWindowMs: 60000 });
await tick();
buffering.engine.injectUserInput('new constraints');
lateEpoch.resolve('old');
const after = await buffering.finish();
check('epoch rechecked on flush', !after.surfaces.passed.length && after.surfaces.blocked.every(r => r.reason === 'stale_epoch'));

// Exercise the actual ws connection/message listeners with an in-memory socket.
const socket = Object.assign(new EventEmitter(), {
  readyState: 1, send(raw: string) { packets.push(JSON.parse(raw)); },
});
const packets: WsServerMessage[] = [];
const register = mock.method(WebSocketServer.prototype, 'on');
const attached = scenario(() => new Promise<string>(() => {}));
const server = createFluxServer({ engine: attached.engine, quiet: true, traceFilePath: null });
const ws = register.mock.calls.find(c => c.arguments[0] === 'connection')!.this as WebSocketServer;
register.mock.restore();
ws.clients.add(socket as unknown as import('ws').WebSocket);
ws.emit('connection', socket);
const command = (thoughtId: string) => socket.emit('message', Buffer.from(JSON.stringify({ type: 'kill_thought', thoughtId })));
command('T1');
check('ws kill released', attached.engine.isQuiescent());
check('ws kill trace', packets.some(m => m.type === 'trace' && m.event.type === 'THOUGHT_KILL'));
check('ws immediate snapshot', packets.some(m => m.type === 'state_snapshot' && !m.snapshot.activeThoughts.length));
command('missing');
check('ws unknown error', packets.at(-1)?.type === 'error');
ws.clients.clear();
await server.close();
attached.engine.dispose();

const workspace = new InMemoryWorkspace();
for (let n = 0; n < 256; n++) workspace.write({ path: 'd' + n, content: 'data' });
check('256 documents', workspace.list().length === 256);
assert.throws(() => workspace.write({ path: 'overflow', content: '' }), /limit/);
check('delete frees slot', workspace.delete('d1') && !workspace.delete('d1'));
check('revision advanced', workspace.version === 257);
const small = new InMemoryWorkspace({ maxDocs: 1, maxDocChars: 3 });
assert.throws(() => small.write({ path: 'a', content: 'four' }), /exceeds/);
let networkCalls = 0;
const demo = createLiveDemoTools({ async fetchImpl(_url, init) {
  networkCalls++;
  assert.equal(init?.redirect, 'error');
  assert(init.signal);
  return new Response('<style>hide</style><p>A &amp; B</p><script>bad()</script>&nbsp;ok',
    { headers: { 'Content-Type': 'text/html' } });
} });
const invoke = (name: string, args: Record<string, unknown> = {}) => demo.tools.get(name)!.execute(args);
const doc = { path: 'draft/one.md' };
await invoke('write_workspace_doc', { path: ' /draft\\one.md ', title: '草稿', content: '正文' });
await invoke('write_workspace_doc', { ...doc, mode: 'append', content: '续写' });
const listed = JSON.parse(String(await invoke('list_workspace_docs')));
check('virtual workspace append, metadata and full read', listed.length === 1 && listed[0].version === 2 &&
  listed[0].chars === 4 && !('content' in listed[0]) && await invoke('read_workspace_doc', doc) === '正文续写');
demo.workspace.list()[0]!.content = 'tampered';
assert.throws(() => demo.workspace.read('draft/../other'));
assert.throws(() => demo.workspace.write({ ...doc, mode: 'append', content: 'x'.repeat(200000) }));
check('workspace snapshots and failed writes are isolated', demo.workspace.read(doc.path)?.content === '正文续写');

check('native deletion', demo.tools.get('delete_workspace_doc')?.effect === 'write' &&
  JSON.parse(String(await invoke('delete_workspace_doc', doc))).deleted && !demo.workspace.read(doc.path));
for (const host of ['127.0.0.1', 'localhost', '192.168.1.1', '[::1]', '[::ffff:127.0.0.1]', '127.1', 'internal.local',
  'test.internal.', '100.64.0.1', '169.254.0.1', '172.31.1.1', '10.0.0.1', '[fe80::1]', '[fd12::1]']) {
  await assert.rejects(invoke('fetch_url_excerpt', { url: 'http://' + host + '/' }), /SSRF/);
}
check('private addresses blocked before transport', networkCalls === 0);
check('public HTML excerpt strips executable content and decodes entities',
  await invoke('fetch_url_excerpt', { url: 'https://example.org/' }) === 'A & B ok' && networkCalls === 1);


// Simulate the transport at fetch, including UTF-8 split across SSE chunks.
const realFetch = globalThis.fetch;
const captured: { url: string; headers: Record<string, string>; body: any }[] = [];
let reply: () => Response;
globalThis.fetch = async (endpoint, init) => {
  const url = new URL(String(endpoint));
  captured.push({ url: url.pathname + url.search, headers: Object.fromEntries(new Headers(init?.headers)),
    body: JSON.parse(String(init?.body)) });
  return reply();
};
const options = { baseUrl: 'https://offline.invalid', apiKey: 'offline', stream: true, retryBaseDelayMs: 1 };
const lastRequest = () => captured.at(-1)!;
const jsonReply = (value: unknown) => () => Response.json(value);
const eventsReply = (...events: unknown[]) => () => {
  const data = events.map(event => 'data: ' + JSON.stringify(event).replace('{', '{\r\ndata: ') + '\r\n\r\n').join('');
  const bytes = Buffer.from(data + 'data: [DONE]\n\ndata: invalid\n\n');
  const split = bytes.indexOf('思') + 1 || bytes.indexOf(13) + 1;
  return new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(bytes.subarray(0, split));
      controller.enqueue(bytes.subarray(split));
      controller.close();
    },
  }), { headers: { 'Content-Type': 'text/event-stream' } });
};
const deltas: LLMStreamDelta[] = [];
const sample: LLMInferInput = {
  packet: { id: 'test', observedEpoch: 1, status: 'running', parentId: null,
    rootIntentId: 'test', enqueuedEpoch: 1, baseEpoch: 1, energy: 100, focusPrompt: 'test', contextTags: [] },
  step: 1, maxSteps: 1, messages: [{ role: 'user', content: [{ type: 'text', text: 'hello' }, imagePart] }],
  tools: [{ name: 'surface', effect: 'write', description: 'reply', parametersSchema: {
    type: 'object', additionalProperties: false, properties: { nested: { type: 'object', additionalProperties: false } },
  } }],
  onDelta: d => deltas.push(d),
};
function followUp(result: LLMInferOutput): LLMInferInput {
  return { ...sample, step: 2, messages: [...sample.messages, { role: 'assistant', ...result },
    ...result.toolCalls.map(t => ({ role: 'tool' as const, toolCallId: t.id, name: t.name, content: 'ok' })),
    { role: 'user', content: [imagePart] }] };
}
const chatEvent = (delta: unknown) => ({ choices: [{ delta }] });
function interruptedChat(mode: 'terminated' | 'idle', ...events: unknown[]) {
  const data = events.map(event => 'data: ' + JSON.stringify(event) + '\n\n').join('');
  return new Response(new ReadableStream<Uint8Array>({
    start(controller) { controller.enqueue(Buffer.from(data)); },
    pull(controller) {
      if (mode === 'terminated') {
        controller.error(new TypeError('terminated', {
          cause: Object.assign(new Error('other side closed'), { code: 'UND_ERR_SOCKET' }),
        }));
      }
    },
  }, { highWaterMark: 0 }), { headers: { 'Content-Type': 'text/event-stream' } });
}
const chatReply = eventsReply(chatEvent({ reasoning_content: '思考' }), chatEvent({ content: 'intro' }),
  chatEvent({ tool_calls: [{ index: 0, id: 'c1', function: { name: 'surface', arguments: '{"message":"hi\\u4' } }] }),
  chatEvent({ tool_calls: [{ index: 0, function: { arguments: 'e16\\n\\"ok\\""}' } },
    { index: 1, id: 'c2', function: { name: 'lookup_extra', arguments: '{}' } }] }));
try {
  check('SDK routes all four protocols', createLLMProvider({ protocol: 'openai-chat' }) instanceof OpenAICompatProvider &&
    createLLMProvider({ protocol: 'openai-responses' }) instanceof OpenAIResponsesProvider &&
    createLLMProvider({ protocol: 'anthropic' }) instanceof AnthropicMessagesProvider &&
    createLLMProvider({ protocol: 'gemini' }) instanceof GeminiProvider);
  reply = chatReply;
  const chat = new OpenAICompatProvider({ ...options, reasoningEffort: 'high' });
  const first = await chat.inferStep(sample);
  const req = lastRequest();
  const message = 'hi世\n"ok"';
  check('Chat SSE reassembles split UTF-8 and tool arguments with reasoning effort', req.url === '/chat/completions' &&
    req.body.stream && req.body.reasoning_effort === 'high' && !('temperature' in req.body) &&
    first.reasoning === '思考' && first.content === 'intro' && first.toolCalls[0]?.args.message === message &&
    deltas.filter(d => d.toolName === 'surface').length === 2);

  const thinking = chatEvent({ reasoning_content: 'why' });
  deltas.length = 0;
  const beforeRetry = captured.length;
  reply = () => captured.length === beforeRetry + 1
    ? interruptedChat('terminated', thinking, chatEvent({ tool_calls: [
        { index: 0, id: 'doc', function: { name: 'write_workspace_doc', arguments: '{"content":"' } },
      ] }))
    : eventsReply(chatEvent({ content: 'recovered' }))();
  const recovered = await chat.inferStep(sample);
  check('terminated retries after reasoning and internal tool arguments with a fresh decoder',
    captured.length === beforeRetry + 2 && deltas.map(d => d.kind).join() === 'reasoning,tool_args,text' &&
    deltas[1]?.toolName === 'write_workspace_doc' && recovered.content === 'recovered' &&
    !recovered.reasoning && recovered.toolCalls.length === 0);

  const beforeText = captured.length;
  reply = () => interruptedChat('terminated', chatEvent({ content: 'hello' }));
  await assert.rejects(chat.inferStep(sample), (err: unknown) =>
    err instanceof Error && err.name === 'TypeError' && err.cause instanceof Error &&
    err.cause.message === 'other side closed' && ['terminated', 'cause=UND_ERR_SOCKET: other side closed',
      'textChars=5', 'sseEvents=1', 'protocol=openai-chat'].every(field => err.message.includes(field)));
  check('terminated after visible text reports diagnostics without retry', captured.length === beforeText + 1);

  const beforeIdle = captured.length;
  reply = () => interruptedChat('idle', thinking);
  const idleChat = new OpenAICompatProvider({ ...options, timeoutMs: 30, timeoutRetries: 0 });
  await assert.rejects(idleChat.inferStep(sample), (err: unknown) =>
    err instanceof Error && err.name === 'TimeoutError' &&
    ['sseEvents=1', 'reasoningChars=3', 'protocol=openai-chat'].every(field => err.message.includes(field)));
  check('idle timeout reports the consumed reasoning event', captured.length === beforeIdle + 1);

  const responses = new OpenAIResponsesProvider({ ...options, reasoningEffort: 'medium' });
  const item = { type: 'function_call', id: 'item', call_id: 'call', name: 'surface' };
  deltas.length = 0;
  reply = eventsReply({ type: 'response.reasoning_summary_text.delta', delta: 'summary' },
    { type: 'response.output_text.delta', delta: 'reply' },
    { type: 'response.output_item.added', output_index: 2, item },
    { type: 'response.function_call_arguments.delta', item_id: 'item', delta: '{"message":"yes"}' },
    { type: 'response.output_item.done', output_index: 2, item },
    { type: 'response.completed', response: { output: [{ type: 'message', content: [{ text: 'reply' }] }] } });
  const result = await responses.inferStep(followUp(first));
  const { url, body, headers } = lastRequest();
  check('Responses maps media and calls and correlates SSE arguments by item ID', url === '/responses' &&
    headers.authorization === 'Bearer offline' && body.instructions && body.input[0].content[0].type === 'input_text' &&
    body.input[0].content[1].type === 'input_image' && body.input[2].type === 'function_call' &&
    body.input[4].type === 'function_call_output' && body.input[4].call_id === 'c1' &&
    body.tools[0].name === 'surface' && body.tools[0].parameters && !body.tools[0].function &&
    body.reasoning.effort === 'medium' && body.reasoning.summary === 'auto' && !('temperature' in body) &&
    result.reasoning === 'summary' && result.content === 'reply' && result.toolCalls[0]?.args.message === 'yes' &&
    deltas.map(d => d.kind).join() === 'reasoning,text,tool_args' && deltas[2]?.toolCallId === 'call');

  let attempts = 0;
  const output = [{ type: 'reasoning', summary: [{ text: 'why' }] }, { ...item, arguments: '{}' }];
  reply = () => ++attempts === 1 ? new Response('retry', { status: 429 }) :
    eventsReply({ type: 'response.completed', response: { output, output_text: 'complete' } })();
  const completed = await responses.inferStep(sample);
  reply = jsonReply({ output, output_text: 'complete' });
  const fallback = await responses.inferStep(sample);
  assert.deepEqual(completed, fallback);
  check('Responses retries 429 and backfills completed events like JSON fallback', attempts === 2 &&
    completed.content === 'complete' && completed.reasoning === 'why' && completed.toolCalls[0]?.id === 'call');

  const start = (index: number, content_block: unknown) => ({ type: 'content_block_start', index, content_block });
  const part = (index: number, delta: unknown) => ({ type: 'content_block_delta', index, delta });
  const redacted = { type: 'redacted_thinking', data: 'opaque' };
  reply = eventsReply(start(0, { type: 'thinking', thinking: '' }), part(0, { type: 'thinking_delta', thinking: 'why' }),
    part(0, { type: 'signature_delta', signature: 'sign' }), part(0, { type: 'signature_delta', signature: 'ed' }),
    start(1, redacted), start(2, { type: 'text', text: '' }), part(2, { type: 'text_delta', text: 'answer' }),
    start(3, { type: 'tool_use', name: 'surface', id: 'a', input: {} }),
    part(3, { type: 'input_json_delta', partial_json: '{"message":"ok"}' }));
  const anthropic = new AnthropicMessagesProvider({ ...options, reasoningEffort: 'high', maxTokens: 512, temperature: 0.5 });
  deltas.length = 0;
  const signed = await anthropic.inferStep(sample);
  assert.deepEqual(deltas.map(d => d.kind), ['reasoning', 'text', 'tool_args']);
  reply = jsonReply({ content: [{ type: 'thinking', thinking: 'next', signature: 'sig' }, { type: 'text', text: 'ok' }] });
  const next = await anthropic.inferStep(followUp(signed));
  const a = lastRequest();
  assert.deepEqual(a.body.messages[1].content.slice(0, 2), [{ type: 'thinking', thinking: 'why', signature: 'signed' }, redacted]);
  check('Anthropic echoes signed and redacted blocks and merges results before images', a.url === '/v1/messages' &&
    a.headers['x-api-key'] === 'offline' && a.headers['anthropic-version'] === '2023-06-01' &&
    a.body.thinking.budget_tokens === 8192 && a.body.max_tokens === 12288 && !('temperature' in a.body) &&
    signed.reasoning === 'why' && signed.content === 'answer' && signed.toolCalls[0]?.args.message === 'ok' &&
    a.body.messages.length === 3 && a.body.messages[2].content[0].type === 'tool_result' &&
    a.body.messages[2].content[1].source.data === 'AAAA' && next.reasoning === 'next');

  const parts = [{ thought: true, text: 'thinking' }, { text: 'reply' },
    { functionCall: { name: 'surface', args: { message: 'ok' } }, thoughtSignature: 'preserve' },
    { functionCall: { name: 'lookup_extra', args: {} } }];
  reply = eventsReply(...parts.map(p => ({ candidates: [{ content: { parts: [p] } }] })));
  deltas.length = 0;
  const gemini = await new GeminiProvider({ ...options, model: 'gemini-2.5-flash', reasoningEffort: 'medium' }).inferStep(sample);
  const g = lastRequest();
  assert.deepEqual(gemini.providerState?.geminiModelParts, parts);
  assert.deepEqual(deltas.map(d => d.kind), ['reasoning', 'text', 'tool_args', 'tool_args']);
  reply = jsonReply({ candidates: [{ content: { parts: [{ text: 'next' }] } }] });
  const g3 = await new GeminiProvider({ ...options, model: 'gemini-3-pro', reasoningEffort: 'high', stream: false })
    .inferStep(followUp(gemini));
  const follow = lastRequest();
  assert.deepEqual(follow.body.contents[1].parts, parts);
  check('Gemini preserves signed SSE parts across calls and maps both thinking modes', g.headers['x-goog-api-key'] === 'offline' &&
    g.url === '/models/gemini-2.5-flash:streamGenerateContent?alt=sse' && !JSON.stringify(g.body.tools).includes('additionalProperties') &&
    g.body.generationConfig.thinkingConfig.thinkingBudget === 8192 && gemini.reasoning === 'thinking' &&
    follow.url === '/models/gemini-3-pro:generateContent' && follow.body.generationConfig.thinkingConfig.thinkingLevel === 'HIGH' &&
    follow.body.contents.length === 3 && follow.body.contents[2].parts[1].functionResponse.name === 'lookup_extra' &&
    follow.body.contents[2].parts[2].inlineData.data === 'AAAA' && g3.content === 'next');

  const fileOptions = { ...options, stream: false, resolveAsset: (): ContentPart => ({
    type: 'input_file', input_file: { mimeType: 'application/pdf', data: ' data:application/pdf;base64,QU JD\n' },
  }) };
  const fileInput: LLMInferInput = { ...sample, messages: [{ role: 'user', content: [pdfPart, pdfRef] }] };
  const direct = { filename: 'report.pdf', file_data: 'data:application/pdf;base64,JVBERg==' };
  const resolved = { file_data: 'data:application/pdf;base64,QUJD' };
  reply = jsonReply({ choices: [{ message: { content: 'ok' } }] });
  await new OpenAICompatProvider(fileOptions).inferStep(fileInput);
  assert.deepEqual(lastRequest().body.messages.at(-1).content, [
    { type: 'file', file: direct }, { type: 'file', file: resolved },
  ]);
  reply = jsonReply({ output: [], output_text: 'ok' });
  await new OpenAIResponsesProvider(fileOptions).inferStep(fileInput);
  assert.deepEqual(lastRequest().body.input[0].content, [
    { type: 'input_file', ...direct }, { type: 'input_file', ...resolved },
  ]);
  reply = jsonReply({ content: [{ type: 'text', text: 'ok' }] });
  await new AnthropicMessagesProvider(fileOptions).inferStep(fileInput);
  assert.deepEqual(lastRequest().body.messages[0].content, [
    { type: 'document', title: 'report.pdf', source: { type: 'base64', media_type: 'application/pdf', data: 'JVBERg==' } },
    { type: 'document', source: { type: 'base64', media_type: 'application/pdf', data: 'QUJD' } },
  ]);
  reply = jsonReply({ candidates: [{ content: { parts: [{ text: 'ok' }] } }] });
  await new GeminiProvider(fileOptions).inferStep(fileInput);
  assert.deepEqual(lastRequest().body.contents[0].parts, [
    { inlineData: { mimeType: 'application/pdf', data: 'JVBERg==' } },
    { inlineData: { mimeType: 'application/pdf', data: 'QUJD' } },
  ]);

  const offBodies: Record<string, any>[] = [];
  const cappedInput = { ...sample, maxTokens: 321 };
  reply = jsonReply({ choices: [{ message: { content: 'ok' } }] });
  await new OpenAICompatProvider({ ...options, reasoningEffort: 'off' }).inferStep(cappedInput);
  offBodies.push(lastRequest().body);
  reply = jsonReply({ output: [], output_text: 'ok' });
  await new OpenAIResponsesProvider({ ...options, reasoningEffort: 'off' }).inferStep(cappedInput);
  offBodies.push(lastRequest().body);
  reply = jsonReply({ content: [{ type: 'text', text: 'ok' }] });
  await new AnthropicMessagesProvider({ ...options, reasoningEffort: 'off', maxTokens: 512 }).inferStep(cappedInput);
  offBodies.push(lastRequest().body);
  reply = jsonReply({ candidates: [{ content: { parts: [{ text: 'ok' }] } }] });
  await new GeminiProvider({ ...options, reasoningEffort: 'off' }).inferStep(cappedInput);
  offBodies.push(lastRequest().body);
  check('per-step token limits across all four protocols', offBodies[0]!.max_tokens === 321 &&
    offBodies[1]!.max_output_tokens === 321 && offBodies[2]!.max_tokens === 321 &&
    offBodies[3]!.generationConfig.maxOutputTokens === 321);
  check('off omits reasoning fields across all four protocols', !('reasoning_effort' in offBodies[0]!) && !('reasoning' in offBodies[1]!) &&
    !('thinking' in offBodies[2]!) && !('thinkingConfig' in offBodies[3]!.generationConfig));

  reply = jsonReply({ choices: [{ message: { content: 'ok' } }] });
  await new OpenAICompatProvider({ ...options, reasoningEffort: 'max' }).inferStep(sample);
  const chatMax = lastRequest().body;
  reply = jsonReply({ output: [], output_text: 'ok' });
  await new OpenAIResponsesProvider({ ...options, reasoningEffort: 'max' }).inferStep(sample);
  const responsesMax = lastRequest().body;
  reply = jsonReply({ content: [{ type: 'text', text: 'ok' }] });
  await new AnthropicMessagesProvider({ ...options, reasoningEffort: 'max' }).inferStep(sample);
  const anthropicMax = lastRequest().body;
  reply = jsonReply({ candidates: [{ content: { parts: [{ text: 'ok' }] } }] });
  await new GeminiProvider({ ...options, reasoningEffort: 'max' }).inferStep(sample);
  const geminiMax = lastRequest().body;
  check('max maps directly to each protocol maximum', chatMax.reasoning_effort === 'max' && responsesMax.reasoning.effort === 'max' &&
    anthropicMax.thinking.budget_tokens === 32000 && geminiMax.generationConfig.thinkingConfig.thinkingBudget === 32768);

  reply = jsonReply({ content: [{ type: 'text', text: 'ok' }] });
  await new AnthropicMessagesProvider({ ...options, reasoningEffort: '12000' }).inferStep(sample);
  const anthropicCustom = lastRequest().body;
  reply = jsonReply({ candidates: [{ content: { parts: [{ text: 'ok' }] } }] });
  await new GeminiProvider({ ...options, reasoningEffort: '12000' }).inferStep(sample);
  const geminiCustom = lastRequest().body;
  reply = jsonReply({ choices: [{ message: { content: 'ok' } }] });
  await new OpenAICompatProvider({ ...options, reasoningEffort: 'ultra_custom' }).inferStep(sample);
  const chatCustom = lastRequest().body;
  let anthropicRejected = false, geminiRejected = false;
  try { await new AnthropicMessagesProvider({ ...options, reasoningEffort: 'ultra_custom' }).inferStep(sample); } catch (error) { anthropicRejected = String(error).includes('Unsupported Anthropic'); }
  try { await new GeminiProvider({ ...options, reasoningEffort: 'ultra_custom' }).inferStep(sample); } catch (error) { geminiRejected = String(error).includes('Unsupported Gemini'); }
  check('custom budget passes through while unsupported protocol values fail explicitly',
    chatCustom.reasoning_effort === 'ultra_custom' && anthropicCustom.thinking.budget_tokens === 12000 &&
    geminiCustom.generationConfig.thinkingConfig.thinkingBudget === 12000 && anthropicRejected && geminiRejected);

  reply = chatReply;
  const local: FiberStreamEvent[] = [];

  const live = new FluxEngine({ traceFilePath: null, quiet: true, provider: chat, onStream: event => local.push(event) });
  live.startIntent('stream');
  await live.waitForQuiescence(2000);
  check('SSE incremental previews', local.filter(e => e.kind === 'surface_preview').map(e => e.delta).join('') === message);
  check('reasoning surfaced', live.gate.getPassedOutputs()[0]?.reasoning === '思考');
  check('one done', local.filter(e => e.kind === 'done').length === 1);
  check('stable prompt', chat.previewSystemPrompt([], true, second.packet) === chat.previewSystemPrompt([], false, sample.packet));
  check('wire system and user only', lastRequest().body.messages.map((m: {role: string}) => m.role).join() === 'system,user');
  for (const effort of ['low', 'medium', 'high', 'xhigh', 'max', 'custom']) {
    reply = jsonReply({ choices: [{ message: { content: 'ok' } }] });
    await new OpenAICompatProvider({ ...options, reasoningEffort: effort }).inferStep(sample);
    check('chat effort ' + effort, lastRequest().body.reasoning_effort === effort);
  }
} finally {
  globalThis.fetch = realFetch;
}
{
  const zip = createZipBuffer([{ name: '资料/说明.md', data: '中文正文' }, { name: 'empty', data: '' }]);
  assert.equal(readZipBuffer(new Uint8Array(zip)).get('资料/说明.md')?.toString(), '中文正文');
  assert.throws(() => readZipBuffer(zip, { maxEntries: 1 }), /limit/);
  assert.throws(() => readZipBuffer(createZipBuffer([{ name: 'large', data: 'x'.repeat(65536) }]),
    { maxTotalBytes: 1024 }), /limit/);
  for (const name of ['../evil.txt', '/absolute', 'C:/path', 'a\\b', 'a\0b']) {
    assert.throws(() => createZipBuffer([{ name, data: '' }]), /Unsafe/);
  }
  const unsafe = createZipBuffer([{ name: 'aa/evil.txt', data: '' }]);
  unsafe.write('..', unsafe.lastIndexOf('aa/evil.txt'));
  assert.throws(() => readZipBuffer(unsafe), /Unsafe/);
  assert.throws(() => decodeSessionArchiveZip(Buffer.from('bad')), /Invalid ZIP/);
  for (const data of ['{', '{}', '{"format":"flux-mind-session-archive","formatVersion":2}']) {
    assert.throws(() => decodeSessionArchiveZip(createZipBuffer([{ name: 'manifest.json', data }])), /Invalid JSON|Unsupported/);
  }
  check('ZIP guards and UTF-8 paths', readZipBuffer(zip).size === 2);
}

{
  const original = createLiveDemoTools();
  const path = '笔记/结果.md';
  const run = scenario(({ packet }) => packet.incomingRelay ? [surface('saved')] : [
    write('fact', 'archive fact'), action('write_workspace_doc', { path, title: '结果', content: '# 正文\n' }),
  ], 100, { tools: original.tools });
  await run.finish();
  const archive = run.engine.exportSession({ mode: 'mock' }, original.workspace.list());
  const zip = encodeSessionArchiveZip(archive);
  const files = readZipBuffer(zip);
  for (const name of ['manifest.json', 'main.jsonl', 'blackboard.jsonl', 'traces.jsonl',
    'nodes/01-T1.jsonl', 'nodes/02-T2.jsonl', 'workspace/' + path]) assert.ok(files.has(name), name);
  assert.equal(files.get('workspace/' + path)?.toString(), '# 正文\n');
  assert.equal(archive.session.title, 'test');
  assert.ok(archive.blackboard.entries.some(e => e.content === 'archive fact'));
  assert.equal(archive.surfaces.passed[0]?.message, 'saved');
  const decoded = decodeSessionArchiveZip(zip);
  const normalized = (value: unknown) => JSON.parse(JSON.stringify(value));
  assert.deepEqual(normalized(decoded), normalized(archive));
  const restored = createLiveDemoTools();
  restored.workspace.importDocs(decoded.workspaceDocs);
  const engine = new FluxEngine({ tools: restored.tools, traceFilePath: null, quiet: true,
    provider: { name: 'offline', async inferStep({ packet }) {
      return { content: '', toolCalls: packet.incomingRelay ? [surface('continued')] : [action('read_workspace_doc', { path })] };
    } },
  });
  engine.importSession({ ...decoded, counters: undefined });
  assert.ok(engine.isQuiescent());
  assert.deepEqual(normalized(engine.exportBlackboard()), normalized(archive.blackboard));
  assert.deepEqual(normalized(engine.gate.exportState()), normalized(archive.surfaces));
  assert.deepEqual(engine.getTraceEvents(), decoded.traces);
  assert.deepEqual(normalized(restored.workspace.list()), normalized(archive.workspaceDocs));
  assert.deepEqual(engine.getEnergyLedger(), archive.energyLedger);
  assert.equal(engine.getStatus().totalToolsExecuted, 1);
  engine.injectUserInput('continue');
  await engine.waitForQuiescence(2000);
  assert.deepEqual(events(engine, 'THOUGHT_START').map(e => e.thoughtId), ['T1', 'T2', 'T3', 'T4']);
  assert.deepEqual(events(engine, 'TOOL_DISPATCH').map(e => e.data?.dispatchId), ['D1', 'D2']);
  check('session resumes without ID reuse', engine.gate.getPassedOutputs().at(-1)?.message === 'continued');
  engine.dispose();
  run.engine.dispose();

  const http = createFluxServer({ port: 0, quiet: true, traceFilePath: null });
  try {
    const url = 'http://127.0.0.1:' + await http.start() + '/api/session/';
    const send = (mime: string, body: string | Uint8Array<ArrayBuffer>) =>
      fetch(url + 'import', { method: 'POST', headers: { 'Content-Type': mime }, body });
    const empty = await fetch(url + 'export');
    assert.equal(empty.status, 400);
    assert.deepEqual(await empty.json(), { error: 'No active session to export.' });
    for (const reply of [
      await send('application/json', JSON.stringify(archive)),
      await send('application/json', JSON.stringify({ archive })),
      await send('application/octet-stream', new Uint8Array(zip)),
      await send('application/zip', new Uint8Array(zip)),
    ]) {
      assert.equal(reply.status, 200);
      assert.deepEqual(await reply.json(), { ok: true, mode: 'mock', format: archive.format,
        session: archive.session, counts: { entries: archive.blackboard.entries.length,
          traces: archive.traces.length, surfaces: 1, docs: 1 } });
    }
    assert.equal((await send('application/zip', 'broken')).status, 400);
    const exported = await fetch(url + 'export');
    assert.equal(exported.status, 200);
    assert.equal(exported.headers.get('content-type'), 'application/zip');
    assert.match(exported.headers.get('content-disposition')!, /flux-mind-session-\d+\.zip/);
    const roundTrip = decodeSessionArchiveZip(new Uint8Array(await exported.arrayBuffer()));
    assert.deepEqual(roundTrip.workspaceDocs, decoded.workspaceDocs);
    assert.deepEqual(roundTrip.traces, decoded.traces);
    check('HTTP archive import and export', roundTrip.session.id === archive.session.id);
  } finally {
    await http.close();
  }
}

{
  const lines = (...records: object[]) => records.map(r => JSON.stringify(r)).join('\n');
  const archive = decodeSessionArchiveZip(createZipBuffer([
    { name: 'manifest.json', data: lines({ format: 'allmind-session-archive', formatVersion: 1,
      session: { id: 'external', createdAt: 1, title: 'Imported' } }) },
    { name: 'main.jsonl', data: lines({ type: 'user', text: 'hello', timestamp: 1 },
      { type: 'user', epoch: 2, text: 'next', timestamp: 2 }, { type: 'surface', text: 'reply', timestamp: 5 }) },
    { name: 'blackboard.jsonl', data: lines(
      { type: 'board_entry', entry: { type: 'root_intent', id: 'bb_1', epoch: 1,
        content: 'hello\n\n<referenced_file path="notes.txt">notes</referenced_file>' } },
      { type: 'board_entry', entry: { type: 'fact', id: 'bb_8', epoch: 2, content: 'old' }, superseded: true }) },
    { name: 'nodes/01-T1.jsonl', data: lines({ type: 'node_meta', id: 'T1', focusPrompt: 'hello', baseEpoch: 2 },
      { type: 'step', timestamp: 3, provider: 'offline' },
      { type: 'tool', toolName: 'lookup', dispatchId: 'D21', result: 'ok', timestamp: 4 }) },
    { name: 'nodes/02-T2.jsonl', data: lines({ type: 'node_meta', id: 'T2', relayFromThoughtId: 'T1',
      baseEpoch: 2, energy: 90, startedAt: 5 },
      { type: 'surface', epoch: 2, message: 'reply', timestamp: 5 }) },
  ]));
  assert.deepEqual(archive.blackboard.supersededIds, ['bb_8']);
  assert.deepEqual(archive.blackboard.entries.map(e => e.type), ['root_intent', 'fact', 'user_impulse']);
  assert.equal(archive.blackboard.epoch, 2);
  assert.equal(archive.blackboard.seq, 9);
  assert.equal(archive.counters?.dispatchSeq, 21);
  assert.equal(archive.surfaces.passed.length, 1);
  assert.equal(archive.surfaces.passed[0]?.thoughtId, 'T2');
  assert.equal(archive.surfaces.passed[0]?.epoch, 2);
  for (const type of ['TOOL_DISPATCH', 'TOOL_DONE']) {
    const data = archive.traces.find(e => e.type === type)?.data;
    assert.equal(data?.relayThoughtId, 'T2');
    assert.equal(data?.relayEnergy, 90);
  }
  assert.deepEqual(archive.surfaces.passed.map(s => s.message), ['reply']);
  assert.deepEqual(archive.traces.map(e => e.type), ['BOARD_WRITE', 'EPOCH_BUMP', 'THOUGHT_SPAWN',
    'THOUGHT_START', 'TOOL_DISPATCH', 'TOOL_DONE', 'THOUGHT_DIE',
    'THOUGHT_SPAWN', 'THOUGHT_START', 'SURFACE_PASS', 'THOUGHT_DIE']);
  const engine = new FluxEngine({ quiet: true, traceFilePath: null,
    provider: { name: 'offline', async inferStep() { throw new Error('Unexpected inference'); } } });
  engine.importSession(archive);
  check('ALLMIND restores idle DAG', engine.isQuiescent() && engine.getStatus().rootIntentId === 'bb_1');
  engine.dispose();
}

console.log(checks + ' offline checks passed');
