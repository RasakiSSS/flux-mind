import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { FluxEngine } from './engine.js';
import { Blackboard } from './blackboard.js';
import { ToolRegistry } from './tools.js';
import { OpenAICompatProvider } from './llm.js';
import { createFluxServer, loadDotEnv } from './server.js';
import type { ContentPart, LLMInferInput, LLMInferOutput, LLMProvider } from './types.js';

class ScriptedProvider implements LLMProvider {
  readonly name = 'ScriptedProvider';
  calls = 0;
  async inferStep(input: LLMInferInput): Promise<LLMInferOutput> {
    this.calls++;
    const make = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}_${input.step}_${name}`, name, args });
    if (input.packet.forkReason === 'step_limit_relay' || input.packet.focusPrompt.includes('relay-job')) {
      if (input.packet.relayDepth) return { content: '', toolCalls: [make('die')] };
      return { content: '', toolCalls: [make('write_board', { entryType: 'fact', content: 'relay step ' + input.step })] };
    }
    if (input.packet.forkedFromId && input.packet.forkReason === 'explicit_fork') return { content: '', toolCalls: [make('die')] };
    if (input.packet.forkedFromId && input.packet.forkReason === 'user_continuation') return { content: '', toolCalls: [make('surface', { message: 'continued', urgency: 'final' }), make('die')] };
    if (input.packet.role === 'steering') return { content: '', toolCalls: [make('die', { keepSnapshot: false })] };
    if (input.packet.id === 'T1' && input.step === 1) return { content: '', toolCalls: [make('write_board', { entryType: 'plan_anchor', content: 'outline' }), make('die')] };
    if (input.packet.focusPrompt.includes('fork-probe')) return { content: '', toolCalls: [make('fork', { fromFiberId: 'T1', focusPrompt: 'branch A' }), make('fork', { fromFiberId: 'T1', focusPrompt: 'branch B' }), make('die')] };
    return { content: '', toolCalls: [make('die')] };
  }
}

let checks = 0;
function check(label: string, condition: unknown) { assert.ok(condition, label); checks++; console.log('[PASS]', label); }

const provider = new ScriptedProvider();
const engine = new FluxEngine({ provider, unlimitedEnergy: true, quiet: true, traceFilePath: null, maxAutoRelays: 4 });
engine.startIntent('outline');
await engine.waitForQuiescence(2000);
const firstSnapshot = engine.getSnapshot();
check('one-step root releases immediately', engine.getTraceEvents().some(e => e.type === 'THOUGHT_DIE' && e.thoughtId === 'T1'));
check('root snapshot archived', firstSnapshot.archivedFibers.some(a => a.id === 'T1'));
check('released scratchpad cleared at runtime', engine['active'].size === 0);
check('plan anchor persisted', engine.blackboard.getActiveEntries().some(e => e.type === 'plan_anchor'));
check('engine reaches clean quiescence', firstSnapshot.isQuiescent);

engine.injectUserInput('confirm');
await engine.waitForQuiescence(2000);
const userFork = engine.getTraceEvents().find(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'user_continuation');
check('idle input forks mainline context after THOUGHT_SPAWN', !!userFork && engine.getTraceEvents().findIndex(e => e.type === 'THOUGHT_SPAWN' && e.thoughtId === userFork.thoughtId) < engine.getTraceEvents().findIndex(e => e.type === 'FIBER_FORK' && e.thoughtId === userFork.thoughtId));
check('user continuation points to T1', userFork?.data?.forkedFromId === 'T1');
check('continuation emits one final surface', engine.getTraceEvents().filter(e => e.type === 'SURFACE_PASS' && e.data?.urgency === 'final').length === 1);
check('continuation archive persists', engine.getSnapshot().archivedFibers.some(a => a.forkedFromId === 'T1'));

const forkProvider = new ScriptedProvider();
const forkEngine = new FluxEngine({ provider: forkProvider, unlimitedEnergy: true, quiet: true, traceFilePath: null });
await new Promise(resolve => setTimeout(resolve, 2));
forkEngine.startIntent('seed');
await forkEngine.waitForQuiescence(2000);
await new Promise(resolve => setTimeout(resolve, 2));
forkEngine.startIntent('fork-probe');
await forkEngine.waitForQuiescence(2000);
check('explicit fork emits FIBER_FORK', forkEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'explicit_fork'));
check('fork inherits released prefix', forkEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && Number(e.data?.inheritedMessages) > 0));
check('explicit branch archived', forkEngine.getSnapshot().archivedFibers.length >= 2);
check('sibling forks independently clone the same frozen prefix', forkEngine.getTraceEvents().filter(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'explicit_fork').length === 2 && new Set(forkEngine.getTraceEvents().filter(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'explicit_fork').map(e => e.data?.inheritedMessages)).size === 1);

const compactProvider = new ScriptedProvider();
const compactEngine = new FluxEngine({ provider: compactProvider, unlimitedEnergy: true, quiet: true, traceFilePath: null, maxArchivedFibers: 1, maxForkContextChars: 1000 });
await new Promise(resolve => setTimeout(resolve, 2));
compactEngine.startIntent('one');
await compactEngine.waitForQuiescence(2000);
await new Promise(resolve => setTimeout(resolve, 2));
compactEngine.startIntent('two');
await compactEngine.waitForQuiescence(2000);
check('bounded archive keeps capacity', compactEngine.getSnapshot().archivedFibers.length <= 1);
check('archive capacity evicts LRU', compactEngine.getTraceEvents().some(e => e.type === 'FIBER_ARCHIVE_EVICT'));
check('archive eviction trace has reason', compactEngine.getTraceEvents().some(e => e.type === 'FIBER_ARCHIVE_EVICT' && e.data?.reason === 'lru_capacity'));

const relayProvider = new ScriptedProvider();
const relayEngine = new FluxEngine({ provider: relayProvider, unlimitedEnergy: true, quiet: true, traceFilePath: null, defaultMaxSteps: 3, maxAutoRelays: 2 });
await new Promise(resolve => setTimeout(resolve, 2));
relayEngine.startIntent('relay-job');
await relayEngine.waitForQuiescence(2000);
check('step limit auto-relays', relayEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'step_limit_relay'));
check('relay depth is bounded', relayEngine.getTraceEvents().filter(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'step_limit_relay').length <= 2);

const steerProvider = new ScriptedProvider();
const steerEngine = new FluxEngine({ provider: steerProvider, unlimitedEnergy: true, quiet: true, traceFilePath: null });
await new Promise(resolve => setTimeout(resolve, 2));
steerEngine.startIntent('active');
steerEngine.injectUserInput('steer');
await steerEngine.waitForQuiescence(2000);
check('mid-flight impulse creates short-lived steering', steerEngine.getTraceEvents().some(e => e.type === 'THOUGHT_DIE' && e.data?.scratchpadClearedMessages && e.thoughtId !== 'T1'));
check('no legacy sleep or wake traces', !steerEngine.getTraceEvents().some(e => (e.type as string).includes('SLEEP') || (e.type as string).includes('WAKE')));
check('THOUGHT_DIE carries archive telemetry', engine.getTraceEvents().filter(e => e.type === 'THOUGHT_DIE').every(e => typeof e.data?.archived === 'boolean' && typeof e.data?.contextChars === 'number' && typeof e.data?.keepSnapshot === 'boolean'));

const joinEngine = new FluxEngine({ provider: { name: 'join', async inferStep(input) {
  const make = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}_${input.step}_${name}`, name, args });
  if (input.packet.id === 'T1') return { content: '', toolCalls: [make('spawn', { focusPrompt: 'child', role: 'probe' }), make('die', { joinFibers: ['T2'], summary: 'parent checkpoint' })] };
  return { content: '', toolCalls: [make('write_board', { entryType: 'fact', content: 'child-result' }), make('die')] };
}, }, unlimitedEnergy: true, quiet: true, traceFilePath: null, maxConcurrency: 2 });
await new Promise(resolve => setTimeout(resolve, 2));
joinEngine.startIntent('join');
await joinEngine.waitForQuiescence(2000);
const joinFork = joinEngine.getTraceEvents().find(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'join_completed');
check('join releases and forks with archived parent prefix', !!joinFork && Number(joinFork.data?.inheritedMessages) > 0);
check('join continuation observes child blackboard delta', joinEngine.getTraceEvents().some(e => e.type === 'THOUGHT_START' && e.thoughtId === joinFork?.thoughtId && JSON.stringify(e.data).includes('child-result')) || joinEngine.getSnapshot().archivedFibers.length > 1);

const fanInEngine = new FluxEngine({ provider: { name: 'fan-in', async inferStep(input) {
  const make = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}_${input.step}_${name}`, name, args });
  if (input.packet.id === 'T1') return { content: '', toolCalls: [make('spawn', { focusPrompt: 'parent left' }), make('spawn', { focusPrompt: 'parent right' }), make('die')] };
  if (input.packet.id === 'T2') return { content: '', toolCalls: [make('spawn', { focusPrompt: 'left child' }), make('die', { joinFibers: ['T4'] })] };
  if (input.packet.id === 'T3') return { content: '', toolCalls: [make('spawn', { focusPrompt: 'right child' }), make('die', { joinFibers: ['T5'] })] };
  if (input.packet.id === 'T4' || input.packet.id === 'T5') return { content: '', toolCalls: [make('write_board', { entryType: 'fact', content: input.packet.focusPrompt }), make('die')] };
  return { content: '', toolCalls: [make('die')] };
}, }, unlimitedEnergy: true, quiet: true, traceFilePath: null, maxConcurrency: 2 });
await new Promise(resolve => setTimeout(resolve, 2));
fanInEngine.startIntent('two parent fan-in');
await fanInEngine.waitForQuiescence(3000);
check('two parents join without deadlock at concurrency two', fanInEngine.getTraceEvents().filter(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'join_completed').length === 2 && fanInEngine.isQuiescent());

const immediateJoinEngine = new FluxEngine({ provider: { name: 'immediate-join', async inferStep(input) {
  const c = (name: string, args: Record<string, unknown> = {}) => ({ id: `immediate-${input.step}-${name}`, name, args });
  return input.packet.forkedFromId ? { content: '', toolCalls: [c('die')] } : { content: '', toolCalls: [c('die', { joinFibers: ['already-completed'] })] };
} }, unlimitedEnergy: true, quiet: true, traceFilePath: null });
await new Promise(resolve => setTimeout(resolve, 2));
immediateJoinEngine.startIntent('immediate join');
await immediateJoinEngine.waitForQuiescence(2000);
check('join forks immediately when all targets already completed', immediateJoinEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'join_completed'));

const staleTools = new ToolRegistry();
staleTools.register({ name: 'external_write', description: 'guarded write', effect: 'write', parametersSchema: { type: 'object' }, async execute() { return 'applied'; } });
let activeForkRejected = false;
const staleEngine = new FluxEngine({ tools: staleTools, provider: { name: 'stale', async inferStep(input) {
  const make = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}_${input.step}_${name}`, name, args });
  if (input.packet.role === 'steering') return { content: '', toolCalls: [make('die', { keepSnapshot: false })] };
  if (input.step === 1) return { content: '', toolCalls: [make('fork', { fromFiberId: 'T1', focusPrompt: 'active fork' }), make('write_board', { entryType: 'fact', content: 'first' })] };
  if (input.step === 2) { activeForkRejected = input.messages.some(m => m.role === 'tool' && m.content.includes('[FORK_REJECTED]')); staleEngine.injectUserInput('pivot stale'); return { content: '', toolCalls: [make('die', { joinFibers: ['T99'] }), make('external_write')] }; }
  return { content: 'revised', toolCalls: [] };
}, }, unlimitedEnergy: true, quiet: true, traceFilePath: null, defaultMaxSteps: 4 });
await new Promise(resolve => setTimeout(resolve, 2));
staleEngine.startIntent('stale');
await staleEngine.waitForQuiescence(2000);
check('active fork rejected and stale die join cleared', activeForkRejected && staleEngine.getTraceEvents().some(e => e.type === 'TOOL_BLOCKED_STALE_WRITE') && staleEngine.getSnapshot().pendingJoins.length === 0);

const reviewTools = new ToolRegistry();
reviewTools.register({ name: 'guarded_write', description: 'guarded', effect: 'write', parametersSchema: { type: 'object' }, async execute() { return 'should not run'; } });
const reviewEngine = new FluxEngine({ tools: reviewTools, provider: { name: 'review', async inferStep(input) {
  const c = (name: string, args: Record<string, unknown> = {}) => ({ id: `review-${input.step}-${name}`, name, args });
  if (input.packet.role === 'steering') return { content: '', toolCalls: [c('die', { keepSnapshot: false })] };
  if (input.packet.role === 'review') return { content: 'review completed safely', toolCalls: [] };
  reviewEngine.injectUserInput('last step pivot', 10);
  return { content: '', toolCalls: [c('guarded_write')] };
} }, unlimitedEnergy: false, quiet: true, traceFilePath: null, maxSessionEnergy: 100, defaultMaxSteps: 1 });
await new Promise(resolve => setTimeout(resolve, 2));
reviewEngine.startIntent('review last step', 10);
await reviewEngine.waitForQuiescence(2000);
check('last-step stale write starts funded review fiber', reviewEngine.getTraceEvents().some(e => e.type === 'THOUGHT_START' && e.data?.role === 'review') && reviewEngine.blackboard.getActiveEntries().some(e => e.content === 'review completed safely'));

const stopEngine = new FluxEngine({ provider: { name: 'stop-join', async inferStep(input) {
  const make = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}_${input.step}_${name}`, name, args });
  if (input.packet.forkReason === 'user_continuation') return { content: 'continued after stop', toolCalls: [] };
  if (input.packet.id === 'T1') return { content: '', toolCalls: [make('spawn', { focusPrompt: 'blocked child' }), make('die', { joinFibers: ['T2'] })] };
  await new Promise<void>(resolve => setTimeout(resolve, 1000));
  return { content: '', toolCalls: [make('die')] };
}, }, unlimitedEnergy: true, quiet: true, traceFilePath: null, maxConcurrency: 2 });
await new Promise(resolve => setTimeout(resolve, 2));
stopEngine.startIntent('stop join');
await new Promise(resolve => setTimeout(resolve, 30));
const stopped = stopEngine.stop('test');
check('stop cancels pending joins and preserves released snapshots', stopped.stopped && stopEngine.getSnapshot().pendingJoins.length === 0 && stopEngine.getSnapshot().archivedFibers.some(a => a.id === 'T1'));
stopEngine.injectUserInput('continue after stop');
await stopEngine.waitForQuiescence(2000);
check('post-stop input continues from archived mainline', stopEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'user_continuation'));

const historyInputs: LLMInferInput[] = [];
const historyTools = new ToolRegistry();
historyTools.register({ name: 'private_read', description: 'read', effect: 'read', parametersSchema: { type: 'object' }, async execute(args) { return 'ordered-' + args.n; } });
const historyEngine = new FluxEngine({ tools: historyTools, provider: { name: 'history', async inferStep(input) {
  historyInputs.push(input);
  const toolCall = { id: `history-${input.step}`, name: 'private_read', args: { n: input.step } };
  return input.step < 5 ? { content: 'private-step-' + input.step, toolCalls: [toolCall] }
    : { content: '', toolCalls: [{ id: 'history-die', name: 'die', args: { keepSnapshot: false } }] };
}, }, unlimitedEnergy: true, quiet: true, traceFilePath: null, defaultMaxSteps: 5 });
await new Promise(resolve => setTimeout(resolve, 2));
historyEngine.startIntent('private history');
await historyEngine.waitForQuiescence(3000);
check('five-step private history preserves ordered tool results then clears scratchpad', JSON.stringify(historyInputs.map(i => i.messages.length)) === JSON.stringify([1, 3, 5, 7, 10]) && historyInputs[4]?.messages.some(m => m.role === 'tool' && m.content === 'ordered-4') && historyEngine.getTraceEvents().some(e => e.type === 'THOUGHT_DIE' && e.data?.archived === false) && historyEngine.getSnapshot().archivedFibers.length === 0);

const prefixInputs: LLMInferInput[] = [];
const prefixEngine = new FluxEngine({ provider: { name: 'prefix', async inferStep(input) {
  if (input.packet.role === 'steering') return { content: '', toolCalls: [{ id: 'steer-die', name: 'die', args: { keepSnapshot: false } }] };
  if (input.packet.parentId) return { content: 'sibling evidence', toolCalls: [] };
  prefixInputs.push(input);
  if (input.step === 1) return { content: '', toolCalls: [{ id: 'spawn-prefix', name: 'spawn', args: { focusPrompt: 'sibling evidence' } }] };
  if (input.step === 2) prefixEngine.injectUserInput('prefix epoch change');
  return input.step === 4 ? { content: 'prefix done', toolCalls: [] } : { content: 'continue', toolCalls: [{ id: 'prefix-fact-' + input.step, name: 'write_board', args: { entryType: 'fact', content: 'own-' + input.step } }] };
}, }, unlimitedEnergy: true, quiet: true, traceFilePath: null, maxConcurrency: 2, defaultMaxSteps: 4 });
await new Promise(resolve => setTimeout(resolve, 2));
prefixEngine.startIntent('prefix invariance');
await prefixEngine.waitForQuiescence(3000);
const immutablePrefix = prefixInputs.every((input, index) => index === 0 || JSON.stringify(input.messages.slice(0, prefixInputs[index - 1]!.messages.length)) === JSON.stringify(prefixInputs[index - 1]!.messages));
check('four inference prefixes remain byte-identical across sibling and epoch deltas', prefixInputs.length === 4 && immutablePrefix && prefixInputs.some(i => JSON.stringify(i.messages).includes('prefix epoch change')));

const requests: string[] = [];
let providerHang = false;
const providerServer = http.createServer(async (request, response) => {
  let body = '';
  for await (const chunk of request) body += chunk;
  requests.push(body);
  if (providerHang) return;
  if (requests.length === 1) { response.writeHead(500).end(); return; }
  const message = requests.length === 2 ? { content: null, tool_calls: [{ id: 'wire-call', type: 'function', function: { name: 'write_board', arguments: '{"entryType":"fact","content":"repaired,}",}' } }] } : { content: 'wire complete' };
  response.end(JSON.stringify({ choices: [{ message }] }));
});
providerServer.listen(0, '127.0.0.1');
await once(providerServer, 'listening');
const providerAddress = providerServer.address();
assert(providerAddress && typeof providerAddress !== 'string');
const liveProvider = new OpenAICompatProvider({ apiKey: 'offline', baseUrl: `http://127.0.0.1:${providerAddress.port}`, retryBaseDelayMs: 1, timeoutRetries: 0, timeoutMs: 1000, instructions: 'test instruction' });
const wireEngine = new FluxEngine({ provider: liveProvider, unlimitedEnergy: true, quiet: true, traceFilePath: null });
await new Promise(resolve => setTimeout(resolve, 2));
wireEngine.startIntent('wire');
await wireEngine.waitForQuiescence(3000);
const wireBody = JSON.parse(requests.at(-1)!);
check('OpenAI wire format, retry and malformed argument repair', requests.length === 3 && JSON.parse(requests[2]!).tools[0].type === 'function' && wireBody.messages.some((m: { role: string; tool_call_id?: string }) => m.role === 'tool' && m.tool_call_id === 'wire-call') && wireEngine.blackboard.getActiveEntries().some(e => e.content === 'repaired,}'));
providerHang = true;
const shortProvider = new OpenAICompatProvider({ apiKey: 'offline', baseUrl: `http://127.0.0.1:${providerAddress.port}`, timeoutRetries: 0, timeoutMs: 30 });
let timedOut = false, aborted = false;
try { await shortProvider.inferStep({ packet: { id: 'T', role: 'coordinator', observedEpoch: 1, step: 1, maxSteps: 1, status: 'running', parentId: null, rootIntentId: 'r', enqueuedEpoch: 1, baseEpoch: 1, energy: 100, focusPrompt: 'timeout', contextTags: [] }, step: 1, maxSteps: 1, messages: [], tools: [] }); } catch (error) { timedOut = String(error).includes('timed out'); }
const abortController = new AbortController();
const abortRequest = liveProvider.inferStep({ packet: { id: 'T', role: 'coordinator', observedEpoch: 1, step: 1, maxSteps: 1, status: 'running', parentId: null, rootIntentId: 'r', enqueuedEpoch: 1, baseEpoch: 1, energy: 100, focusPrompt: 'abort', contextTags: [] }, step: 1, maxSteps: 1, messages: [], tools: [] }, abortController.signal).catch(error => { aborted = String(error).includes('abort'); });
abortController.abort();
await abortRequest;
check('OpenAI timeout and abort handling', timedOut && aborted);
wireEngine.dispose();
providerServer.closeAllConnections();
providerServer.close();

const restored = new FluxEngine({ provider: new ScriptedProvider(), unlimitedEnergy: true, quiet: true, traceFilePath: null });
const hydrated = new FluxEngine({ provider: new ScriptedProvider(), unlimitedEnergy: true, quiet: true, traceFilePath: null });
restored.blackboard.write({ type: 'fact', content: 'exported', createdBy: 'test' });
hydrated.importBlackboard(restored.exportBlackboard());
let isolatedListener = 0;
hydrated.onTrace(() => { throw new Error('isolated subscriber'); });
hydrated.onTrace(() => { isolatedListener++; });
await new Promise(resolve => setTimeout(resolve, 2));
hydrated.startIntent('listener test');
await hydrated.waitForQuiescence(2000);
check('blackboard hydration and trace listener isolation', hydrated.blackboard.getAllEntries().some(e => e.content === 'exported') && isolatedListener > 0);

const studio = createFluxServer({ port: 0, host: '127.0.0.1', traceFilePath: null, quiet: true,
  createEngine: () => new FluxEngine({ provider: new ScriptedProvider(), unlimitedEnergy: true, quiet: true, traceFilePath: null }) });
const studioPort = await studio.start();
const studioSocket = new WebSocket(`ws://127.0.0.1:${studioPort}/ws`);
const studioMessages: Array<{ type: string; event?: { type: string }; snapshot?: { archivedFibers: unknown[]; pendingJoins: unknown[] } }> = [];
studioSocket.on('message', data => studioMessages.push(JSON.parse(data.toString())));
await once(studioSocket, 'open');
studioSocket.send(JSON.stringify({ type: 'start', mode: 'mock', prompt: 'studio test' }));
await new Promise(resolve => setTimeout(resolve, 50));
check('Studio WS snapshot has archive and pending join fields', studioMessages.some(m => m.type === 'state_snapshot' && Array.isArray(m.snapshot?.archivedFibers) && Array.isArray(m.snapshot?.pendingJoins)));
const attachedEngine = new FluxEngine({ provider: new ScriptedProvider(), unlimitedEnergy: true, quiet: true, traceFilePath: null });
const detachStudio = studio.attachEngine(attachedEngine);
await new Promise(resolve => setTimeout(resolve, 2));
attachedEngine.startIntent('attached engine');
await attachedEngine.waitForQuiescence(2000);
attachedEngine.injectUserInput('attached continuation');
await attachedEngine.waitForQuiescence(2000);
await new Promise(resolve => setTimeout(resolve, 10));
await new Promise(resolve => setTimeout(resolve, 2));
attachedEngine.startIntent('studio stop');
attachedEngine.stop('studio test');
check('Studio attachEngine broadcasts FIBER_FORK, snapshots and stop', studio.getEngine() === attachedEngine && studioMessages.some(m => m.type === 'trace' && m.event?.type === 'FIBER_FORK') && studioMessages.some(m => m.type === 'state_snapshot' && m.snapshot?.archivedFibers.length) && attachedEngine.getStatus().isStopped);
detachStudio();
attachedEngine.dispose();
studioSocket.send(JSON.stringify({ type: 'stop' }));
studioSocket.terminate();
await studio.close();

const dotenvFolder = fs.mkdtempSync(path.join(os.tmpdir(), 'flux-dotenv-'));
const dotenvFile = path.join(dotenvFolder, 'fixture.env');
const dotenvKey = 'FLUX_TEST_V2_BOM';
const previousDotenvValue = process.env[dotenvKey];
try {
  delete process.env[dotenvKey];
  fs.writeFileSync(dotenvFile, '\uFEFFexport ' + dotenvKey + ' = "你好=a=b"\r\n', 'utf8');
  const loaded = loadDotEnv(dotenvFile) && process.env[dotenvKey] === '你好=a=b';
  check('loadDotEnv parses BOM, CRLF, quotes and export', loaded);
} finally {
  if (previousDotenvValue === undefined) delete process.env[dotenvKey]; else process.env[dotenvKey] = previousDotenvValue;
  fs.unlinkSync(dotenvFile);
  fs.rmdirSync(dotenvFolder);
}

const budgetRuns: number[] = [];
for (const unlimitedEnergy of [false, true]) {
  const budgetEngine = new FluxEngine({ provider: { name: 'budget', async inferStep(input) {
    budgetRuns.push(input.packet.energy);
    return { content: 'budget step', toolCalls: [{ id: `budget-${input.step}`, name: 'write_board', args: { entryType: 'fact', content: 'budget-' + input.step } }] };
  } }, unlimitedEnergy, maxSessionEnergy: 30, cThink: 10, defaultMaxSteps: 4, quiet: true, traceFilePath: null });
  await new Promise(resolve => setTimeout(resolve, 2));
  budgetEngine.startIntent('budget', 30);
  await budgetEngine.waitForQuiescence(2000);
  const actual = budgetEngine.getTraceEvents().find(e => e.type === 'THOUGHT_DIE')?.data?.stepsExecuted;
  check(`finite/unlimited budget behavior ${unlimitedEnergy ? 'unlimited' : 'finite'}`, actual === (unlimitedEnergy ? 4 : 3));
  budgetEngine.dispose();
}

const compactContextEngine = new FluxEngine({ provider: new ScriptedProvider(), unlimitedEnergy: true, quiet: true, traceFilePath: null, maxForkContextChars: 1000 });
await new Promise(resolve => setTimeout(resolve, 2));
compactContextEngine.startIntent('large context ' + 'x'.repeat(1200));
await compactContextEngine.waitForQuiescence(2000);
compactContextEngine.injectUserInput('continue compacted');
await compactContextEngine.waitForQuiescence(2000);
check('oversized archived context continues through Blackboard compaction', compactContextEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'user_continuation' && e.data?.compacted === true));

let readCount = 0;
const ttlTools = new ToolRegistry();
ttlTools.register({ name: 'cached_read', description: 'read', effect: 'read', parametersSchema: { type: 'object' }, async execute() { readCount++; return 'cached'; } });
const ttlEngine = new FluxEngine({ tools: ttlTools, provider: { name: 'ttl', async inferStep(input) {
  const call = (name: string, args: Record<string, unknown> = {}) => ({ id: `ttl-${input.step}`, name, args });
  return input.step < 3 ? { content: '', toolCalls: [call('cached_read', { same: true })] } : { content: '', toolCalls: [call('die')] };
} }, unlimitedEnergy: true, quiet: true, traceFilePath: null, defaultMaxSteps: 3, toolDedupTtlMs: 5000 });
await new Promise(resolve => setTimeout(resolve, 2));
ttlEngine.startIntent('ttl test');
await ttlEngine.waitForQuiescence(2000);
check('ToolRunner TTL cache reuses read result', readCount === 1 && ttlEngine.getTraceEvents().some(e => e.type === 'TOOL_DEDUP' && e.data?.kind === 'dedup_cache'));

const compiledSdk = await import('../dist/index.js');
check('compiled dist ESM entry exports the engine SDK', typeof compiledSdk.FluxEngine === 'function' && typeof compiledSdk.createFluxServer === 'function');

const largeImage = 'data:image/png;base64,' + 'A'.repeat(100_000);
const multimodalInputs: LLMInferInput[] = [];
const multimodalEngine = new FluxEngine({ provider: { name: 'multimodal-start', async inferStep(input) {
  multimodalInputs.push(input);
  return { content: '', toolCalls: [{ id: `multi-${input.packet.id}-${input.step}`, name: 'die', args: {} }] };
} }, unlimitedEnergy: true, quiet: true, traceFilePath: null });
await new Promise(resolve => setTimeout(resolve, 2));
multimodalEngine.startIntent('', { parts: [{ type: 'image_url', image_url: { url: largeImage, detail: 'high' }, label: 'screenshot', mimeType: 'image/png' }] });
await multimodalEngine.waitForQuiescence(2000);
multimodalEngine.injectUserInput('inspect screenshot');
await multimodalEngine.waitForQuiescence(2000);
const initialParts = multimodalInputs[0]?.messages[0]?.content;
const multimodalFork = multimodalEngine.getTraceEvents().find(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'user_continuation');
const rootAssets = multimodalEngine.blackboard.getAllEntries().find(e => e.type === 'root_intent')?.assets;
check('100KB image context remains compact and blackboard-safe across continuation', Array.isArray(initialParts) && initialParts.some(p => p.type === 'image_url' && p.image_url.url === largeImage) && !!rootAssets?.length && !rootAssets[0]?.url && !JSON.stringify(multimodalEngine.exportBlackboard()).includes('base64,') && !!multimodalFork && multimodalFork.data?.compacted === false && Number(multimodalEngine.getSnapshot().archivedFibers.find(a => a.id === multimodalFork.data?.forkedFromId)?.contextChars) < 48_000 && Array.isArray(multimodalInputs.at(-1)?.messages[0]?.content));
const unsafeImport = multimodalEngine.exportBlackboard();
unsafeImport.entries[0]!.assets = [{ id: 'unsafe-import', kind: 'image', url: 'data:image/png;base64,AAAA' }];
const sanitizedImport = new Blackboard();
sanitizedImport.importState(unsafeImport);
check('Blackboard import sanitizes unsafe asset URLs', !sanitizedImport.getAllEntries()[0]?.assets?.[0]?.url);

const imageOnlyEngine = new FluxEngine({ provider: new ScriptedProvider(), unlimitedEnergy: true, quiet: true, traceFilePath: null });
await new Promise(resolve => setTimeout(resolve, 2));
imageOnlyEngine.startIntent('image only setup');
await imageOnlyEngine.waitForQuiescence(2000);
imageOnlyEngine.injectUserInput('', { parts: [{ type: 'image_url', image_url: { url: 'https://example.test/one.png' } }] });
imageOnlyEngine.injectUserInput('', { parts: [{ type: 'image_url', image_url: { url: 'https://example.test/two.png' } }] });
await imageOnlyEngine.waitForQuiescence(2000);
check('distinct image-only impulses bypass text deduplication', imageOnlyEngine.getTraceEvents().filter(e => e.type === 'EPOCH_BUMP').length === 2 && !imageOnlyEngine.getTraceEvents().some(e => e.type === 'IMPULSE_DEDUP'));

const mediaTools = new ToolRegistry();
mediaTools.register({ name: 'capture_ui', description: 'capture', effect: 'read', parametersSchema: { type: 'object' }, async execute() {
  return { output: 'Captured UI screenshot', parts: [{ type: 'image_url', image_url: { url: 'data:image/png;base64,AAAA' } }], assets: [{ id: 'captured-screen', kind: 'image', url: 'data:image/png;base64,AAAA' }] };
} });
let mediaSecondStep: LLMInferInput | undefined;
const mediaEngine = new FluxEngine({ tools: mediaTools, provider: { name: 'tool-media', async inferStep(input) {
  if (input.step === 1) return { content: '', toolCalls: [{ id: 'capture-1', name: 'capture_ui', args: {} }] };
  mediaSecondStep = input;
  return { content: '', toolCalls: [{ id: 'media-die', name: 'die', args: { keepSnapshot: false } }] };
} }, unlimitedEnergy: true, quiet: true, traceFilePath: null, defaultMaxSteps: 3 });
await new Promise(resolve => setTimeout(resolve, 2));
mediaEngine.startIntent('inspect captured UI');
await mediaEngine.waitForQuiescence(2000);
const mediaMessages = mediaSecondStep?.messages ?? [];
const toolMessageIndex = mediaMessages.findIndex(m => m.role === 'tool' && m.content === 'Captured UI screenshot');
const mediaMessageIndex = mediaMessages.findIndex(m => m.role === 'user' && Array.isArray(m.content) && m.content.some(p => p.type === 'image_url'));
check('tool media arrives in user message and scratchpad is garbage-collected', toolMessageIndex >= 0 && mediaMessageIndex > toolMessageIndex && mediaEngine.getTraceEvents().some(e => e.type === 'THOUGHT_DIE' && e.data?.archived === false) && !JSON.stringify(mediaEngine.exportBlackboard()).includes('base64,'));

let serializedParts: unknown[] = [];
const wireMediaServer = http.createServer(async (_request, response) => {
  let body = '';
  for await (const chunk of _request) body += chunk;
  const reqBody = JSON.parse(body);
  serializedParts = reqBody.messages.find((m: { role: string; content?: unknown }) => m.role === 'user')?.content ?? [];
  response.end(JSON.stringify({ choices: [{ message: { content: 'multimodal ok' } }] }));
});
wireMediaServer.listen(0, '127.0.0.1');
await once(wireMediaServer, 'listening');
const wireMediaAddress = wireMediaServer.address();
assert(wireMediaAddress && typeof wireMediaAddress !== 'string');
const resolvingProvider = new OpenAICompatProvider({ apiKey: 'offline', baseUrl: `http://127.0.0.1:${wireMediaAddress.port}`, resolveAsset: asset => ({ type: 'image_url', image_url: { url: 'https://assets.test/' + asset.id } }) });
await resolvingProvider.inferStep({ packet: { id: 'wire-media', role: 'coordinator', observedEpoch: 1, step: 1, maxSteps: 1, status: 'running', parentId: null, rootIntentId: 'wire-media', enqueuedEpoch: 1, baseEpoch: 1, energy: 100, focusPrompt: 'media', contextTags: [] }, step: 1, maxSteps: 1,
  messages: [{ role: 'user', content: [{ type: 'image_url', image_url: { url: 'https://images.test/a.png', detail: 'low' } }, { type: 'input_audio', input_audio: { data: 'AAAA', format: 'wav' } }, { type: 'asset_ref', asset: { id: 'asset-42', kind: 'image' } }] }], tools: [] });
const serializedContent = serializedParts as Array<{ type?: string; image_url?: { url?: string } }>;
check('OpenAI wire serializes image, audio and hydrated asset_ref content parts', serializedContent.some(p => p.type === 'image_url' && p.image_url?.url === 'https://assets.test/asset-42') && serializedContent.some(p => p.type === 'input_audio'));
wireMediaServer.closeAllConnections(); wireMediaServer.close();

const wsMediaInputs: LLMInferInput[] = [];
const wsMediaServer = createFluxServer({ port: 0, host: '127.0.0.1', traceFilePath: null, quiet: true,
  createEngine: () => new FluxEngine({ provider: { name: 'ws-media', async inferStep(input) {
    wsMediaInputs.push(input);
    return { content: '', toolCalls: [{ id: 'ws-die-' + input.packet.id, name: 'die', args: { keepSnapshot: false } }] };
  } }, unlimitedEnergy: true, quiet: true, traceFilePath: null }) });
const wsMediaPort = await wsMediaServer.start();
const wsMediaSocket = new WebSocket(`ws://127.0.0.1:${wsMediaPort}/ws`);
await once(wsMediaSocket, 'open');
wsMediaSocket.send(JSON.stringify({ type: 'start', prompt: '', parts: [{ type: 'image_url', image_url: { url: 'https://ws.test/start.png' } }] }));
await new Promise(resolve => setTimeout(resolve, 20));
wsMediaSocket.send(JSON.stringify({ type: 'impulse', text: '', parts: [{ type: 'image_url', image_url: { url: 'https://ws.test/impulse.png' } }] }));
await new Promise(resolve => setTimeout(resolve, 40));
check('Studio WebSocket accepts image-only start and impulse', wsMediaInputs.some(i => JSON.stringify(i.messages).includes('https://ws.test/start.png')) && wsMediaInputs.some(i => JSON.stringify(i.messages).includes('https://ws.test/impulse.png')));
wsMediaSocket.terminate();
await wsMediaServer.close();

check('all verification checks completed', checks === 48);

engine.dispose(); forkEngine.dispose(); compactEngine.dispose(); relayEngine.dispose(); steerEngine.dispose(); joinEngine.dispose(); fanInEngine.dispose(); immediateJoinEngine.dispose(); staleEngine.dispose(); reviewEngine.dispose(); stopEngine.dispose(); restored.dispose(); hydrated.dispose(); historyEngine.dispose(); prefixEngine.dispose(); compactContextEngine.dispose(); ttlEngine.dispose(); multimodalEngine.dispose(); imageOnlyEngine.dispose(); mediaEngine.dispose();
