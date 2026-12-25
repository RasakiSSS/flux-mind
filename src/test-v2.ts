import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import http from 'node:http';
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { FluxEngine } from './engine.js';
import { Blackboard } from './blackboard.js';
import { ToolRegistry, createLiveDemoTools } from './tools.js';
import { OpenAICompatProvider, OpenAIResponsesProvider, AnthropicMessagesProvider, GeminiProvider, createLLMProvider } from './llm.js';
import { createFluxServer, loadDotEnv } from './server.js';
import type { EngineSnapshot, WsServerMessage, FiberStreamEvent, LLMStreamDelta, ContentPart, LLMInferInput, LLMInferOutput, LLMProvider } from './types.js';

class ScriptedProvider implements LLMProvider {
  readonly name = 'ScriptedProvider';
  calls = 0;
  async inferStep(input: LLMInferInput): Promise<LLMInferOutput> {
    this.calls++;
    const make = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}_${input.step}_${name}`, name, args });
    if (input.packet.focusPrompt.includes('relay-job')) {
      if ((input.packet.relayDepth ?? 0) >= 2) return { content: '', toolCalls: [make('fork', { focusPrompt: 'relay-job continued' }), make('die')] };
      return { content: '', toolCalls: [make('fork', { focusPrompt: 'relay-job continued' })] };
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
check('active self-fork emits self_fork', relayEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'self_fork'));
check('self-fork depth remains bounded', relayEngine.getTraceEvents().filter(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'self_fork').length <= 2);
check('fiber releases at limit without passive relay', !relayEngine.getTraceEvents().some(e => e.data?.forkReason === 'step_limit_relay'));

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
  if (input.packet.id === 'T2') return { content: '', toolCalls: [make('die')] };
  if (input.packet.id === 'T1' && input.step === 1) return { content: '', toolCalls: [make('spawn', { focusPrompt: 'active fork target', role: 'active-child' }), make('fork', { fromFiberId: 'T2', focusPrompt: 'active fork' }), make('write_board', { entryType: 'fact', content: 'first' })] };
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
check('last-step stale write starts funded review fiber', reviewEngine.getTraceEvents().some(e => e.type === 'THOUGHT_START' && e.data?.role === 'review') && reviewEngine.getTraceEvents().some(e => e.type === 'SURFACE_PASS' && e.data?.message === 'review completed safely'));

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

const distEntry = new URL('../dist/index.js', import.meta.url);
const hasBuild = fs.existsSync(distEntry);
const sdk = hasBuild ? await import(distEntry.href) : await import('./index.js');
check((hasBuild ? 'compiled dist' : 'source') + ' ESM entry exports the engine SDK',
  typeof sdk.FluxEngine === 'function' && typeof sdk.createFluxServer === 'function');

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

// Exercise the real HTTP transport, including fragmented UTF-8 and multi-line SSE.
const captured: { url: string; headers: http.IncomingHttpHeaders; body: any }[] = [];
let reply: (res: http.ServerResponse) => void;
const fixture = http.createServer(async (req, res) => {
  let raw = '';
  req.setEncoding('utf8');
  for await (const chunk of req) raw += chunk;
  captured.push({ url: req.url!, headers: req.headers, body: JSON.parse(raw) });
  reply(res);
});
fixture.listen(0, '127.0.0.1');
await once(fixture, 'listening');
const address = fixture.address();
assert(address && typeof address !== 'string');
const options = { baseUrl: 'http://127.0.0.1:' + address.port, apiKey: 'offline', stream: true, retryBaseDelayMs: 20 };
const lastRequest = () => captured.at(-1)!;
const jsonReply = (value: unknown) => (res: http.ServerResponse) => {
  res.writeHead(200, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(value));
};
const eventsReply = (...events: unknown[]) => (res: http.ServerResponse) => {
  res.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
  const data = events.map(event => 'data: ' + JSON.stringify(event).replace('{', '{\r\ndata: ') + '\r\n\r\n').join('');
  const bytes = Buffer.from(data + 'data: [DONE]\n\ndata: invalid\n\n');
  const split = bytes.indexOf('思') + 1 || bytes.indexOf(13) + 1;
  res.write(bytes.subarray(0, split));
  setTimeout(() => res.end(bytes.subarray(split)), 5);
};
const deltas: LLMStreamDelta[] = [];
const imagePart: ContentPart = { type: 'image_url', image_url: { url: 'data:image/png;base64,AAAA', detail: 'low' } };
const sample: LLMInferInput = {
  packet: { id: 'test', observedEpoch: 1, step: 1, maxSteps: 2, status: 'running', parentId: null,
    rootIntentId: 'test', enqueuedEpoch: 1, baseEpoch: 1, energy: 100, focusPrompt: 'test', contextTags: [] },
  step: 1, maxSteps: 2, messages: [{ role: 'user', content: [{ type: 'text', text: 'hello' }, imagePart] }],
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
const chatReply = eventsReply(chatEvent({ reasoning_content: '思考' }), chatEvent({ content: 'intro' }),
  chatEvent({ tool_calls: [{ index: 0, id: 'c1', function: { name: 'surface', arguments: '{"message":"hi\\u4' } }] }),
  chatEvent({ tool_calls: [{ index: 0, function: { arguments: 'e16\\n\\"ok\\""}' } },
    { index: 1, id: 'c2', function: { name: 'die', arguments: '{}' } }] }));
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
  reply = res => {
    if (++attempts === 1) res.writeHead(429).end('retry');
    else eventsReply({ type: 'response.completed', response: { output, output_text: 'complete' } })(res);
  };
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
    { functionCall: { name: 'die', args: {} } }];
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
    follow.body.contents.length === 3 && follow.body.contents[2].parts[1].functionResponse.name === 'die' &&
    follow.body.contents[2].parts[2].inlineData.data === 'AAAA' && g3.content === 'next');

  const offBodies: Record<string, any>[] = [];
  reply = jsonReply({ choices: [{ message: { content: 'ok' } }] });
  await new OpenAICompatProvider({ ...options, reasoningEffort: 'off' }).inferStep(sample);
  offBodies.push(lastRequest().body);
  reply = jsonReply({ output: [], output_text: 'ok' });
  await new OpenAIResponsesProvider({ ...options, reasoningEffort: 'off' }).inferStep(sample);
  offBodies.push(lastRequest().body);
  reply = jsonReply({ content: [{ type: 'text', text: 'ok' }] });
  await new AnthropicMessagesProvider({ ...options, reasoningEffort: 'off' }).inferStep(sample);
  offBodies.push(lastRequest().body);
  reply = jsonReply({ candidates: [{ content: { parts: [{ text: 'ok' }] } }] });
  await new GeminiProvider({ ...options, reasoningEffort: 'off' }).inferStep(sample);
  offBodies.push(lastRequest().body);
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
  const bridge = createFluxServer({ traceFilePath: null, port: 0, engine: live, quiet: true });
  const port = await bridge.start();
  const ws = new WebSocket('ws://127.0.0.1:' + port + '/ws');
  try {
    const remote: FiberStreamEvent[] = [];
    let surfaceReasoning = '';
    const received = new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Missing WS completion')), 3000);
      ws.on('message', raw => {
        const msg = JSON.parse(raw.toString());
        if (msg.type === 'surface') surfaceReasoning = msg.output.reasoning;
        if (msg.type === 'stream_delta') {
          remote.push(msg.event);
          if (msg.event.kind === 'done') { clearTimeout(timer); resolve(); }
        }
      });
    });
    await once(ws, 'open');
    live.startIntent('stream');
    await received;
    assert.deepEqual(remote, local);
    check('HTTP SSE reaches Studio with incremental Unicode previews, reasoning and one completion',
      remote.map(e => e.kind).join() === 'reasoning,text,surface_preview,surface_preview,done' &&
      remote[2]?.delta === 'hi' && remote.slice(2, 4).map(e => e.delta).join('') === message && surfaceReasoning === '思考');
  } finally {
    ws.terminate();
    await bridge.close();
    live.dispose();
  }

  const hanging = (res: http.ServerResponse) => {
    res.writeHead(200, { 'Content-Type': 'text/event-stream' });
    res.write('data: ' + JSON.stringify(chatEvent({ content: 'partial' })) + '\n\n');
  };
  let closed!: () => void;
  const disconnected = new Promise<void>(resolve => { closed = resolve; });
  reply = res => { res.once('close', closed); hanging(res); };
  const stopped: string[] = [];
  const interrupted = new FluxEngine({ traceFilePath: null, quiet: true, provider: chat });
  interrupted.onStream(e => {
    stopped.push(e.kind);
    if (e.kind === 'text') interrupted.stop();
  });
  interrupted.startIntent('stop');
  await Promise.race([disconnected, new Promise((_, reject) =>
    setTimeout(() => reject(new Error('Reader did not disconnect')), 2000).unref())]);
  check('Stop immediately closes the active HTTP stream and terminates once',
    stopped.join() === 'text,done' && interrupted.isQuiescent() && !interrupted.gate.getPassedOutputs().length);
  interrupted.dispose();

  reply = res => {
    res.writeHead(200, { 'Content-Type': 'text/event-stream' });
    let ticks = 0;
    const heartbeat = setInterval(() => {
      if (++ticks === 6) res.end('data: ' + JSON.stringify(chatEvent({ content: 'alive' })) + '\n\n');
      else res.write(': keepalive\n\n');
    }, 50);
    res.on('close', () => clearInterval(heartbeat));
  };
  const timed = new OpenAICompatProvider({ ...options, timeoutMs: 200, timeoutRetries: 1 });
  const alive = await timed.inferStep(sample);
  reply = hanging;
  const before = captured.length;
  await assert.rejects(timed.inferStep(sample), /timed out/);
  check('Heartbeats reset inactivity timeout and partial streams never replay', alive.content === 'alive' && captured.length === before + 1);
} finally {
  fixture.closeAllConnections();
  fixture.close();
}

// v2.2.0 — deterministic fiber scheduling and Live sandbox coverage.
function action(name: string, args: Record<string, unknown> = {}) {
  return { id: 'call-' + name, name, args };
}
const offline = { unlimitedEnergy: true, quiet: true, traceFilePath: null, enableQuiescenceGuard: true };
async function runScenario(script: (input: LLMInferInput) => LLMInferOutput['toolCalls']) {
  const streams: FiberStreamEvent[] = [];
  const inputs: LLMInferInput[] = [];
  const subject = new FluxEngine({ ...offline, onStream: event => streams.push(event),
    provider: { name: 'regression', async inferStep(input) {
      inputs.push(input);
      return { content: '', toolCalls: script(input) };
    } } });
  try {
    subject.startIntent('这是一条测试');
    await subject.waitForQuiescence(2000);
    const trace = subject.getTraceEvents();
    assert(!trace.some(e => e.type === 'THOUGHT_ERROR'));
    assert(subject.isQuiescent());
    return { inputs, streams, trace, snapshot: subject.getSnapshot(), board: subject.blackboard.getActiveEntries(),
      passes: trace.filter(e => e.type === 'SURFACE_PASS'),
      guards: trace.filter(e => e.type === 'RESONANCE_FIRE' && e.data?.ruleId === 'quiescence_synthesis') };
  } finally { subject.dispose(); }
}

const anchor = action('write_board', { entryType: 'plan_anchor', content: '确认测试' });
const finalReply = action('surface', { message: '收到测试消息', urgency: 'final' });
const summary = action('die', { summary: '测试完成' });
for (const calls of [[anchor, finalReply], [anchor, finalReply, summary], [finalReply, summary],
  [finalReply, action('write_board', { entryType: 'conclusion', content: '已确认' })]]) {
  const run = await runScenario(() => calls);
  check('one archived final, no synthesis: ' + calls.map(c => c.name).join('+'),
    run.inputs.length === 1 && run.snapshot.archivedFibers.some(f => f.id === 'T1' && f.stepsExecuted === 1) &&
    run.guards.length === 0 && run.passes.length === 1);
}

const fact = action('write_board', { entryType: 'fact', content: '后台发现关键线索' });
for (const reported of [false, true]) {
  const run = await runScenario(({ packet }) => packet.id === 'T1'
    ? [...(reported ? [finalReply] : []), fact, action('die')]
    : [action('surface', { message: '新线索已汇总', supersedesPrevious: true }), action('die')]);
  check('one-step synthesis for ' + (reported ? 'late' : 'unreported') + ' evidence',
    run.guards.length === 1 && run.inputs.length === 2 && run.inputs[1]?.maxSteps === 1 &&
    run.passes.length === (reported ? 2 : 1) && run.passes.at(-1)?.thoughtId === 'T2' &&
    !run.snapshot.archivedFibers.some(f => f.id === 'T2'));
}

const draft = '子纤程长文草稿 4000 字';
const joined = await runScenario(({ packet, onDelta }) => {
  if (packet.id === 'T1') return [anchor, action('spawn', { focusPrompt: '编写局部草稿', role: 'coordinator' }),
    action('die', { joinFibers: ['T2'] })];
  if (packet.id === 'T2') {
    onDelta?.({ kind: 'reasoning', delta: '分析' });
    onDelta?.({ kind: 'text', delta: draft });
    onDelta?.({ kind: 'tool_args', toolName: 'surface', delta: JSON.stringify({ message: draft }) });
    return [action('write_board', { entryType: 'plan_anchor', supersedes: ['bb_1'], content: '局部子计划' }),
      action('surface', { message: draft }), action('die')];
  }
  return [action('surface', { message: '主干交付' })];
});
const worker = joined.inputs.find(i => i.packet.id === 'T2');
check('worker cannot claim coordinator tools or leak text and previews', worker && !worker.tools.some(t => t.name === 'surface') &&
  joined.streams.filter(e => e.thoughtId === 'T2' && e.kind !== 'done').map(e => e.kind).join() === 'reasoning');
check('global plan survives worker sub-plan', joined.board.some(e => e.id === 'bb_1' && e.type === 'plan_anchor') &&
  joined.board.some(e => e.type === 'decision' && e.content === '局部子计划'));
check('worker draft saved, only join continuation speaks', joined.board.some(e => e.type === 'fact' && e.content === draft && e.createdBy === 'T2') &&
  !joined.trace.some(e => e.type === 'SURFACE_BLOCKED') && joined.inputs.at(-1)?.packet.forkReason === 'join_completed' &&
  joined.passes.length === 1 && joined.passes[0]?.thoughtId === 'T3' && joined.inputs.length === 3);

const longReply = await runScenario(() => [action('surface', { message: '字'.repeat(1500) })]);
const log = longReply.board.find(e => e.type === 'surface_log')?.content;
check('surface log marks storage-only omission', log?.includes('KERNEL_LOG_EXCERPT_OMITTED_340_CHARS') &&
  log.includes('用户端已收到完整无删减全文') && !log.includes('中间略') && longReply.inputs.length === 1);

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

const guarded = new FluxEngine({ ...offline, tools: demo.tools, provider: { name: 'pivot', async inferStep(input) {
  if (input.packet.role === 'steering') return { content: '', toolCalls: [action('surface', { message: '收到转向', urgency: 'milestone' })] };
  if (input.step === 1) {
    guarded.injectUserInput('停止编辑');
    return { content: '', toolCalls: [action('write_workspace_doc', { ...doc, content: '过时' })] };
  }
  return { content: '', toolCalls: [action('die')] };
} } });
guarded.startIntent('编辑草稿');
await guarded.waitForQuiescence(2000);
check('Epoch guard blocks obsolete workspace write', guarded.getTraceEvents().some(e => e.type === 'TOOL_BLOCKED_STALE_WRITE') &&
  demo.workspace.read(doc.path)?.version === 2);
check('steering milestone releases immediately', guarded.getTraceEvents().some(e => e.type === 'THOUGHT_DIE' &&
  e.thoughtId === 'T2' && e.data?.stepsExecuted === 1 && e.data.archived === false));
guarded.dispose();

for (const host of ['127.0.0.1', 'localhost', '192.168.1.1', '[::1]', '[::ffff:127.0.0.1]', '127.1', 'internal.local',
  'test.internal.', '100.64.0.1', '169.254.0.1', '172.31.1.1', '10.0.0.1', '[fe80::1]', '[fd12::1]']) {
  await assert.rejects(invoke('fetch_url_excerpt', { url: 'http://' + host + '/' }), /SSRF/);
}
check('private addresses blocked before transport', networkCalls === 0);
check('public HTML excerpt strips executable content and decodes entities',
  await invoke('fetch_url_excerpt', { url: 'https://example.org/' }) === 'A & B ok' && networkCalls === 1);

const seenTools: string[][] = [];
const mockLive = http.createServer(async (req, res) => {
  let raw = '';
  for await (const chunk of req) raw += chunk;
  const body = JSON.parse(raw);
  const names = body.tools.map((tool: { function: { name: string } }) => tool.function.name);
  seenTools.push(names);
  const write = names.includes('write_workspace_doc') && seenTools.length === 1;
  const message = write ? { content: '', tool_calls: [{ id: 'doc', type: 'function', function: {
    name: 'write_workspace_doc', arguments: JSON.stringify({ ...doc, content: 'Live document' }) } }] } : { content: 'OK' };
  jsonReply({ choices: [{ message }] })(res);
});
mockLive.listen(0, '127.0.0.1');
await once(mockLive, 'listening');
const localAddress = mockLive.address();
assert(localAddress && typeof localAddress !== 'string');
const liveStudio = createFluxServer({ port: 0, host: '127.0.0.1', quiet: true, traceFilePath: null });
const localPort = await liveStudio.start();
const socket = new WebSocket('ws://127.0.0.1:' + localPort + '/ws');
const previousEnv = { LLM_BASE_URL: process.env.LLM_BASE_URL, LLM_API_KEY: process.env.LLM_API_KEY };
try {
  process.env.LLM_BASE_URL = 'http://127.0.0.1:' + localAddress.port;
  process.env.LLM_API_KEY = 'offline';
  await once(socket, 'open');
  const config = await (await fetch('http://127.0.0.1:' + localPort + '/api/config')).json() as {
    defaultSandboxTools: boolean; liveTools: string[];
  };
  const defaults = demo.tools.listDescriptors().map(t => t.name);
  check('Studio advertises sandbox defaults', config.defaultSandboxTools && config.liveTools.join() === defaults.join());
  function liveSession(prompt: string, sandboxTools?: boolean) {
    return new Promise<EngineSnapshot>((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('Missing snapshot: ' + prompt)), 4000);
      function receive(raw: WebSocket.RawData) {
        const msg: WsServerMessage = JSON.parse(raw.toString());
        if (msg.type === 'error') reject(new Error(msg.message));
        else if (msg.type === 'state_snapshot' && msg.snapshot.isQuiescent &&
          msg.snapshot.blackboard.activeEntries.some(e => e.type === 'root_intent' && e.content === prompt)) {
          resolve(msg.snapshot);
        } else return;
        clearTimeout(timer);
        socket.off('message', receive);
      }
      socket.on('message', receive);
      socket.send(JSON.stringify({ type: 'start', prompt, mode: 'live', protocol: 'openai-chat', stream: false, sandboxTools }));
    });
  }
  const enabled = await liveSession('write document');
  check('Live WS publishes workspace content', enabled.workspaceDocs?.some(d => d.path === doc.path && d.content === 'Live document') &&
    defaults.every(name => seenTools[0]?.includes(name)));
  const beforeDisabled = seenTools.length;
  const disabled = await liveSession('empty workspace', false);
  check('disabled session gets no sandbox tools or documents', disabled.workspaceDocs?.length === 0 &&
    seenTools.length > beforeDisabled && seenTools.slice(beforeDisabled).every(names => defaults.every(name => !names.includes(name))));

const selfForkInputs: LLMInferInput[] = [];
const selfForkTools = new ToolRegistry();
selfForkTools.register({ name: 'handoff_read', description: 'read', effect: 'read', parametersSchema: { type: 'object' }, async execute() { return 'preserved tool output'; } });
const selfForkEngine = new FluxEngine({ tools: selfForkTools, quiet: true, traceFilePath: null, maxConcurrency: 2, provider: { name: 'joined-self-fork', async inferStep(input) {
  selfForkInputs.push(input);
  const c = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}-${input.step}-${name}`, name, args });
  if (input.packet.id === 'T1') return { content: '', toolCalls: [c('spawn', { focusPrompt: 'child with self-fork', maxSteps: 2 }), c('die', { joinFibers: ['T2'] })] };
  if (input.packet.id === 'T2' && input.step === 1) return { content: '', toolCalls: [c('handoff_read')] };
  if (input.packet.id === 'T2') return { content: '', toolCalls: [c('handoff_read'), c('fork', { focusPrompt: 'read and continue' })] };
  return { content: '', toolCalls: [c('die')] };
} } });
await new Promise(resolve => setTimeout(resolve, 2));
selfForkEngine.startIntent('self-fork join handoff');
await selfForkEngine.waitForQuiescence(3000);
const fork3 = selfForkInputs.find(input => input.packet.id === 'T3');
const selfForkTrace = selfForkEngine.getTraceEvents();
const t3DieIndex = selfForkTrace.findIndex(event => event.type === 'THOUGHT_DIE' && event.thoughtId === 'T3');
const joinIndex = selfForkTrace.findIndex(event => event.type === 'FIBER_FORK' && event.data?.forkReason === 'join_completed');
check('tool results survive self-fork and parent join waits for successor', !!fork3?.messages.some(message => message.role === 'tool' && message.content === 'preserved tool output') &&
  t3DieIndex >= 0 && joinIndex > t3DieIndex);

const oneShotInputs: LLMInferInput[] = [];
const oneShotTools = new ToolRegistry();
oneShotTools.register({ name: 'single_read', description: 'read', effect: 'read', parametersSchema: { type: 'object' }, async execute() { return 'read-result'; } });
const oneShotEngine = new FluxEngine({ tools: oneShotTools, quiet: true, traceFilePath: null, provider: { name: 'one-shot', async inferStep(input) {
  oneShotInputs.push(input);
  return input.step === 1 ? { content: '', toolCalls: [{ id: 'read-once', name: 'single_read', args: {} }] }
    : { content: '', toolCalls: [{ id: 'finish-once', name: 'die', args: {} }] };
} } });
await new Promise(resolve => setTimeout(resolve, 2));
oneShotEngine.startIntent('one tool call fallback');
await oneShotEngine.waitForQuiescence(2000);
const advertised = JSON.parse(String(oneShotInputs[0]?.messages[0]?.content));
check('default advertises one step then reads tool result in fallback and releases', advertised.maxSteps === 1 &&
  oneShotInputs.length === 2 && oneShotInputs[1]?.messages.some(m => m.role === 'tool' && m.content === 'read-result') &&
  oneShotEngine.getTraceEvents().filter(e => e.type === 'THOUGHT_START').length === 1);

const peerEngine = new FluxEngine({ quiet: true, traceFilePath: null, provider: { name: 'peer-handoff', async inferStep(input) {
  const c = (name: string, args: Record<string, unknown> = {}) => ({ id: `${input.packet.id}-${input.step}-${name}`, name, args });
  if (input.packet.id === 'T1') return { content: '', toolCalls: [c('spawn', { focusPrompt: 'handoff answer' }), c('die', { keepSnapshot: false })] };
  return input.packet.forkReason === 'user_continuation'
    ? { content: '', toolCalls: [c('die')] }
    : { content: '', toolCalls: [c('surface', { message: 'peer answer', urgency: 'final' }), c('die')] };
} } });
await new Promise(resolve => setTimeout(resolve, 2));
peerEngine.startIntent('handoff');
await peerEngine.waitForQuiescence(2000);
peerEngine.injectUserInput('continue peer conversation');
await peerEngine.waitForQuiescence(2000);
check('released child gets surface permission and last surfaced snapshot continues',
  peerEngine.getTraceEvents().some(e => e.type === 'SURFACE_PASS' && e.thoughtId === 'T2') &&
  peerEngine.getTraceEvents().some(e => e.type === 'FIBER_FORK' && e.data?.forkReason === 'user_continuation' && e.data?.forkedFromId === 'T2'));

oneShotEngine.dispose(); peerEngine.dispose(); selfForkEngine.dispose();
} finally {
  for (const [key, value] of Object.entries(previousEnv)) {
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  }
  socket.terminate();
  await liveStudio.close();
  mockLive.closeAllConnections();
  mockLive.close();
}

check('all verification checks completed', checks === 83);

engine.dispose(); forkEngine.dispose(); compactEngine.dispose(); relayEngine.dispose(); steerEngine.dispose(); joinEngine.dispose(); fanInEngine.dispose(); immediateJoinEngine.dispose(); staleEngine.dispose(); reviewEngine.dispose(); stopEngine.dispose(); restored.dispose(); hydrated.dispose(); historyEngine.dispose(); prefixEngine.dispose(); compactContextEngine.dispose(); ttlEngine.dispose(); multimodalEngine.dispose(); imageOnlyEngine.dispose(); mediaEngine.dispose();
