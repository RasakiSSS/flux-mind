import assert from 'node:assert/strict';
import { FluxEngine } from './engine.js';
import { MockScenarioProvider, installMockImpulses } from './llm.js';
import { createDefaultTools } from './tools.js';
import { createProdSlowQueryResonanceRule } from './resonance.js';
import type { TraceEventType } from './types.js';

const engine = new FluxEngine({
  provider: new MockScenarioProvider(), tools: createDefaultTools(),
  resonanceRules: [createProdSlowQueryResonanceRule()], traceFilePath: null,
  onSurface: output => console.log(output.message),
});
installMockImpulses(engine);
engine.startIntent('订单服务延迟飙升，请调查原因并给出方案。');
await engine.waitForQuiescence(5000);
const traces = engine.getTraceEvents();
const events = (type: TraceEventType, id?: string) =>
  traces.filter(t => t.type === type && (!id || t.thoughtId === id));
const board = engine.blackboard.getActiveEntries();
function check(label: string, ok: unknown) {
  assert.ok(ok, label);
  console.log('[PASS]', label);
}
check('Coordinator published a plan', board.some(e => e.type === 'plan_anchor'));
check('Two parallel children', events('THOUGHT_SPAWN').filter(e => e.parentId === 'T1').length === 2);
check('Parent continued while probes ran', events('FIBER_STEP', 'T1')[0]?.data?.step === 2 &&
  traces.findIndex(e => e.type === 'FIBER_STEP') < traces.findIndex(e => e.type === 'THOUGHT_DIE'));
check('Single-flight log read', events('TOOL_DEDUP').some(e => e.data?.kind === 'dedup_inflight'));
check('Both steering impulses', events('EPOCH_BUMP').length === 2);
check('Coordinator released and forked after join', events('THOUGHT_DIE', 'T1').length === 1 &&
  events('FIBER_FORK').some(e => e.data?.forkedFromId === 'T1' && e.data?.forkReason === 'join_completed'));
check('Stale write blocked and revised', events('TOOL_BLOCKED_STALE_WRITE', 'T3').length === 1 &&
  board.some(e => e.content.includes('已拦截写入')) && !board.some(e => e.content.includes('WRITE_APPLIED')));
check('Evidence triggered resonance', events('RESONANCE_FIRE').length === 1);
check('Scratchpads cleared', events('THOUGHT_DIE').length >= 6 &&
  events('THOUGHT_DIE').every(e => Number(e.data?.scratchpadClearedMessages) > 0));
check('Tail delta and final delivery', events('FIBER_FORK').some(e => e.data?.forkReason === 'join_completed' && Number(e.data?.inheritedMessages) > 0) &&
  events('SURFACE_PASS').some(e => e.data?.urgency === 'final') && !events('THOUGHT_ERROR').length);
engine.dispose();
