import assert from 'node:assert/strict';
import { FluxEngine } from './engine.js';
import { MockScenarioProvider, installMockImpulses } from './llm.js';
import { createDefaultTools } from './tools.js';
import { createProdSlowQueryResonanceRule } from './resonance.js';
import type { TraceEventType } from './types.js';

const engine = new FluxEngine({
  provider: new MockScenarioProvider(), tools: createDefaultTools(),
  maxSessionEnergy: 500, resonanceRules: [createProdSlowQueryResonanceRule()], traceFilePath: null,
  onSurface: output => console.log(output.message),
});
installMockImpulses(engine);
engine.startIntent('订单服务延迟飙升，请调查原因并给出方案。', 120);
await engine.waitForQuiescence(5000);
const traces = engine.getTraceEvents();
const events = (type: TraceEventType, id?: string) =>
  traces.filter(t => t.type === type && (!id || t.thoughtId === id));
const board = engine.blackboard.getActiveEntries();
function check(label: string, ok: unknown) {
  assert.ok(ok, label);
  console.log('[PASS]', label);
}
check('T1 published a plan', board.some(e => e.type === 'plan_anchor' && e.createdBy === 'T1'));
check('Two independent peers', events('THOUGHT_SPAWN').filter(e => e.parentId === 'T1').length === 2);
check('Root released before peers started', traces.indexOf(events('THOUGHT_DIE', 'T1')[0]!) < traces.indexOf(events('THOUGHT_START', 'T2')[0]!));
check('Single-flight log read', events('TOOL_DEDUP').some(e => e.data?.kind === 'dedup_inflight' && e.data.toolName === 'query_logs'));
check('Two impulses', events('EPOCH_BUMP').length === 2);
const done = events('TOOL_DONE');
check('Three jobs, two successors', done.length === 3 && new Set(done.map(e => e.data?.relayThoughtId)).size === 2);
check('Relays outlive origin', done.every(e => traces.indexOf(events('THOUGHT_DIE', e.thoughtId)[0]!) < traces.indexOf(e)));
check('All relay edges resolve', done.every(e => events('THOUGHT_START', String(e.data?.relayThoughtId)).length === 1));
const blocked = events('TOOL_BLOCKED_STALE_WRITE')[0];
check('DDL blocked', blocked?.data?.toolName === 'execute_ddl' && !events('TOOL_DISPATCH').some(e => e.data?.toolName === 'execute_ddl'));
check('Fresh review', events('THOUGHT_START', String(blocked?.data?.reviewThoughtId)).some(e => e.epoch === 3 && e.data?.role === 'review'));
check('Review recorded decision', board.some(e => e.content.includes('已拦截写入')));
check('Evidence triggered resonance', events('RESONANCE_FIRE').length === 1);
check('No pending I/O', !board.some(e => e.type === 'pending_tool'));
check('Scratchpads cleared', events('THOUGHT_DIE').every(e => e.data?.scratchpadClearedMessages === 2));
check('One final delivery', events('SURFACE_PASS').length === 1 && events('SURFACE_PASS')[0]?.data?.urgency === 'final');
check('Clean shutdown', !events('THOUGHT_ERROR').length && engine.isQuiescent());
engine.dispose();
