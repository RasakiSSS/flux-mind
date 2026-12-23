export type BlackboardEntryType =
  | 'root_intent'
  | 'user_impulse'
  | 'steering_summary'
  | 'plan_anchor'
  | 'pending_tool'
  | 'surface_log'
  | 'system_error'
  | 'fact'
  | 'hypothesis'
  | 'tool_result'
  | 'decision'
  | 'conclusion';

export interface BlackboardEntry {
  id: string;
  epoch: number;
  type: BlackboardEntryType;
  content: string;
  tags: string[];
  salience: number;
  supersedes?: string[];
  createdBy: string;
  timestamp: number;
}

export interface BlackboardSerializedState {
  version: 1;
  epoch: number;
  seq: number;
  entries: BlackboardEntry[];
  supersededIds: string[];
}

export interface BlackboardWriteInput {
  id?: string;
  epoch?: number;
  type: BlackboardEntryType;
  content: string;
  tags?: string[];
  salience?: number;
  supersedes?: string | string[];
  createdBy: string;
  timestamp?: number;
}

export type FiberStatus = 'queued' | 'running' | 'waiting_tool' | 'sleeping' | 'dead' | 'stopped' | 'evicted';

export interface ActiveSiblingInfo {
  id: string;
  role?: string;
  status: 'running' | 'waiting_tool' | 'sleeping';
  step: number;
  maxSteps: number;
  baseEpoch: number;
  energy: number;
  focusPrompt: string;
  runningMs: number;
}

export interface ThoughtPacket {
  id: string;
  role?: string;
  observedEpoch: number;
  step: number;
  maxSteps: number;
  status: FiberStatus;
  sleepReason?: string;
  wakeOnTags?: string[];
  waitForFibers?: string[];
  parentId: string | null;
  rootIntentId: string;
  enqueuedEpoch: number;
  baseEpoch: number;
  energy: number;
  unlimitedEnergy?: boolean;
  focusPrompt: string;
  contextTags: string[];
  pinnedEntryIds?: string[];
  activeSiblings?: ActiveSiblingInfo[];
}

export type FiberPacket = ThoughtPacket;

export interface InjectUserInputResult {
  epoch: number;
  deduplicated: boolean;
}

export type SurfaceUrgency = 'stream_chunk' | 'milestone' | 'final';

export type TraceEventType =
  | 'FIBER_SLEEP'
  | 'FIBER_WAKE'
  | 'FIBER_STEP'
  | 'THOUGHT_START'
  | 'THOUGHT_DIE'
  | 'THOUGHT_SPAWN'
  | 'THOUGHT_ERROR'
  | 'THOUGHT_DEDUP'
  | 'THOUGHT_EVICTED_STALE'
  | 'BOARD_WRITE'
  | 'BOARD_SUPERSEDE'
  | 'BOARD_BLOCKED_STALE_CONTROL'
  | 'TOOL_DISPATCH'
  | 'TOOL_DONE'
  | 'TOOL_DEDUP'
  | 'TOOL_BLOCKED_STALE_WRITE'
  | 'EPOCH_BUMP'
  | 'IMPULSE_DEDUP'
  | 'ENERGY_DROP'
  | 'SESSION_BUDGET_CAPPED'
  | 'RESONANCE_FIRE'
  | 'SURFACE_PASS'
  | 'SURFACE_BLOCKED'
  | 'ENGINE_STOPPED'
  | 'ENGINE_QUIESCENT';

export interface TraceEvent {
  timestamp: number;
  elapsedMs: number;
  type: TraceEventType;
  epoch: number;
  thoughtId?: string;
  parentId?: string | null;
  energy?: number;
  summary: string;
  data?: Record<string, unknown>;
}

export type ToolEffect = 'read' | 'write';

export interface ToolDescriptor {
  name: string;
  description: string;
  effect: ToolEffect;
  parametersSchema: Record<string, unknown>;
}

export interface ToolDefinition extends ToolDescriptor {
  execute: (args: Record<string, unknown>, signal?: AbortSignal) => Promise<string>;
}

export interface LLMToolCall {
  id: string;
  name: string;
  args: Record<string, unknown>;
}

export type ChatMessage =
  | { role: 'system'; content: string }
  | { role: 'user'; content: string }
  | { role: 'assistant'; content: string; toolCalls?: LLMToolCall[] }
  | { role: 'tool'; toolCallId: string; name: string; content: string };

export interface LLMInferInput {
  packet: ThoughtPacket;
  step: number;
  maxSteps: number;
  messages: readonly ChatMessage[];
  tools: ToolDescriptor[];
}

export interface LLMInferOutput {
  content: string;
  toolCalls: LLMToolCall[];
}

export interface LLMProvider {
  readonly name: string;
  inferStep(input: LLMInferInput, signal?: AbortSignal): Promise<LLMInferOutput>;
}

export interface SurfaceRequest {
  thoughtId: string;
  baseEpoch: number;
  currentEpoch: number;
  message: string;
  confidence?: number;
  tags?: string[];
  supersedesPrevious?: boolean;
  urgency?: SurfaceUrgency;
}

export interface SurfaceOutput {
  id: string;
  thoughtId: string;
  baseEpoch: number;
  epoch: number;
  message: string;
  confidence: number;
  tags: string[];
  urgency: SurfaceUrgency;
  supersedesPrevious: boolean;
  upgradedFrom?: string;
  breakoutReason?: string;
  timestamp: number;
}

export type SurfaceBlockReason = 'stale_epoch' | 'duplicate_window' | 'empty_message';

export interface SurfaceBlockedRecord {
  thoughtId: string;
  baseEpoch: number;
  currentEpoch: number;
  message: string;
  urgency: SurfaceUrgency;
  reason: SurfaceBlockReason;
  detail: string;
  timestamp: number;
}

export type SurfaceDecision =
  | { passed: true; output: SurfaceOutput }
  | { passed: false; record: SurfaceBlockedRecord };

export interface ResonanceRule {
  id: string;
  name: string;
  description: string;
  match: (activeEntries: BlackboardEntry[], latestEntry: BlackboardEntry) => boolean;
  cooldownMs: number;
  triggerEnergy: number;
  focusPrompt: string;
  contextTags: string[];
}

export interface EngineEnergyLedger {
  unlimitedEnergy: boolean;
  cThink: number;
  eMin: number;
  maxSessionEnergy: number;
  totalEnergyInjected: number;
  remainingSessionBudget: number;
  resonanceEnergyPool: number;
  resonanceEnergyUsed: number;
}

export interface InFlightToolInfo {
  dispatchId: string;
  toolName: string;
  args: Record<string, unknown>;
  effect: ToolEffect;
  originThoughtId: string;
  pendingEntryId: string;
  startedAt: number;
  waiterCount: number;
}

export interface EngineSnapshot {
  timestamp: number;
  mode: 'mock' | 'live' | 'idle';
  scenario?: 's1' | 's2';
  timeScale?: number;
  epoch: number;
  rootIntentId: string | null;
  isQuiescent: boolean;
  isStopped: boolean;
  activeThoughts: ThoughtPacket[];
  sleepingThoughts: ThoughtPacket[];
  queuedThoughts: ThoughtPacket[];
  inFlightTools: InFlightToolInfo[];
  energyLedger: EngineEnergyLedger;
  blackboard: {
    totalEntries: number;
    halfLifeMs: number;
    activeEntries: BlackboardEntry[];
    allEntries: BlackboardEntry[];
    supersededIds: string[];
  };
  surfaces: {
    passed: SurfaceOutput[];
    blocked: SurfaceBlockedRecord[];
    blockedCount: number;
  };
  recentTraces: TraceEvent[];
}

export type WsClientMessage =
  | {
      type: 'start';
      prompt: string;
      mode?: 'mock' | 'live';
      scenario?: 's1' | 's2';
      energy?: number;
      unlimitedEnergy?: boolean;
      timeScale?: number;
    }
  | { type: 'impulse'; text: string; energy?: number }
  | { type: 'stop'; reason?: string }
  | { type: 'supersede_entry'; entryId: string; reason?: string }
  | { type: 'snapshot' };

export interface StopEngineResult {
  stopped: boolean;
  epoch: number;
  abortedThoughts: number;
  droppedQueued: number;
  cancelledTools: number;
}

export type WsServerMessage =
  | { type: 'trace'; event: TraceEvent }
  | { type: 'surface'; output: SurfaceOutput }
  | { type: 'state_snapshot'; snapshot: EngineSnapshot }
  | { type: 'error'; message: string };
