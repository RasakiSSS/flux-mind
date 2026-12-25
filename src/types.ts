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

export type AssetKind = 'image' | 'audio' | 'file';
export type LLMProtocol = 'openai-chat' | 'openai-responses' | 'anthropic' | 'gemini';
export type ReasoningEffort = 'off' | 'low' | 'medium' | 'high' | 'xhigh' | 'max' | (string & {});
export interface LLMStreamDelta { kind: 'text' | 'reasoning' | 'tool_args'; delta: string; toolCallIndex?: number; toolCallId?: string; toolName?: string }
export interface FiberStreamEvent { thoughtId: string; parentId: string | null; role?: string; epoch: number; step: number; kind: 'text' | 'reasoning' | 'surface_preview' | 'done'; delta: string }

export interface AssetRef {
  id: string;
  kind: AssetKind;
  mimeType?: string;
  label?: string;
  url?: string;
  byteLength?: number;
}

export type ContentPart =
  | { type: 'text'; text: string }
  | { type: 'image_url'; image_url: { url: string; detail?: 'auto' | 'low' | 'high' }; label?: string; mimeType?: string }
  | { type: 'input_audio'; input_audio: { data: string; format: 'wav' | 'mp3' }; label?: string }
  | { type: 'asset_ref'; asset: AssetRef };

export interface ToolExecutionResult {
  output: string;
  parts?: ContentPart[];
  assets?: AssetRef[];
}

export interface UserInputOptions {
  energy?: number;
  parts?: ContentPart[];
  assets?: AssetRef[];
}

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
  assets?: AssetRef[];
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
  assets?: AssetRef[];
}

export type FiberStatus = 'queued' | 'running' | 'waiting_tool' | 'dead' | 'stopped' | 'evicted';
export type ForkReason = 'join_completed' | 'user_continuation' | 'explicit_fork' | 'self_fork' | 'step_limit_relay';

export interface ActiveSiblingInfo {
  id: string;
  role?: string;
  status: 'running' | 'waiting_tool';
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
  forkedFromId?: string;
  forkReason?: ForkReason;
  compacted?: boolean;
  relayDepth?: number;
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
  | 'FIBER_FORK'
  | 'FIBER_ARCHIVE_EVICT'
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
  cacheVersion?: () => number;
  execute: (args: Record<string, unknown>, signal?: AbortSignal) => Promise<string | ToolExecutionResult>;
}

export interface LLMToolCall {
  id: string;
  name: string;
  args: Record<string, unknown>;
}

export type ChatMessage =
  | { role: 'system'; content: string }
  | { role: 'user'; content: string | ContentPart[] }
  | { role: 'assistant'; content: string; reasoning?: string; toolCalls?: LLMToolCall[]; providerState?: Record<string, unknown> }
  | { role: 'tool'; toolCallId: string; name: string; content: string };

export interface LLMInferInput {
  packet: ThoughtPacket;
  step: number;
  maxSteps: number;
  messages: readonly ChatMessage[];
  tools: ToolDescriptor[];
  onDelta?: (delta: LLMStreamDelta) => void;
}

export interface LLMInferOutput {
  content: string;
  toolCalls: LLMToolCall[];
  reasoning?: string;
  providerState?: Record<string, unknown>;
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
  assets?: AssetRef[];
  reasoning?: string;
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
  assets?: AssetRef[];
  reasoning?: string;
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

export interface WorkspaceDocInfo {
  path: string;
  title: string;
  content: string;
  chars: number;
  version: number;
  updatedAt: number;
  updatedBy?: string;
}

export interface EngineSnapshot {
  workspaceDocs?: WorkspaceDocInfo[];
  timestamp: number;
  mode: 'mock' | 'live' | 'idle';
  scenario?: 's1' | 's2';
  timeScale?: number;
  epoch: number;
  rootIntentId: string | null;
  isQuiescent: boolean;
  isStopped: boolean;
  activeThoughts: ThoughtPacket[];
  archivedFibers: ArchivedFiberInfo[];
  pendingJoins: PendingJoinInfo[];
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

export interface ArchivedFiberInfo {
  id: string;
  role?: string;
  parentId: string | null;
  forkedFromId?: string;
  isMainline: boolean;
  epoch: number;
  stepsExecuted: number;
  messageCount: number;
  contextChars: number;
  releasedAt: number;
}

export interface PendingJoinInfo {
  sourceFiberId: string;
  joinFibers: string[];
  remainingFibers: string[];
  forkPrompt?: string;
  reservedEnergy: number;
  enqueuedEpoch: number;
}

export type WsClientMessage =
  | {
      type: 'start';
      sandboxTools?: boolean;
      prompt: string;
      mode?: 'mock' | 'live';
      scenario?: 's1' | 's2';
      energy?: number;
      unlimitedEnergy?: boolean;
      timeScale?: number;
      parts?: ContentPart[];
      protocol?: LLMProtocol;
      model?: string;
      reasoningEffort?: ReasoningEffort;
      stream?: boolean;
    }
  | { type: 'impulse'; text: string; energy?: number; parts?: ContentPart[] }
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
  | { type: 'stream_delta'; event: FiberStreamEvent }
  | { type: 'trace'; event: TraceEvent }
  | { type: 'surface'; output: SurfaceOutput }
  | { type: 'state_snapshot'; snapshot: EngineSnapshot }
  | { type: 'error'; message: string };
