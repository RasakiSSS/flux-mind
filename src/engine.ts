import fs from 'node:fs';
import { sessionCounters } from './session.js';
import type { SessionArchiveData, SessionArchiveMeta, WorkspaceDocInfo } from './types.js';
import { Blackboard, sanitizeAssets } from './blackboard.js';
import { bigramDiceSimilarity, SurfaceGate } from './gate.js';
import { ResonanceEngine } from './resonance.js';
import { canonicalizeArgs, ToolRegistry } from './tools.js';
import type {
  BlackboardEntry,
  BlackboardEntryType,
  BlackboardSerializedState,
  DepthPreset,
  SpawnPriority,
  EngineEnergyLedger,
  EngineSnapshot,
  InFlightToolInfo,
  InjectUserInputResult,
  LLMProvider, ChatMessage, LLMToolCall, ToolDescriptor,
  ResonanceRule,
  SurfaceOutput,
  SurfaceUrgency,
  StopEngineResult,
  ThoughtPacket,
  ThoughtConstraints,
  SpawnThoughtOptions,
  SurfaceBlockedRecord,
  ToolEffect,
  TraceEvent,
  TraceEventType,
  AssetRef,
  ContentPart,
  UserInputOptions,
  FiberStreamEvent,
  LLMStreamDelta,
} from './types.js';

export const PRIORITY_WEIGHTS: Record<SpawnPriority, number> = { high: 4, normal: 2, low: 1 };
export const DEPTH_BUDGETS: Record<DepthPreset, number> = { quick: 30, standard: 100, deep: 250, long: 400 };

const ANSI = {
  reset: '\x1b[0m',
  dim: '\x1b[2m',
  bold: '\x1b[1m',
  red: '\x1b[31m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  blue: '\x1b[34m',
  magenta: '\x1b[35m',
  cyan: '\x1b[36m',
  brightRed: '\x1b[91m',
  brightGreen: '\x1b[92m',
  brightYellow: '\x1b[93m',
  brightBlue: '\x1b[94m',
  brightMagenta: '\x1b[95m',
  brightCyan: '\x1b[96m',
  gray: '\x1b[90m',
} as const;

const EVENT_COLORS: Record<TraceEventType, string> = {
  THOUGHT_KILL: ANSI.yellow,
  THOUGHT_START: ANSI.cyan,
  THOUGHT_DIE: ANSI.gray,
  THOUGHT_SPAWN: ANSI.blue,
  THOUGHT_ERROR: `${ANSI.bold}${ANSI.brightRed}`,
  THOUGHT_DEDUP: `${ANSI.bold}${ANSI.brightBlue}`,
  THOUGHT_EVICTED_STALE: `${ANSI.dim}${ANSI.magenta}`,
  BOARD_WRITE: ANSI.green,
  BOARD_SUPERSEDE: `${ANSI.bold}${ANSI.yellow}`,
  BOARD_BLOCKED_STALE_CONTROL: `${ANSI.bold}${ANSI.red}`,
  TOOL_DISPATCH: ANSI.magenta,
  TOOL_DONE: ANSI.brightMagenta,
  TOOL_DEDUP: `${ANSI.bold}${ANSI.brightBlue}`,
  TOOL_BLOCKED_STALE_WRITE: `${ANSI.bold}${ANSI.red}`,
  EPOCH_BUMP: `${ANSI.bold}${ANSI.brightYellow}`,
  IMPULSE_DEDUP: ANSI.yellow,
  ENERGY_DROP: ANSI.red,
  SESSION_BUDGET_CAPPED: `${ANSI.bold}${ANSI.brightRed}`,
  RESONANCE_FIRE: `${ANSI.bold}${ANSI.brightMagenta}`,
  SURFACE_PASS: `${ANSI.bold}${ANSI.brightGreen}`,
  SURFACE_BLOCKED: `${ANSI.bold}${ANSI.brightRed}`,
  ENGINE_STOPPED: `${ANSI.bold}${ANSI.brightRed}`,
  ENGINE_QUIESCENT: `${ANSI.bold}${ANSI.brightCyan}`,
};

const AUTO_CONTINUE_PREFIX = '[自动续接]';
const DEFAULT_RELAY_PREFIX = 'Review the completed tools on the blackboard and continue: ';
const CONTROL_PLANE_ENTRY_TYPES = new Set<BlackboardEntryType>([
  'root_intent',
  'user_impulse',
  'steering_summary',
  'plan_anchor',
  'surface_log',
  'system_error',
]);

export interface ToolDispatchJob {
  signal?: AbortSignal;
  pendingEntryId?: string;
  dispatchId: string;
  toolName: string;
  args: Record<string, unknown>;
  canonicalArgs: string;
  cacheKey: string;
  effect: ToolEffect;
  allocatedEnergy: number;
  originThoughtId: string;
  rootIntentId: string;
  dispatchedEpoch: number;
  relayFocusPrompt: string;
  relayContextTags: string[];
}

export interface ToolCompletionOutcome {
  job: ToolDispatchJob;
  ok: boolean;
  output: string;
  durationMs: number;
  boardEntryId: string;
  supersededPendingId?: string;
  dedupMode?: 'cache_hit' | 'in_flight_coalesced';
  parts?: ContentPart[];
  assets?: AssetRef[];
}

export interface ToolSubmitHooks {
  onWritePending: (job: ToolDispatchJob) => string;
  onWriteResult: (
    job: ToolDispatchJob,
    ok: boolean,
    output: string,
    pendingEntryId: string,
    assets?: AssetRef[],
    pendingIds?: string[]
  ) => string;
  onComplete: (outcome: ToolCompletionOutcome) => void;
}

export type ToolSubmitStatus =
  | { kind: 'dispatched'; pendingEntryId: string }
  | { kind: 'dedup_cache'; cacheKey: string; reusedBoardEntryId: string; ageMs: number }
  | { kind: 'dedup_inflight'; cacheKey: string; leaderDispatchId: string; pendingEntryId: string };

interface InFlightSlot {
  controller: AbortController;
  leaderJob: ToolDispatchJob;
  pendingEntryId: string;
  startedAt: number;
  waiters: Array<{
    job: ToolDispatchJob;
    onComplete: (outcome: ToolCompletionOutcome) => void;
  }>;
}

interface CachedToolResult {
  output: string;
  ok: boolean;
  boardEntryId: string;
  completedAt: number;
  parts?: ContentPart[];
  assets?: AssetRef[];
}

export class ToolRunner {
  private readonly ttlMs: number;
  private readonly inFlightMap = new Map<string, InFlightSlot>();
  private readonly resultCache = new Map<string, CachedToolResult>();

  constructor(
    private readonly registry: ToolRegistry,
    options: { ttlMs?: number } = {}
  ) {
    this.ttlMs = Math.max(0, options.ttlMs ?? 5000);
  }

  getTtlMs(): number {
    return this.ttlMs;
  }

  getInFlightTools(): InFlightToolInfo[] {
    const out: InFlightToolInfo[] = [];
    for (const slot of this.inFlightMap.values()) {
      out.push({
        dispatchId: slot.leaderJob.dispatchId,
        toolName: slot.leaderJob.toolName,
        args: slot.leaderJob.args,
        effect: slot.leaderJob.effect,
        originThoughtId: slot.leaderJob.originThoughtId,
        pendingEntryId: slot.leaderJob.pendingEntryId ?? slot.pendingEntryId,
        startedAt: slot.startedAt,
        waiterCount: slot.waiters.length,
      });
    }
    return out;
  }

  cancelOrigin(id: string): void {
    for (const [key, slot] of this.inFlightMap) {
      slot.waiters = slot.waiters.filter(w => w.job.originThoughtId !== id);
      if (slot.waiters.length) {
        slot.leaderJob = slot.waiters[0]!.job;
        continue;
      }
      this.inFlightMap.delete(key);
      slot.controller.abort();
    }
  }

  clearCache(): void { this.resultCache.clear(); }

  cancelAll(): number {
    let cancelledWaiters = 0;
    for (const slot of this.inFlightMap.values()) {
      slot.controller.abort();
      cancelledWaiters += slot.waiters.length;
    }
    this.inFlightMap.clear();
    return cancelledWaiters;
  }

  submit(job: ToolDispatchJob, hooks: ToolSubmitHooks): ToolSubmitStatus {
    const now = Date.now();

    // 1) Check fresh TTL cache first (Single-Flight idempotency cache).
    const cached = this.resultCache.get(job.cacheKey);
    if (cached) {
      const ageMs = now - cached.completedAt;
      if (ageMs <= this.ttlMs && cached.ok) {
        // Use the same asynchronous completion path as an in-flight read.
        queueMicrotask(() => {
          hooks.onComplete({
            job,
            ok: cached.ok,
            output: cached.output,
            durationMs: 0,
            boardEntryId: cached.boardEntryId,
            ...(cached.parts ? { parts: structuredClone(cached.parts) } : {}),
            ...(cached.assets ? { assets: structuredClone(cached.assets) } : {}),
            dedupMode: 'cache_hit',
          });
        });
        return {
          kind: 'dedup_cache',
          cacheKey: job.cacheKey,
          reusedBoardEntryId: cached.boardEntryId,
          ageMs,
        };
      }
      if (ageMs > this.ttlMs) {
        this.resultCache.delete(job.cacheKey);
      }
    }

    // 2) Check in-flight single-flight deduplication (coalesce callback onto active call).
    const activeSlot = this.inFlightMap.get(job.cacheKey);
    if (activeSlot) {
      activeSlot.waiters.push({ job, onComplete: hooks.onComplete });
      return {
        kind: 'dedup_inflight',
        cacheKey: job.cacheKey,
        leaderDispatchId: activeSlot.leaderJob.dispatchId,
        pendingEntryId: activeSlot.pendingEntryId,
      };
    }

    // 3) Fresh async execution: register slot BEFORE synchronous onWritePending to block re-entrant bypass.
    const slot: InFlightSlot = {
      controller: new AbortController(),
      leaderJob: job,
      pendingEntryId: '',
      startedAt: now,
      waiters: [{ job, onComplete: hooks.onComplete }],
    };
    this.inFlightMap.set(job.cacheKey, slot);

    let pendingEntryId = '';
    try {
      pendingEntryId = hooks.onWritePending(job);
      slot.pendingEntryId = pendingEntryId;
    } catch (err) {
      if (this.inFlightMap.get(job.cacheKey) === slot) {
        this.inFlightMap.delete(job.cacheKey);
      }
      throw err;
    }

    void (async () => {
      let ok = false;
      let output = '';
      let boardEntryId = '';
      let parts: ContentPart[] | undefined;
      let assets: AssetRef[] | undefined;
      try {
        const tool = this.registry.get(job.toolName);
        if (!tool) {
          output = `[TOOL_ERROR] Unknown tool "${job.toolName}"`;
          ok = false;
        } else {
          if (this.inFlightMap.get(job.cacheKey) !== slot) return;
          const signal = job.signal ? AbortSignal.any([job.signal, slot.controller.signal]) : slot.controller.signal;
          const result = await tool.execute(structuredClone(job.args), signal);
          if (typeof result === 'string') output = result;
          else { output = result.output; parts = result.parts; assets = result.assets; }
          ok = true;
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        output = `[TOOL_ERROR] ${job.toolName} failed: ${message}`;
        ok = false;
      }

      // Even a synchronously throwing implementation settles after its origin is released.
      await Promise.resolve();
      if (this.inFlightMap.get(job.cacheKey) !== slot) return;
      const durationMs = Date.now() - slot.startedAt;
      this.inFlightMap.delete(job.cacheKey);

      // Publish the shared result before notifying waiting relays.
      try {
        const ids = slot.waiters.map(w => w.job.pendingEntryId ?? pendingEntryId);
        boardEntryId = hooks.onWriteResult(slot.leaderJob, ok, output, ids[0]!, assets, ids);
      } catch (writeErr) {
        const message = writeErr instanceof Error ? writeErr.message : String(writeErr);
        output = `[TOOL_ERROR] ${job.toolName} result write failed: ${message}`;
        ok = false;
      }

      if (job.effect === 'read' && ok && boardEntryId && this.ttlMs > 0) {
        this.resultCache.set(job.cacheKey, {
          output,
          ok,
          boardEntryId,
          completedAt: Date.now(),
          ...(parts ? { parts: structuredClone(parts) } : {}),
          ...(assets ? { assets: structuredClone(assets) } : {}),
        });
      }

      // Isolate each waiter callback so one throwing callback never starves subsequent waiters.
      for (let i = 0; i < slot.waiters.length; i += 1) {
        const waiter = slot.waiters[i];
        if (!waiter) continue;
        try {
          waiter.onComplete({
            job: waiter.job,
            ok,
            output,
            durationMs,
            boardEntryId,
            ...(parts ? { parts: structuredClone(parts) } : {}),
            ...(assets ? { assets: structuredClone(assets) } : {}),
            supersededPendingId: waiter.job.pendingEntryId ?? pendingEntryId,
            ...(waiter.job === job ? {} : { dedupMode: 'in_flight_coalesced' }),
          });
        } catch {
          // Waiter failure is isolated so remaining waiters and activeTools release cleanly.
        }
      }
    })();

    return { kind: 'dispatched', pendingEntryId };
  }
}

export interface FluxEngineOptions {
  provider: LLMProvider;
  resolveProvider?: (packet: ThoughtPacket) => LLMProvider | null | undefined;
  tools?: ToolRegistry;
  maxRelayDepth?: number;
  maxUnpinnedToolResultChars?: number;
  maxPinnedSurfaceLogs?: number;
  debounceWindowMs?: number;
  mergeSimilarityThreshold?: number;
  cThink?: number;
  eMin?: number;
  maxConcurrency?: number;
  maxSliceEntries?: number;
  halfLifeMs?: number;
  maxPinnedImpulses?: number;
  defaultImpulseEnergy?: number;
  maxAutoRelays?: number;
  maxSessionEnergy?: number | null;
  unlimitedEnergy?: boolean;
  autoReplenishOnIdle?: boolean;
  maxReplenishedSessionEnergy?: number;
  resonanceEnergyPool?: number;
  resonanceRules?: ResonanceRule[];
  enableQuiescenceGuard?: boolean;
  quiescenceGuardEnergy?: number;
  echoSurfaceToBoard?: boolean;
  echoErrorToBoard?: boolean;
  maxQueueEpochLag?: number;
  impulseDedupWindowMs?: number;
  toolDedupTtlMs?: number;
  thoughtDedupThreshold?: number;
  dedupWindowMs?: number;
  traceFilePath?: string | null;
  quiet?: boolean;
  onSurface?: (output: SurfaceOutput) => void;
  onTrace?: (event: TraceEvent) => void;
  onStream?: (event: FiberStreamEvent) => void;
  onLogLine?: (formattedLine: string, event: TraceEvent) => void;
}


interface Runtime {
  enqueueSeq: number;
  packet: ThoughtPacket;
  messages: ChatMessage[];
  initialMediaParts?: ContentPart[];
  startedAt: number;
  controller: AbortController;
  finishStream?: () => void;
}

interface RelayBatch {
  id: string;
  origin: ThoughtPacket;
  energy: number;
  focus: string;
  remaining: number;
  requestedEnergy: number;
  scaled: boolean;
  pending: Set<string>;
  outcomes: ToolCompletionOutcome[];
}

interface ExternalCall {
  name: string;
  args: Args;
  effect: ToolEffect;
  focus?: string;
}

interface Continuation {
  kind: 'spawn' | 'tool_relay' | 'review';
  target: string;
  priority: SpawnPriority;
  role?: string;
  tags?: string[];
}

const relayFields = {
  onResultFocus: { type: 'string', description: 'Handoff focus for the automatic successor thought woken when this tool completes.' },
};

type Args = Record<string, unknown>;

function parsePriority(value: unknown): SpawnPriority {
  const priority = str(value).toLowerCase();
  return priority === 'high' || priority === 'low' ? priority : 'normal';
}

function numberOr(value: unknown, fallback: number): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : fallback;
}

function str(value: unknown): string {
  return typeof value === 'string' ? value.trim() : '';
}

export function extractStreamingJsonStringField(partialJson: string, fieldName: string): string {
  const key = `"${fieldName}"`;
  const keyAt = partialJson.indexOf(key);
  if (keyAt < 0) return '';
  let i = keyAt + key.length;
  while (i < partialJson.length && /\s/.test(partialJson[i]!)) i++;
  if (partialJson[i++] !== ':') return '';
  while (i < partialJson.length && /\s/.test(partialJson[i]!)) i++;
  if (partialJson[i++] !== '"') return '';
  let out = '';
  while (i < partialJson.length) {
    const ch = partialJson[i++]!;
    if (ch === '"') break;
    if (ch !== '\\') { out += ch; continue; }
    if (i >= partialJson.length) break;
    const esc = partialJson[i++]!;
    if (esc === '"' || esc === '\\' || esc === '/') out += esc;
    else if (esc === 'n') out += '\n';
    else if (esc === 'r') out += '\r';
    else if (esc === 't') out += '\t';
    else if (esc === 'b') out += '\b';
    else if (esc === 'f') out += '\f';
    else if (esc === 'u') {
      const hex = partialJson.slice(i, i + 4);
      if (hex.length < 4 || !/^[0-9a-f]{4}$/i.test(hex)) break;
      out += String.fromCharCode(parseInt(hex, 16)); i += 4;
    } else break;
  }
  return out;
}

function strings(value: unknown): string[] {
  return Array.isArray(value) ? [...new Set(value.map(str).filter(Boolean))] : [];
}

function narrowConstraints(parent?: ThoughtConstraints, requested?: ThoughtConstraints): ThoughtConstraints | undefined {
  if (!parent && !requested) return undefined;
  const result: ThoughtConstraints = {};
  const surface = parent?.allowSurface === false ? false : requested?.allowSurface ?? parent?.allowSurface;
  if (typeof surface === 'boolean') result.allowSurface = surface;
  const inherited = parent?.allowedTools === undefined ? undefined : strings(parent.allowedTools);
  const tools = requested?.allowedTools === undefined ? undefined : strings(requested.allowedTools);
  if (inherited || tools) {
    result.allowedTools = inherited && tools ? inherited.filter(name => tools.includes(name)) : inherited ?? tools;
  }
  for (const key of ['maxSliceEntries', 'maxTokens'] as const) {
    for (const value of [parent?.[key], requested?.[key]]) {
      if (value !== undefined && Number.isFinite(value) && value >= 1) {
        result[key] = Math.min(result[key] ?? Infinity, Math.floor(value));
      }
    }
  }
  return Object.keys(result).length ? result : undefined;
}

const writable = ['plan_anchor', 'fact', 'hypothesis', 'decision', 'conclusion', 'steering_summary'];
const string = { type: 'string' };
const list = { type: 'array', items: string };
const numeric = { type: 'number' };
const assetSchema = { type: 'array', items: { type: 'object', properties: {
  id: string, kind: { ...string, enum: ['image', 'audio', 'file'] }, mimeType: string, label: string, url: string,
}, required: ['id', 'kind'] } };

function syscall(name: string, description: string, properties: Args, required: string[] = []): ToolDescriptor {
  return { name, description, effect: 'write',
    parametersSchema: { type: 'object', properties, required, additionalProperties: false } };
}

const syscalls = [
  syscall('write_board', 'Share a distilled finding or update the plan.', {
    entryType: { ...string, enum: writable }, content: string, tags: list, salience: numeric, supersedes: list, assets: assetSchema,
  }, ['entryType', 'content']),
  syscall('surface', 'Send a message to the user.', {
    message: string, urgency: { ...string, enum: ['stream_chunk', 'milestone', 'final'] },
    supersedesPrevious: { type: 'boolean' }, confidence: numeric, tags: list, assets: assetSchema,
  }, ['message']),
  syscall('spawn', 'Launch an independent peer thought.', {
    focusPrompt: string, role: string, contextTags: list,
    priority: { ...string, enum: ['high', 'normal', 'low'],
      description: 'Optional relative priority when spawning multiple parallel branches (default: normal). Ignored for a sole continuation.' },
  }, ['focusPrompt']),
];

export class FluxEngine {
  readonly blackboard: Blackboard;
  readonly gate: SurfaceGate;
  readonly toolRunner: ToolRunner;
  readonly resonance: ResonanceEngine;

  private readonly provider: LLMProvider;
  private readonly resolveProvider: FluxEngineOptions['resolveProvider'];
  private readonly disallowedSurfaces: SurfaceBlockedRecord[] = [];
  private readonly tools: ToolRegistry;
  private readonly cThink: number;
  private readonly eMin: number;
  private readonly maxConcurrency: number;
  private readonly maxSliceEntries: number;
  private readonly defaultImpulseEnergy: number;
  private readonly unlimitedEnergy: boolean;
  private maxSessionEnergy: number | null;
  private readonly autoReplenishOnIdle: boolean;
  private readonly maxReplenishedSessionEnergy: number;
  private readonly thoughtDedupThreshold: number;
  private readonly enableQuiescenceGuard: boolean;
  private readonly quiescenceGuardEnergy: number;
  private readonly echoSurfaceToBoard: boolean;
  private readonly echoErrorToBoard: boolean;
  private readonly maxQueueEpochLag: number;
  private readonly impulseDedupWindowMs: number;
  private readonly traceFilePath: string | null;
  private readonly quiet: boolean;
  private readonly traceListeners = new Set<(event: TraceEvent) => void>();
  private readonly surfaceListeners = new Set<(output: SurfaceOutput) => void>();
  private readonly streamListeners = new Set<(event: FiberStreamEvent) => void>();
  private readonly onLogLine?: (formattedLine: string, event: TraceEvent) => void;

  private readonly startedAt = Date.now();
  private runAbortController = new AbortController();
  private stopped = false;
  private readonly batches = new Map<string, RelayBatch>();
  private readonly maxRelayDepth: number;
  private readonly queue: Runtime[] = [];
  private readonly active = new Map<string, Runtime>();
  private readonly surfacedThoughtsByEpoch = new Map<number, Set<string>>();
  private readonly lastSurfacePassSeqByEpoch = new Map<number, number>();
  private readonly lastSurfaceUrgencyByEpoch = new Map<number, SurfaceUrgency>();
  private readonly lastEnergyDropSeqByEpoch = new Map<number, number>();
  private readonly lastThoughtDieRemEnergyByEpoch = new Map<number, number>();
  private readonly energyNoticeEmittedSeqByEpoch = new Map<number, number>();
  private readonly thoughtErrorsByEpoch = new Map<
    number,
    Array<{ thoughtId: string; focusPrompt: string; error: string; seq: number }>
  >();
  private readonly quiescenceGuardFiredEpochs = new Set<number>();
  private readonly recentImpulses: Array<{
    normalized: string;
    raw: string;
    epoch: number;
    entryId: string;
    timestamp: number;
  }> = [];
  private readonly traceEvents: TraceEvent[] = [];
  private readonly quiescenceWaiters: Array<() => void> = [];

  private disposed = false;

  private thoughtSeq = 0;
  private enqueueSeq = 0;
  private assetSeq = 0;
  private dispatchSeq = 0;
  private monotonicSeq = 0;
  private activeThoughts = 0;
  private activeTools = 0;
  private totalThoughtsExecuted = 0;
  private totalThoughtsDeduped = 0;
  private totalThoughtsEvicted = 0;
  private totalImpulsesDeduped = 0;
  private totalThoughtErrors = 0;
  private totalToolsExecuted = 0;
  private totalToolsDeduped = 0;
  private totalEnergyInjected = 0;
  private resonanceEnergyPool: number;
  private resonanceEnergyUsed = 0;
  private currentRootIntentId: string | null = null;
  private hasBeenActive = false;
  private sessionMeta?: SessionArchiveMeta;

  constructor(options: FluxEngineOptions) {
    this.provider = options.provider;
    this.resolveProvider = options.resolveProvider;
    this.tools = options.tools ?? new ToolRegistry();
    this.maxRelayDepth = Math.max(4, Math.floor(options.maxRelayDepth ?? options.maxAutoRelays ?? 128));
    this.cThink = options.cThink ?? 10;
    this.eMin = options.eMin ?? 10;
    this.maxConcurrency = Math.max(1, Math.floor(numberOr(options.maxConcurrency, 4)));
    this.maxSliceEntries = options.maxSliceEntries ?? 12;
    this.defaultImpulseEnergy = options.defaultImpulseEnergy ?? 200;
    this.unlimitedEnergy = options.unlimitedEnergy === true;
    this.maxSessionEnergy = options.maxSessionEnergy && Number.isFinite(options.maxSessionEnergy) && options.maxSessionEnergy > 0
      ? options.maxSessionEnergy : null;
    this.autoReplenishOnIdle = options.autoReplenishOnIdle === true;
    this.maxReplenishedSessionEnergy = Math.max(
      this.maxSessionEnergy ?? 0,
      options.maxReplenishedSessionEnergy ?? 20000
    );
    this.thoughtDedupThreshold = options.thoughtDedupThreshold ?? 0.85;
    this.enableQuiescenceGuard = options.enableQuiescenceGuard === true;
    this.quiescenceGuardEnergy = Math.max(this.eMin, this.cThink, options.quiescenceGuardEnergy ?? 20);
    this.echoSurfaceToBoard = options.echoSurfaceToBoard !== false;
    this.echoErrorToBoard = options.echoErrorToBoard !== false;
    this.maxQueueEpochLag = Math.max(1, options.maxQueueEpochLag ?? 2);
    this.impulseDedupWindowMs = Math.max(0, options.impulseDedupWindowMs ?? 60_000);
    this.resonanceEnergyPool = Math.max(0, options.resonanceEnergyPool ?? 120);
    this.traceFilePath = options.traceFilePath === undefined ? 'trace.jsonl' : options.traceFilePath;
    this.quiet = options.quiet === true;
    if (options.onTrace) this.onTrace(options.onTrace);
    if (options.onSurface) this.onSurface(options.onSurface);
    if (options.onStream) this.onStream(options.onStream);
    this.onLogLine = options.onLogLine;

    this.blackboard = new Blackboard({
      halfLifeMs: options.halfLifeMs ?? 30_000,
      maxPinnedImpulses: options.maxPinnedImpulses,
      maxPinnedSurfaceLogs: options.maxPinnedSurfaceLogs,
      maxUnpinnedToolResultChars: options.maxUnpinnedToolResultChars,
    });
    this.gate = new SurfaceGate({
      debounceWindowMs: options.debounceWindowMs,
      mergeSimilarityThreshold: options.mergeSimilarityThreshold,
      getCurrentEpoch: () => this.blackboard.getEpoch(),
      dedupWindowMs: options.dedupWindowMs ?? 8000,
      onSurface: (output) => {
        if (this.disposed) return;
        for (const listener of this.surfaceListeners) {
          try { listener(output); } catch { /* Isolate subscribers. */ }
        }
      },
    });
    this.toolRunner = new ToolRunner(this.tools, {
      ttlMs: options.toolDedupTtlMs ?? 5000,
    });
    this.resonance = new ResonanceEngine({
      rules: options.resonanceRules ?? [],
      onFire: (rule, triggerEntry) => {
        this.handleResonanceFire(rule, triggerEntry);
      },
    });

    // Track monotonic write order & attach associative resonance listener to blackboard writes.
    this.blackboard.onWrite((entry, activeEntries) => {
      if (this.disposed) return;
      this.monotonicSeq += 1;
      if (this.stopped) return;
      this.resonance.evaluate(entry, activeEntries);
    });
  }

  /**
   * Permanently disposes this engine instance: aborts all in-flight LLM requests,
   * drops queued thoughts, and silences all future trace/surface callbacks so a
   * replaced session can never leak ghost events into a newer session.
   */
  dispose(): void {
    if (this.disposed) return;
    this.traceListeners.clear();
    this.surfaceListeners.clear();
    this.streamListeners.clear();
    this.stop('dispose');
    this.disposed = true;
    this.runAbortController.abort(new Error('FluxEngine disposed'));
    const waiters = this.quiescenceWaiters.splice(0, this.quiescenceWaiters.length);
    for (const resolve of waiters) {
      resolve();
    }
  }

  onTrace(listener: (event: TraceEvent) => void): () => void {
    if (!this.disposed) this.traceListeners.add(listener);
    return () => this.traceListeners.delete(listener);
  }

  onSurface(listener: (output: SurfaceOutput) => void): () => void {
    if (!this.disposed) this.surfaceListeners.add(listener);
    return () => this.surfaceListeners.delete(listener);
  }

  onStream(listener: (event: FiberStreamEvent) => void): () => void {
    if (!this.disposed) this.streamListeners.add(listener);
    return () => this.streamListeners.delete(listener);
  }

  private emitStream(event: FiberStreamEvent): void {
    if (this.disposed) return;
    for (const listener of this.streamListeners) { try { listener(event); } catch { /* isolate listeners */ } }
  }

  exportSession(meta: Partial<SessionArchiveMeta> = {}, workspaceDocs: WorkspaceDocInfo[] = []): SessionArchiveData {
    const now = Date.now();
    const blackboard = this.blackboard.exportState();
    const root = blackboard.entries.find(entry => entry.type === 'root_intent');
    const { thoughtSeq, dispatchSeq, assetSeq, monotonicSeq } = this;
    return {
      format: 'flux-mind-session-archive', formatVersion: 1, exportedAt: new Date(now).toISOString(),
      session: {
        id: root?.id ?? 'session_' + this.startedAt, title: root?.content.trim().slice(0, 80) || 'Untitled',
        createdAt: this.startedAt, ...this.sessionMeta, updatedAt: now, ...meta,
        rootIntentId: this.currentRootIntentId, epoch: blackboard.epoch,
      },
      energyLedger: this.getEnergyLedger(), blackboard, surfaces: this.gate.exportState(),
      disallowedSurfaces: structuredClone(this.disallowedSurfaces), traces: structuredClone(this.traceEvents),
      workspaceDocs: structuredClone(workspaceDocs), counters: { thoughtSeq, dispatchSeq, assetSeq, monotonicSeq },
    };
  }

  importSession(archive: SessionArchiveData): void {
    if (this.disposed) throw new Error('Cannot import session into disposed FluxEngine.');
    this.stop('import_session');
    this.stopped = this.hasBeenActive = false;
    this.recentImpulses.length = 0;
    this.toolRunner.clearCache();
    this.resonance.resetCooldowns();
    for (const history of [this.surfacedThoughtsByEpoch, this.lastSurfacePassSeqByEpoch,
      this.lastSurfaceUrgencyByEpoch, this.lastEnergyDropSeqByEpoch, this.lastThoughtDieRemEnergyByEpoch,
      this.energyNoticeEmittedSeqByEpoch, this.thoughtErrorsByEpoch, this.quiescenceGuardFiredEpochs]) history.clear();

    this.monotonicSeq = 0;
    this.importBlackboard(archive.blackboard);
    this.sessionMeta = structuredClone(archive.session);
    this.currentRootIntentId = archive.session.rootIntentId ?? this.currentRootIntentId;
    this.gate.importState(archive.surfaces);
    this.disallowedSurfaces.length = this.traceEvents.length = 0;
    for (const record of structuredClone(archive.disallowedSurfaces ?? [])) this.disallowedSurfaces.push(record);
    for (const event of structuredClone(archive.traces)) this.traceEvents.push(event);
    const ledger = archive.energyLedger;
    this.totalEnergyInjected = ledger.totalEnergyInjected;
    this.resonanceEnergyPool = ledger.resonanceEnergyPool;
    this.resonanceEnergyUsed = ledger.resonanceEnergyUsed;
    const counters = sessionCounters(archive);
    this.thoughtSeq = counters.thoughtSeq;
    this.dispatchSeq = counters.dispatchSeq;
    this.assetSeq = counters.assetSeq;
    this.monotonicSeq = counters.monotonicSeq;
    const counts = new Map<string, number>();
    for (const { type } of this.traceEvents) counts.set(type, (counts.get(type) ?? 0) + 1);
    this.totalThoughtsExecuted = counts.get('THOUGHT_START') ?? 0;
    this.totalToolsExecuted = counts.get('TOOL_DISPATCH') ?? 0;
    this.totalThoughtsDeduped = counts.get('THOUGHT_DEDUP') ?? 0;
    this.totalThoughtsEvicted = counts.get('THOUGHT_EVICTED_STALE') ?? 0;
    this.totalThoughtErrors = counts.get('THOUGHT_ERROR') ?? 0;
    this.totalImpulsesDeduped = counts.get('IMPULSE_DEDUP') ?? 0;
    this.totalToolsDeduped = counts.get('TOOL_DEDUP') ?? 0;
  }

  exportBlackboard(): BlackboardSerializedState {
    return this.blackboard.exportState();
  }

  importBlackboard(state: BlackboardSerializedState): void {
    if (this.disposed) throw new Error('Cannot import blackboard into disposed FluxEngine.');
    this.blackboard.importState(state);
    let latestRoot: BlackboardEntry | undefined;
    let activeRoot: BlackboardEntry | undefined;
    for (const entry of this.blackboard.getAllEntries()) {
      this.monotonicSeq += 1;
      if (entry.type === 'root_intent') {
        latestRoot = entry;
        if (!this.blackboard.isSuperseded(entry.id)) activeRoot = entry;
      }
    }
    this.currentRootIntentId = (activeRoot ?? latestRoot)?.id ?? null;
  }

  isDisposed(): boolean {
    return this.disposed;
  }

  stop(reason = 'manual_stop'): StopEngineResult {
    const epoch = this.blackboard.getEpoch();
    if (this.disposed) {
      return { stopped: false, epoch, abortedThoughts: 0, droppedQueued: 0, cancelledTools: 0 };
    }

    const abortedThoughts = this.active.size;
    const droppedQueued = this.queue.length;
    const cancelledTools = this.activeTools;
    if (abortedThoughts === 0 && droppedQueued === 0 && cancelledTools === 0 && !this.gate.getPendingCount()) {
      return { stopped: false, epoch, abortedThoughts: 0, droppedQueued: 0, cancelledTools: 0 };
    }

    this.stopped = true;
    this.gate.cancelAll();
    this.batches.clear();
    for (const f of [...this.queue, ...this.active.values()]) {
      f.finishStream?.();
      f.packet.status = 'stopped';
      f.messages.length = 0;
    }
    this.active.clear();
    this.activeThoughts = 0;
    this.queue.length = 0;

    this.toolRunner.cancelAll();
    this.activeTools = 0;
    for (const entry of this.blackboard.getActiveEntries()) {
      if (entry.type !== 'pending_tool') continue;
      const marked = this.blackboard.markSuperseded(entry.id);
      if (marked) {
        this.recordTrace({
          type: 'BOARD_SUPERSEDE',
          epoch,
          summary: `manual cutoff superseded pending_tool ${entry.id}`,
          data: { entryId: entry.id, entryType: entry.type, reason, actor: 'engine.stop' },
        });
      }
    }

    const prevController = this.runAbortController;
    this.runAbortController = new AbortController();
    prevController.abort(new Error(`FluxEngine stopped: ${reason}`));

    this.recordTrace({
      type: 'ENGINE_STOPPED',
      epoch,
      summary: `manual cutoff (${reason}): abortedThoughts=${abortedThoughts}, droppedQueued=${droppedQueued}, cancelledTools=${cancelledTools}`,
      data: { reason, abortedThoughts, droppedQueued, cancelledTools },
    });

    this.checkQuiescence();
    return { stopped: true, epoch, abortedThoughts, droppedQueued, cancelledTools };
  }

  private get remainingSessionBudget(): number | null {
    return this.maxSessionEnergy === null ? null : Math.max(0, this.maxSessionEnergy - this.totalEnergyInjected);
  }

  getEnergyLedger(): EngineEnergyLedger {
    return {
      unlimitedEnergy: this.unlimitedEnergy,
      cThink: this.cThink,
      eMin: this.eMin,
      maxSessionEnergy: this.maxSessionEnergy,
      totalEnergyInjected: this.totalEnergyInjected,
      remainingSessionBudget: this.remainingSessionBudget,
      resonanceEnergyPool: this.resonanceEnergyPool,
      resonanceEnergyUsed: this.resonanceEnergyUsed,
    };
  }

  getStatus() {
    return {
      epoch: this.blackboard.getEpoch(),
      queueLength: this.queue.length,
      activeThoughts: this.activeThoughts,
      activeTools: this.activeTools,
      isQuiescent: this.isQuiescent(),
      unlimitedEnergy: this.unlimitedEnergy,
      isStopped: this.stopped,
      totalThoughtsExecuted: this.totalThoughtsExecuted,
      totalThoughtsDeduped: this.totalThoughtsDeduped,
      totalThoughtsEvicted: this.totalThoughtsEvicted,
      totalImpulsesDeduped: this.totalImpulsesDeduped,
      totalThoughtErrors: this.totalThoughtErrors,
      totalToolsExecuted: this.totalToolsExecuted,
      totalToolsDeduped: this.totalToolsDeduped,
      toolDedupTtlMs: this.toolRunner.getTtlMs(),
      enableQuiescenceGuard: this.enableQuiescenceGuard,
      totalEnergyInjected: this.totalEnergyInjected,
      maxSessionEnergy: this.maxSessionEnergy,
      remainingSessionBudget: this.remainingSessionBudget,
      resonanceEnergyPool: this.resonanceEnergyPool,
      rootIntentId: this.currentRootIntentId,
    };
  }

  getSnapshot(
    mode: 'mock' | 'live' | 'idle' = 'mock',
    recentTraceLimit = 80,
    meta?: { scenario?: 's1' | 's2'; timeScale?: number }
  ): EngineSnapshot {
    const now = Date.now();
    const activeEntries = this.blackboard.getActiveEntries().map((entry) => ({
      ...entry,
      salience: this.blackboard.getEffectiveSalience(entry, now),
    }));
    const allEntries = this.blackboard.getAllEntries();
    const blocked = this.gate.getBlockedRecords();
    if (this.disallowedSurfaces.length) {
      blocked.push(...this.disallowedSurfaces);
      blocked.sort((a, b) => a.timestamp - b.timestamp);
    }

    return {
      timestamp: now,
      mode,
      ...(meta?.scenario ? { scenario: meta.scenario } : {}),
      ...(meta?.timeScale !== undefined ? { timeScale: meta.timeScale } : {}),
      epoch: this.blackboard.getEpoch(),
      rootIntentId: this.currentRootIntentId,
      isQuiescent: this.isQuiescent(),
      isStopped: this.stopped,
      activeThoughts: Array.from(this.active.values(), f => structuredClone(f.packet)),
      queuedThoughts: this.queue.map(q => structuredClone(q.packet)),
      inFlightTools: this.toolRunner.getInFlightTools(),
      energyLedger: this.getEnergyLedger(),
      blackboard: {
        totalEntries: allEntries.length,
        halfLifeMs: this.blackboard.getHalfLifeMs(),
        activeEntries,
        allEntries,
        supersededIds: this.blackboard.getSupersededIds(),
      },
      surfaces: {
        passed: this.gate.getPassedOutputs(),
        blocked,
        blockedCount: blocked.length,
      },
      recentTraces: this.traceEvents.slice(-recentTraceLimit),
    };
  }

  supersedeEntry(entryId: string, reason = 'manual_memory_surgery'): { ok: boolean; error?: string } {
    if (this.disposed) {
      return { ok: false, error: 'Engine has been disposed.' };
    }
    const cleanId = entryId.trim();
    if (!cleanId) {
      return { ok: false, error: 'entryId is required.' };
    }
    const existing = this.blackboard.getEntry(cleanId);
    if (!existing) {
      return { ok: false, error: `Blackboard entry "${cleanId}" not found.` };
    }
    if (this.blackboard.isSuperseded(cleanId)) {
      return { ok: false, error: `Blackboard entry "${cleanId}" is already superseded.` };
    }

    const marked = this.blackboard.markSuperseded(cleanId);
    if (!marked) {
      return { ok: false, error: `Failed to supersede "${cleanId}".` };
    }

    const epoch = this.blackboard.getEpoch();
    this.recordTrace({
      type: 'BOARD_SUPERSEDE',
      epoch,
      summary: `manual supersede ${marked.id} [${marked.type}] (${reason}): "${truncate(marked.content, 56)}"`,
      data: {
        entryId: marked.id,
        entryType: marked.type,
        entryEpoch: marked.epoch,
        reason,
        actor: 'user',
        previousContent: marked.content,
      },
    });

    return { ok: true };
  }

  getTraceEvents(): TraceEvent[] {
    return [...this.traceEvents];
  }

  isQuiescent(): boolean {
    return this.queue.length === 0 && this.activeThoughts === 0 && this.activeTools === 0 && this.batches.size === 0 && this.gate.getPendingCount() === 0;
  }

  private writeRootIntent(cleanPrompt: string, epoch: number, assets?: AssetRef[]): string {
    const rootIntentId = `intent_${Date.now().toString(36)}_${this.blackboard.getLatestWriteSeq()}`;
    this.currentRootIntentId = rootIntentId;
    this.hasBeenActive = true;

    const rootEntry = this.blackboard.write({
      id: rootIntentId,
      epoch,
      type: 'root_intent',
      content: cleanPrompt,
      tags: ['root_intent'],
      salience: 1.0,
      createdBy: 'user',
      assets,
    });

    this.recordTrace({
      type: 'BOARD_WRITE',
      epoch,
      summary: `root_intent ${rootEntry.id}: "${truncate(cleanPrompt, 72)}"`,
      data: {
        entryId: rootEntry.id,
        entryType: rootEntry.type,
        entryEpoch: rootEntry.epoch,
        currentEpoch: epoch,
        staleSource: false,
        tags: rootEntry.tags,
        salience: rootEntry.salience,
        ...(rootEntry.assets?.length ? { assets: rootEntry.assets } : {}),
      },
    });

    return rootIntentId;
  }

  spawnThought(input: SpawnThoughtOptions): ThoughtPacket | null {
    if (this.disposed) return null;
    const { textParts, mediaParts, assets } = this.extractMediaAndAssets(input.parts, input.assets);
    const focusPrompt = [str(input.focusPrompt), ...textParts.map(str)].filter(Boolean).join('\n') ||
      (mediaParts.length || assets?.length ? '[用户发送了多模态附件]' : '');
    if (!focusPrompt) return null;
    this.stopped = false;
    const epoch = this.blackboard.getEpoch();
    const rootIntentId = this.currentRootIntentId ?? this.writeRootIntent(focusPrompt, epoch, assets);
    const requested = input.energy ?? (input.depth ? DEPTH_BUDGETS[input.depth] : 100);
    const energy = this.unlimitedEnergy || requested >= this.eMin
      ? this.allocateSessionEnergy(requested, 'spawn', { rootIntentId }) : 0;
    if (!this.unlimitedEnergy && energy < this.eMin) {
      this.recordTrace({ type: 'ENERGY_DROP', epoch, energy, summary: focusPrompt,
        data: { kind: 'spawn', target: focusPrompt, requestedEnergy: requested, allocatedEnergy: energy } });
      this.checkQuiescence();
      return null;
    }
    const packet = this.createThoughtPacket({
      parentId: null, rootIntentId, enqueuedEpoch: epoch, baseEpoch: epoch, energy, focusPrompt,
      role: str(input.role) || undefined, priority: parsePriority(input.priority),
      contextTags: strings(input.contextTags), pinnedEntryIds: strings(input.pinnedEntryIds),
      constraints: narrowConstraints(undefined, input.constraints),
    });
    if (!mediaParts.length && assets) {
      for (const asset of assets) mediaParts.push({ type: 'asset_ref', asset });
    }
    this.enqueue(packet, mediaParts);
    this.announce(packet, undefined, requested, energy < requested);
    this.pump();
    return structuredClone(packet);
  }

  startIntent(prompt: string, initialEnergyOrOptions: number | UserInputOptions = 100): string {
    if (this.disposed) return '';
    const options = typeof initialEnergyOrOptions === 'number' ? {} : initialEnergyOrOptions;
    const initialEnergy = typeof initialEnergyOrOptions === 'number' ? initialEnergyOrOptions : (options.energy ?? (options.depth ? DEPTH_BUDGETS[options.depth] : 100));
    const extracted = this.extractMediaAndAssets(options.parts, options.assets);
    const cleanPrompt = [prompt.trim(), ...extracted.textParts].filter(Boolean).join('\n') ||
      (extracted.mediaParts.length ? '[用户发送了多模态附件]' : '');
    const requestedEnergyForTrace =
      this.unlimitedEnergy && !Number.isFinite(initialEnergy) ? 100 : initialEnergy;
    this.stopped = false;
    const epoch = this.blackboard.getEpoch();
    const rootIntentId = this.writeRootIntent(cleanPrompt, epoch, extracted.assets);

    if (!this.unlimitedEnergy && initialEnergy < this.eMin) {
      this.recordTrace({
        type: 'ENERGY_DROP',
        epoch,
        energy: initialEnergy,
        summary: `root intent dropped (energy=${initialEnergy} < E_min=${this.eMin})`,
        data: {
          kind: 'spawn',
          target: cleanPrompt,
          requestedEnergy: initialEnergy,
          allocatedEnergy: initialEnergy,
          remainingEnergy: initialEnergy,
          eMin: this.eMin,
          scaled: false,
          reason: 'below_E_min',
        },
      });
      this.checkQuiescence();
      return rootIntentId;
    }

    const grantedEnergy = this.unlimitedEnergy
      ? 100
      : this.allocateSessionEnergy(initialEnergy, 'root_intent', { rootIntentId });
    if (!this.unlimitedEnergy && grantedEnergy < this.eMin) {
      this.checkQuiescence();
      return rootIntentId;
    }

    const packet = this.createThoughtPacket({
      parentId: null,
      rootIntentId,
      enqueuedEpoch: epoch,
      baseEpoch: epoch,
      energy: grantedEnergy,
      focusPrompt: cleanPrompt,
      contextTags: ['root_intent'],
      constraints: narrowConstraints(undefined, options.constraints),
    });

    this.enqueue(packet, extracted.mediaParts);
    this.announce(packet, undefined, requestedEnergyForTrace, grantedEnergy < requestedEnergyForTrace);
    this.pump();
    return rootIntentId;
  }

  injectUserInput(text: string, energyOrOptions: number | UserInputOptions = this.defaultImpulseEnergy): InjectUserInputResult {
    if (this.disposed) {
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }
    const options = typeof energyOrOptions === 'number' ? {} : energyOrOptions;
    const energy = typeof energyOrOptions === 'number' ? energyOrOptions : (options.energy ?? (options.depth ? DEPTH_BUDGETS[options.depth] : this.defaultImpulseEnergy));
    const extracted = this.extractMediaAndAssets(options.parts, options.assets);
    const cleanText = [text.trim(), ...extracted.textParts].filter(Boolean).join('\n') ||
      (extracted.mediaParts.length ? '[用户追加了多模态附件]' : '');
    const requestedEnergyForTrace = this.unlimitedEnergy && energy === this.defaultImpulseEnergy ? 100 : energy;
    if (!cleanText && !extracted.mediaParts.length) {
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }

    if (!this.currentRootIntentId) {
      this.startIntent(text, { ...options, energy });
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }

    const wasQuiescent = this.isQuiescent();
    const isIdleFollowUp = wasQuiescent && (this.autoReplenishOnIdle || this.maxSessionEnergy === null);
    const currentEpoch = this.blackboard.getEpoch();
    const normalized = normalizePrompt(cleanText);
    const now = Date.now();

    // Idempotent duplicate impulse check:
    // - During active runs (or fixed-budget mode): match any active user_impulse OR recent 60s window.
    // - After quiescence in interactive multi-turn mode: only block rapid accidental double-clicks (<= 10s),
    //   so legitimate follow-up commands like "继续" work across turns.
    const activeMatch = isIdleFollowUp
      ? undefined
      : this.blackboard
          .getActiveEntries()
          .find((e) => e.type === 'user_impulse' && normalizePrompt(e.content) === normalized);
    const latestRecorded = this.recentImpulses[this.recentImpulses.length - 1];
    const effectiveDedupWindow = isIdleFollowUp
      ? Math.min(this.impulseDedupWindowMs, 10_000)
      : this.impulseDedupWindowMs;
    const recentMatch =
      latestRecorded &&
      latestRecorded.normalized === normalized &&
      now - latestRecorded.timestamp <= effectiveDedupWindow
        ? latestRecorded
        : undefined;

    if (!extracted.mediaParts.length && !this.stopped && (activeMatch || recentMatch)) {
      this.totalImpulsesDeduped += 1;
      this.recordTrace({
        type: 'IMPULSE_DEDUP',
        epoch: currentEpoch,
        energy: 0,
        summary: `duplicate user_impulse ignored (epoch stays E${currentEpoch}): "${truncate(cleanText, 64)}"`,
        data: {
          userText: cleanText,
          currentEpoch,
          matchedEntryId: activeMatch?.id ?? recentMatch?.entryId ?? null,
          matchedEpoch: activeMatch?.epoch ?? recentMatch?.epoch ?? currentEpoch,
          reason: activeMatch ? 'active_impulse_duplicate' : 'recent_window_duplicate',
        },
      });
      return { epoch: currentEpoch, deduplicated: true };
    }

    this.stopped = false;

    if (!this.unlimitedEnergy && isIdleFollowUp && this.maxSessionEnergy !== null && energy >= this.eMin) {
      const remaining = Math.max(0, this.maxSessionEnergy - this.totalEnergyInjected);
      if (remaining < energy && this.maxSessionEnergy < this.maxReplenishedSessionEnergy) {
        this.maxSessionEnergy = Math.min(
          this.maxReplenishedSessionEnergy,
          this.totalEnergyInjected + Math.floor(energy)
        );
      }
    }

    this.hasBeenActive = true;
    const previousEpoch = currentEpoch;
    const newEpoch = this.blackboard.bumpEpoch();

    // Always allow writing user_impulse to the blackboard for steering, even if session energy is capped.
    let impulseEntry!: BlackboardEntry;
    this.blackboard.write(
      {
        epoch: newEpoch,
        type: 'user_impulse',
        content: cleanText,
        tags: ['user_impulse', 'steering'],
        salience: 1.0,
        createdBy: 'user',
        assets: extracted.assets,
      },
      (stored) => {
        impulseEntry = stored;
        this.recentImpulses.push({
          normalized,
          raw: cleanText,
          epoch: newEpoch,
          entryId: stored.id,
          timestamp: now,
        });
        if (this.recentImpulses.length > 32) {
          this.recentImpulses.shift();
        }
        this.recordTrace({
          type: 'EPOCH_BUMP',
          epoch: newEpoch,
          energy: requestedEnergyForTrace,
          summary: `epoch ${previousEpoch} -> ${newEpoch} | user_impulse="${truncate(cleanText, 64)}"`,
          data: {
            previousEpoch,
            newEpoch,
            userText: cleanText,
            requestedEnergy: requestedEnergyForTrace,
            impulseEntryId: stored.id,
            ...(stored.assets?.length ? { assets: stored.assets } : {}),
          },
        });
        this.recordTrace({
          type: 'BOARD_WRITE',
          epoch: newEpoch,
          summary: `user_impulse ${stored.id}: "${truncate(cleanText, 64)}"`,
          data: {
            entryId: stored.id,
            entryType: stored.type,
            entryEpoch: stored.epoch,
            currentEpoch: newEpoch,
            staleSource: false,
            tags: stored.tags,
            salience: stored.salience,
            ...(stored.assets?.length ? { assets: stored.assets } : {}),
          },
        });
      }
    );

    const grantedEnergy = this.unlimitedEnergy
      ? 100
      : energy >= this.eMin
        ? this.allocateSessionEnergy(energy, 'user_impulse', {
            newEpoch,
            userText: cleanText,
            impulseEntryId: impulseEntry.id,
          })
        : 0;

    if (!this.unlimitedEnergy && energy < this.eMin) {
      this.recordTrace({
        type: 'ENERGY_DROP',
        epoch: newEpoch,
        energy,
        summary: `steering thought dropped (energy=${energy} < E_min=${this.eMin})`,
        data: {
          kind: 'spawn',
          target: 'user_impulse_steering',
          requestedEnergy: energy,
          allocatedEnergy: energy,
          remainingEnergy: energy,
          eMin: this.eMin,
          scaled: false,
          reason: 'below_E_min',
        },
      });
      this.checkQuiescence();
      return { epoch: newEpoch, deduplicated: false };
    }

    if (!this.unlimitedEnergy && grantedEnergy < this.eMin) {
      // Session budget capped: blackboard already updated, refuse extra steering thought spawn.
      this.checkQuiescence();
      return { epoch: newEpoch, deduplicated: false };
    }

    const packet = this.createThoughtPacket({
      parentId: null, rootIntentId: this.currentRootIntentId, enqueuedEpoch: newEpoch,
      baseEpoch: newEpoch, energy: grantedEnergy, focusPrompt: cleanText, contextTags: ['user_impulse'],
      constraints: narrowConstraints(undefined, options.constraints),
    });
    this.enqueue(packet, extracted.mediaParts);
    this.announce(packet, undefined, energy, grantedEnergy < energy);
    this.pump();
    return { epoch: newEpoch, deduplicated: false };
  }

  waitForQuiescence(timeoutMs?: number): Promise<void> {
    if (this.isQuiescent() && !this.active.size) {
      return Promise.resolve();
    }

    return new Promise((resolve, reject) => {
      let timer: NodeJS.Timeout | undefined;
      const done = () => {
        if (timer) clearTimeout(timer);
        resolve();
      };

      this.quiescenceWaiters.push(done);

      if (timeoutMs !== undefined && timeoutMs > 0) {
        timer = setTimeout(() => {
          const idx = this.quiescenceWaiters.indexOf(done);
          if (idx >= 0) this.quiescenceWaiters.splice(idx, 1);
          reject(new Error(`FluxEngine did not reach quiescence within ${timeoutMs}ms`));
        }, timeoutMs);
      }
    });
  }

  private allocateSessionEnergy(
    requested: number,
    source: 'root_intent' | 'user_impulse' | 'resonance' | 'review' | 'spawn',
    meta: Record<string, unknown> = {}
  ): number {
    if (this.unlimitedEnergy) return 100;
    const cleanRequested = Math.floor(requested);
    if (!Number.isFinite(cleanRequested) || cleanRequested <= 0) return 0;
    if (this.maxSessionEnergy === null) {
      this.totalEnergyInjected += cleanRequested;
      return cleanRequested;
    }

    const remaining = Math.max(0, this.maxSessionEnergy - this.totalEnergyInjected);

    if (remaining < (source === 'review' ? cleanRequested : this.eMin)) {
      this.recordTrace({
        type: 'SESSION_BUDGET_CAPPED',
        epoch: this.blackboard.getEpoch(),
        energy: 0,
        summary: `session budget capped (${source}): req=${cleanRequested}, granted=0 (used=${this.totalEnergyInjected}/${this.maxSessionEnergy})`,
        data: {
          source,
          requestedEnergy: cleanRequested,
          grantedEnergy: 0,
          totalEnergyInjected: this.totalEnergyInjected,
          maxSessionEnergy: this.maxSessionEnergy,
          remainingSessionBudget: remaining,
          rejected: true,
          ...meta,
        },
      });
      return 0;
    }

    if (cleanRequested > remaining) {
      this.totalEnergyInjected += remaining;
      this.recordTrace({
        type: 'SESSION_BUDGET_CAPPED',
        epoch: this.blackboard.getEpoch(),
        energy: remaining,
        summary: `session budget capped (${source}): req=${cleanRequested}, granted=${remaining} (used=${this.totalEnergyInjected}/${this.maxSessionEnergy})`,
        data: {
          source,
          requestedEnergy: cleanRequested,
          grantedEnergy: remaining,
          totalEnergyInjected: this.totalEnergyInjected,
          maxSessionEnergy: this.maxSessionEnergy,
          remainingSessionBudget: 0,
          partial: true,
          rejected: false,
          ...meta,
        },
      });
      return remaining;
    }

    this.totalEnergyInjected += cleanRequested;
    return cleanRequested;
  }

  private handleResonanceFire(rule: ResonanceRule, triggerEntry: BlackboardEntry): void {
    if (this.disposed || !this.currentRootIntentId) return;

    const epoch = this.blackboard.getEpoch();
    const desired = Math.floor(rule.triggerEnergy);

    if (!this.unlimitedEnergy && (desired < this.eMin || this.resonanceEnergyPool < this.eMin)) {
      this.recordTrace({
        type: 'ENERGY_DROP',
        epoch,
        energy: 0,
        summary: `resonance rule "${rule.id}" dropped (pool=${this.resonanceEnergyPool}, desired=${desired})`,
        data: {
          kind: 'resonance',
          ruleId: rule.id,
          requestedEnergy: desired,
          allocatedEnergy: 0,
          resonanceEnergyPool: this.resonanceEnergyPool,
          reason: 'resonance_pool_exhausted',
        },
      });
      return;
    }

    const sessionGrant = this.unlimitedEnergy
      ? 100
      : this.allocateSessionEnergy(Math.min(desired, this.resonanceEnergyPool), 'resonance', {
          ruleId: rule.id,
          triggerEntryId: triggerEntry.id,
        });
    if (!this.unlimitedEnergy && sessionGrant < this.eMin) return;

    if (!this.unlimitedEnergy) {
      this.resonanceEnergyPool -= sessionGrant;
      this.resonanceEnergyUsed += sessionGrant;
    }

    const resonancePacket = this.createThoughtPacket({
      role: rule.role ?? 'resonance',
      constraints: narrowConstraints(undefined, rule.constraints),
      parentId: `resonance:${rule.id}`,
      rootIntentId: this.currentRootIntentId,
      enqueuedEpoch: epoch,
      baseEpoch: epoch,
      energy: sessionGrant,
      focusPrompt: rule.focusPrompt,
      contextTags: Array.from(new Set(['resonance', ...rule.contextTags])),
    });

    this.enqueue(resonancePacket);
    this.announce(resonancePacket);

    this.recordTrace({
      type: 'RESONANCE_FIRE',
      epoch,
      thoughtId: resonancePacket.id,
      parentId: resonancePacket.parentId,
      energy: sessionGrant,
      summary: `rule="${rule.name}" triggered by ${triggerEntry.id} -> woke ${resonancePacket.id} (E=${sessionGrant}, poolRem=${this.resonanceEnergyPool})`,
      data: {
        ruleId: rule.id,
        ruleName: rule.name,
        triggerEntryId: triggerEntry.id,
        thoughtId: resonancePacket.id,
        energy: sessionGrant,
        resonancePoolRemaining: this.resonanceEnergyPool,
      },
    });

    queueMicrotask(() => {
      this.pump();
    });
  }


  private createThoughtPacket(input: Omit<ThoughtPacket, 'id' | 'status' | 'observedEpoch'>, id = 'T' + ++this.thoughtSeq): ThoughtPacket {
    return { id, status: 'queued', observedEpoch: input.baseEpoch, relayDepth: 0, ...input,
      ...(this.unlimitedEnergy ? { energy: 100, unlimitedEnergy: true } : {}) };
  }

  private enqueue(packet: ThoughtPacket, initialMediaParts?: ContentPart[]): void {
    this.hasBeenActive = true;
    this.queue.push({ enqueueSeq: ++this.enqueueSeq, packet, initialMediaParts: structuredClone(initialMediaParts), messages: [],
      controller: new AbortController(), startedAt: 0 });
    this.queue.sort((a, b) =>
      b.packet.energy - a.packet.energy ||
      b.packet.enqueuedEpoch - a.packet.enqueuedEpoch ||
      a.enqueueSeq - b.enqueueSeq
    );
  }

  private announce(p: ThoughtPacket, origin?: ThoughtPacket, requestedEnergy = p.energy, scaled = false): void {
    this.trace(p, 'THOUGHT_SPAWN', p.focusPrompt, { childId: p.id, parentId: p.parentId, priority: p.priority,
      role: p.role, focusPrompt: p.focusPrompt, contextTags: p.contextTags, baseEpoch: p.baseEpoch,
      enqueuedEpoch: p.enqueuedEpoch, relayDepth: p.relayDepth, requestedEnergy, allocatedEnergy: p.energy,
      scaled, inheritedFromStaleParent: !!origin && origin.observedEpoch < p.baseEpoch });
  }

  private extractMediaAndAssets(parts?: ContentPart[], explicitAssets?: AssetRef[]): {
    textParts: string[]; mediaParts: ContentPart[]; assets?: AssetRef[];
  } {
    const textParts: string[] = [];
    const mediaParts: ContentPart[] = [];
    const derived: AssetRef[] = [];
    for (const part of parts ?? []) {
      if (part.type === 'text') { if (part.text) textParts.push(part.text); continue; }
      mediaParts.push(structuredClone(part));
      const asset = part.type === 'asset_ref' ? part.asset : part.type === 'input_file' ? {
        id: 'asset_' + (++this.assetSeq), kind: 'file' as const,
        mimeType: part.input_file.mimeType, label: part.label ?? part.input_file.filename,
        byteLength: part.input_file.data.length,
      } : {
        id: 'asset_' + (++this.assetSeq), kind: part.type === 'input_audio' ? 'audio' as const : 'image' as const,
        ...(part.type === 'image_url' && part.mimeType ? { mimeType: part.mimeType } : {}),
        ...(part.label ? { label: part.label } : {}),
        ...(part.type === 'image_url' && !part.image_url.url.startsWith('data:') ? { url: part.image_url.url } : {}),
        ...(part.type === 'image_url' ? { byteLength: part.image_url.url.length } :
          part.type === 'input_audio' ? { byteLength: part.input_audio.data.length } : {}),
      };
      derived.push(asset);
    }
    const assets = sanitizeAssets([...(explicitAssets ?? []), ...derived]);
    return { textParts, mediaParts, ...(assets ? { assets } : {}) };
  }

  private trace(p: ThoughtPacket, type: TraceEventType, summary: string, data?: Args): void {
    this.recordTrace({ type, epoch: this.blackboard.getEpoch(), thoughtId: p.id,
      parentId: p.parentId, energy: p.energy, summary: p.id + ' ' + summary, data });
  }

  private pump(): void {
    if (this.disposed || this.stopped) return;
    while (this.activeThoughts < this.maxConcurrency && this.queue.length) {
      const f = this.queue.shift()!;
      const p = f.packet;
      const epochLag = this.blackboard.getEpoch() - p.enqueuedEpoch;
      if (epochLag >= this.maxQueueEpochLag) {
        p.status = 'evicted';
        this.totalThoughtsEvicted++;
        this.trace(p, 'THOUGHT_EVICTED_STALE', 'evicted before start', { epochLag });
        continue;
      }
      this.active.set(p.id, f);
      this.activeThoughts++;
      p.status = 'running';
      void this.runThought(f);
    }
    this.checkQuiescence();
  }

  killThought(thoughtId: string, reason = 'manual_kill'): {
    ok: boolean; status?: 'queued' | 'running' | 'tool_relay'; error?: string;
  } {
    const index = this.queue.findIndex(f => f.packet.id === thoughtId);
    const f = index >= 0 ? this.queue.splice(index, 1)[0] : this.active.get(thoughtId);
    if (f) {
      const status = index >= 0 ? 'queued' : 'running';
      f.packet.status = 'stopped';
      if (status === 'running') {
        f.controller.abort(new Error(reason));
        this.release(f);
      }
      this.trace(f.packet, 'THOUGHT_KILL', reason, { status, reason });
      this.pump();
      return { ok: true, status };
    }
    const batch = this.batches.get(thoughtId) ??
      [...this.batches.values()].find(b => b.origin.id === thoughtId);
    if (!batch) return { ok: false, error: 'No live thought or relay for ' + thoughtId };
    this.batches.delete(batch.id);
    this.activeTools -= batch.remaining;
    this.toolRunner.cancelOrigin(batch.origin.id);
    for (const id of batch.pending) this.supersedeEntry(id, reason);
    this.recordTrace({ type: 'THOUGHT_KILL', epoch: this.blackboard.getEpoch(), thoughtId,
      summary: reason, data: { reason, status: 'tool_relay', originThoughtId: batch.origin.id, relayThoughtId: batch.id } });
    this.checkQuiescence();
    return { ok: true, status: 'tool_relay' };
  }

  private release(f: Runtime): void {
    if (!this.active.delete(f.packet.id)) return;
    this.activeThoughts--;
    f.messages.length = 0;
    f.finishStream?.();
  }

  private descriptors(constraints?: ThoughtConstraints): ToolDescriptor[] {
    const allowed = constraints?.allowedTools;
    const tools = structuredClone(this.tools.listDescriptors().filter(t =>
      !syscalls.some(s => s.name === t.name) && (allowed === undefined || allowed.includes(t.name))));
    for (const { parametersSchema } of tools) {
      parametersSchema.properties = { ...structuredClone(relayFields), ...parametersSchema.properties as Args };
    }
    const calls = constraints?.allowSurface === false ? syscalls.filter(s => s.name !== 'surface') : syscalls;
    return [...structuredClone(calls), ...tools];
  }

  private async runThought(f: Runtime): Promise<void> {
    const p = f.packet;
    const signal = AbortSignal.any([this.runAbortController.signal, f.controller.signal]);
    const current = () => !signal.aborted && this.active.get(p.id) === f && !this.stopped;
    const thinkCost = this.unlimitedEnergy ? 0 : this.cThink;
    const remainingEnergy = Math.max(0, p.energy - thinkCost);
    let allocatedEnergy = 0;
    try {
      this.totalThoughtsExecuted++;
      f.startedAt = Date.now();
      p.observedEpoch = this.blackboard.getEpoch();
      p.activeSiblings = [...this.active.values()].filter(other => other !== f).map(other => ({
        id: other.packet.id, role: other.packet.role, status: 'running', energy: other.packet.energy,
        baseEpoch: other.packet.baseEpoch, focusPrompt: other.packet.focusPrompt, runningMs: f.startedAt - other.startedAt,
      }));
      const sliceLimit = p.constraints?.maxSliceEntries
        ? Math.min(this.maxSliceEntries, p.constraints.maxSliceEntries) : this.maxSliceEntries;
      const blackboard = this.blackboard.getSlice(p.rootIntentId, p.contextTags, sliceLimit,
        { pinnedEntryIds: p.pinnedEntryIds });
      const text = JSON.stringify({ blackboard, incomingRelay: p.incomingRelay, thought: {
        thoughtId: p.id, parentId: p.parentId, observedEpoch: p.observedEpoch,
        energyMode: this.unlimitedEnergy ? 'unlimited' : 'finite', energy: p.energy,
        remainingEnergyAfterThink: remainingEnergy, cThink: thinkCost,
        eMin: this.eMin, focusPrompt: p.focusPrompt, activeSiblings: p.activeSiblings,
      } });
      f.messages.push({ role: 'user', content: f.initialMediaParts?.length
        ? [{ type: 'text', text }, ...f.initialMediaParts] : text });
      f.initialMediaParts = undefined;
      const previews = new Map<string | number, { buffer: string; sent: number }>();
      const meta = { thoughtId: p.id, parentId: p.parentId, role: p.role, epoch: p.observedEpoch, step: 1 };
      const finishStream = () => {
        if (f.finishStream !== finishStream) return;
        f.finishStream = undefined;
        this.emitStream({ ...meta, kind: 'done', delta: '' });
      };
      f.finishStream = finishStream;
      const provider = this.resolveProvider?.(structuredClone(p)) ?? this.provider;
      this.trace(p, 'THOUGHT_START', p.focusPrompt, { ...structuredClone(p), provider: provider.name,
        remainingEnergy, remainingEnergyAfterThink: remainingEnergy });
      if (!current()) return;
      const { content, toolCalls, reasoning } = await provider.inferStep({
        packet: structuredClone(p), step: 1, maxSteps: 1, messages: structuredClone(f.messages),
        tools: this.descriptors(p.constraints), maxTokens: p.constraints?.maxTokens,
        onDelta: (delta: LLMStreamDelta) => {
          if (!current() || f.finishStream !== finishStream) return;
          if (p.constraints?.allowSurface === false && delta.kind !== 'reasoning') return;
          if (delta.kind !== 'tool_args') {
            this.emitStream({ ...meta, kind: delta.kind, delta: delta.delta });
            return;
          }
          if (delta.toolName !== 'surface' || p.observedEpoch !== this.blackboard.getEpoch()) return;
          const key = delta.toolCallIndex ?? delta.toolCallId ?? 0;
          const preview = previews.get(key) ?? { buffer: '', sent: 0 };
          previews.set(key, preview);
          preview.buffer += delta.delta;
          const text = extractStreamingJsonStringField(preview.buffer, 'message');
          if (text.length > preview.sent) {
            this.emitStream({ ...meta, kind: 'surface_preview', delta: text.slice(preview.sent) });
            preview.sent = text.length;
          }
        },
      }, signal);
      if (!current()) return;
      f.messages.push({ role: 'assistant', content, toolCalls, reasoning });
      allocatedEnergy = this.processOutput(p, remainingEnergy, content, toolCalls, reasoning);
    } catch (error) {
      if (!current()) return;
      this.totalThoughtErrors++;
      this.trace(p, 'THOUGHT_ERROR', String(error), { error: String(error) });
      this.recordThoughtErrorToBoard(p, p.observedEpoch, String(error));
    } finally {
      if (current()) {
        const scratchpadClearedMessages = f.messages.length;
        this.release(f);
        p.status = 'dead';
        this.lastThoughtDieRemEnergyByEpoch.set(p.observedEpoch, remainingEnergy);
        this.trace(p, 'THOUGHT_DIE', 'released', {
          initialEnergy: p.energy, thinkCost, allocatedEnergy, remainingEnergy, scratchpadClearedMessages,
        });
        this.pump();
      }
    }
  }

  private externalCall(call: LLMToolCall): ExternalCall {
    const tool = this.tools.get(call.name);
    const properties = tool?.parametersSchema.properties ?? {};
    const args = { ...call.args };
    const result: ExternalCall = { name: call.name, effect: tool?.effect ?? 'read', args };
    if (!Object.hasOwn(properties, 'onResultFocus')) {
      result.focus = str(args.onResultFocus);
      delete args.onResultFocus;
    }
    return result;
  }

  private processOutput(p: ThoughtPacket, remaining: number, content: string, calls: LLMToolCall[], reasoning?: string): number {
    let allocatedEnergy = 0;
    const paths: Continuation[] = [];
    const external: ExternalCall[] = [];
    let progress = false;
    let final = false;
    const passed = (urgency: SurfaceUrgency) => {
      if (urgency === 'final') final = true;
      else progress = true;
    };
    if (!calls.length && content.trim()) this.surface(p, { message: content.trim(), urgency: 'final', reasoning }, passed);
    for (const call of calls) {
      if (!this.active.has(p.id)) return allocatedEnergy;
      const { name, args } = call;
      if (name === 'write_board') {
        if (this.writeBoard(p, args)) progress = true;
      } else if (name === 'surface') {
        this.surface(p, { ...args, reasoning }, passed);
      } else if (name === 'spawn') {
        const target = str(args.focusPrompt);
        if (!target) continue;
        const normalized = normalizePrompt(target);
        const ordinal = extractOrdinalSignature(normalized);
        const matches = (focus: string) => {
          const prev = normalizePrompt(focus);
          return extractOrdinalSignature(prev) === ordinal &&
            bigramDiceSimilarity(prev, normalized) >= this.thoughtDedupThreshold;
        };
        const epoch = this.blackboard.getEpoch();
        const matchedLiveId = [...this.active.values(), ...this.queue].find(({ packet }) =>
          packet.id !== p.id && packet.baseEpoch === epoch && matches(packet.focusPrompt))?.packet.id;
        if (matchedLiveId || paths.some(path => matches(path.target))) {
          this.totalThoughtsDeduped++;
          this.trace(p, 'THOUGHT_DEDUP', target, {
            parentId: p.id, focusPrompt: target, ...(matchedLiveId && { matchedThoughtId: matchedLiveId }),
          });
        } else {
          paths.push({ kind: 'spawn', target, priority: parsePriority(args.priority),
            role: str(args.role) || undefined, tags: strings(args.contextTags) });
        }
      } else if (this.tools.has(name) && (p.constraints?.allowedTools === undefined || p.constraints.allowedTools.includes(name))) {
        external.push(this.externalCall(call));
      }
    }
    if (!this.active.has(p.id)) return allocatedEnergy;
    const depthLimit = (p.relayDepth ?? 0) >= this.maxRelayDepth;
    if (!paths.length && !external.length && !this.queue.length && this.activeThoughts <= 1 && !this.activeTools) {
      this.gate.flushAll();
      const currentEpoch = this.blackboard.getEpoch();
      if (!final && this.lastSurfaceUrgencyByEpoch.get(currentEpoch) !== 'final' &&
          !p.focusPrompt.startsWith(AUTO_CONTINUE_PREFIX) && progress && p.constraints?.allowSurface !== false &&
          p.observedEpoch === currentEpoch && !depthLimit && (this.unlimitedEnergy || remaining >= this.eMin)) {
        paths.push({ kind: 'spawn', priority: 'normal',
          target: `${AUTO_CONTINUE_PREFIX} 上一念头已向黑板写入进度或发出阶段汇报但未派发下一跳；请对照黑板最新内容继续执行下一步工具或派生念头，若任务已全部完成请调用 surface(urgency: "final") 收尾。` });
      }
    }

    const blocked: ExternalCall[] = [];
    const valid: ExternalCall[] = [];
    for (const call of external) {
      if (call.effect === 'write' && p.observedEpoch < this.blackboard.getEpoch()) blocked.push(call);
      else valid.push(call);
    }
    if (valid.length) paths.push({ kind: 'tool_relay', priority: 'normal', target: valid.map(c => c.name).join(', ') });
    if (blocked.length) paths.push({ kind: 'review', priority: 'normal', target: blocked.map(c => c.name).join(', ') });
    const totalWeight = paths.reduce((sum, path) => sum + PRIORITY_WEIGHTS[path.priority], 0);
    const scaled = !this.unlimitedEnergy && paths.length > 1;
    for (const path of paths) {
      if (!this.active.has(p.id)) return allocatedEnergy;
      const parentShare = this.unlimitedEnergy ? 100 : paths.length === 1 ? remaining
        : Math.floor(PRIORITY_WEIGHTS[path.priority] * remaining / totalWeight);
      let energy = parentShare;
      if (path.kind === 'review' && !depthLimit && !this.unlimitedEnergy && energy < this.eMin) {
        energy += this.allocateSessionEnergy(Math.max(this.eMin, this.cThink) - energy, 'review');
      }
      const dropped = depthLimit || (!this.unlimitedEnergy && energy < this.eMin);
      if (dropped) {
        this.trace(p, 'ENERGY_DROP', path.target, { kind: path.kind === 'review' ? 'spawn' : path.kind,
          target: path.target, priority: path.priority, requestedEnergy: parentShare, allocatedEnergy: energy, remainingEnergy: remaining,
          eMin: this.eMin, scaled, reason: depthLimit ? 'max_relay_depth' : 'below_E_min' });
      }
      if (!dropped) allocatedEnergy += parentShare;
      if (path.kind === 'review') this.review(p, blocked, energy, dropped);
      else if (!dropped && path.kind === 'tool_relay') this.dispatch(p, valid, energy, parentShare, scaled);
      else if (!dropped) {
        const child = this.peer(p, energy, path.target, path.tags?.length ? path.tags : p.contextTags, path.priority, path.role);
        this.enqueue(child);
        this.announce(child, p, parentShare, scaled);
      }
    }
    return allocatedEnergy;
  }

  private peer(p: ThoughtPacket, energy: number, focusPrompt: string, contextTags: string[], priority: SpawnPriority, role?: string, id?: string) {
    const epoch = this.blackboard.getEpoch();
    return this.createThoughtPacket({ parentId: p.id, rootIntentId: p.rootIntentId, energy, priority, role,
      constraints: narrowConstraints(p.constraints),
      enqueuedEpoch: epoch, baseEpoch: epoch, relayDepth: (p.relayDepth ?? 0) + 1, focusPrompt,
      contextTags: [...new Set(contextTags)] }, id);
  }

  private review(p: ThoughtPacket, calls: ExternalCall[], energy: number, dropped: boolean): void {
    const currentEpoch = this.blackboard.getEpoch();
    const details = calls.map(c => c.name + ' ' + canonicalizeArgs(c.args)).join('\n');
    const focus = 'Epoch upgraded from ' + p.observedEpoch + ' to ' + currentEpoch +
      '. Re-evaluate these blocked writes against the newest user_impulse before taking any action:\n' + details;
    const review = dropped ? undefined : this.peer(p, energy, focus, ['user_impulse', ...p.contextTags], 'normal', 'review');
    if (review) this.enqueue(review);
    for (const call of calls) {
      this.trace(p, 'TOOL_BLOCKED_STALE_WRITE', call.name, { originThoughtId: p.id, toolName: call.name,
        args: call.args, parentBaseEpoch: p.baseEpoch, observedEpoch: p.observedEpoch,
        currentEpoch, reviewThoughtId: review?.id, allocatedEnergy: energy });
    }
    if (review) this.announce(review, p);
  }

  private writeBoard(p: ThoughtPacket, args: Args): boolean {
    const type = str(args.entryType) as BlackboardEntryType;
    const content = str(args.content);
    if (!writable.includes(type) || !content) return false;
    const stale = p.observedEpoch < this.blackboard.getEpoch();
    if (stale && CONTROL_PLANE_ENTRY_TYPES.has(type)) {
      this.trace(p, 'BOARD_BLOCKED_STALE_CONTROL', type, { entryType: type, observedEpoch: p.observedEpoch });
      return false;
    }
    const supersedes = strings(args.supersedes).filter(id => {
      const target = this.blackboard.getEntry(id);
      return target && (!stale || (target.epoch === p.observedEpoch && !CONTROL_PLANE_ENTRY_TYPES.has(target.type)));
    });
    const entry = this.blackboard.write({
      type, epoch: p.observedEpoch, content, supersedes, tags: strings(args.tags), createdBy: p.id,
      assets: Array.isArray(args.assets) ? args.assets as AssetRef[] : undefined,
      salience: typeof args.salience === 'number' ? args.salience : undefined,
    });
    this.trace(p, 'BOARD_WRITE', type + ' ' + entry.id, { entryId: entry.id, entryType: type,
      entryEpoch: entry.epoch, tags: entry.tags, staleSource: stale });
    for (const entryId of entry.supersedes ?? []) {
      this.trace(p, 'BOARD_SUPERSEDE', entryId, { entryId, supersededBy: entry.id });
    }
    return !stale;
  }

  private surface(p: ThoughtPacket, args: Args, passed: (urgency: SurfaceUrgency) => void): void {
    const currentEpoch = this.blackboard.getEpoch();
    const urgency = args.urgency === 'milestone' || args.urgency === 'stream_chunk' ? args.urgency : 'final';
    if (p.constraints?.allowSurface === false) {
      const record: SurfaceBlockedRecord = {
        thoughtId: p.id, baseEpoch: p.observedEpoch, currentEpoch, message: str(args.message), urgency,
        reason: 'surface_disallowed', detail: 'Surface disabled for this thought', timestamp: Date.now(),
      };
      this.disallowedSurfaces.push(record);
      this.trace(p, 'SURFACE_BLOCKED', record.detail, { ...record });
      return;
    }
    const assets = sanitizeAssets(Array.isArray(args.assets) ? args.assets as AssetRef[] : undefined);
    this.gate.submit({
      thoughtId: p.id, baseEpoch: p.observedEpoch, currentEpoch, message: str(args.message),
      reasoning: typeof args.reasoning === 'string' ? args.reasoning : undefined,
      urgency,
      tags: strings(args.tags), confidence: numberOr(args.confidence, 0.9), assets,
      supersedesPrevious: args.supersedesPrevious === true,
    }, this.activeThoughts > 1 || this.gate.getPendingCount() > 0, decision => {
      if (this.stopped || this.disposed) return;
      if (!decision.passed) {
        this.trace(p, 'SURFACE_BLOCKED', decision.record.detail, { ...decision.record });
        return;
      }
      const out = decision.output;
      this.lastSurfacePassSeqByEpoch.set(currentEpoch, ++this.monotonicSeq);
      this.lastSurfaceUrgencyByEpoch.set(currentEpoch, out.urgency);
      const speakers = this.surfacedThoughtsByEpoch.get(currentEpoch) ?? new Set<string>();
      speakers.add(p.id);
      this.surfacedThoughtsByEpoch.set(currentEpoch, speakers);
      this.trace(p, 'SURFACE_PASS', truncate(out.message, 80), { ...out, surfaceId: out.id });
      this.echoSurfaceOutputToBoard(out);
      passed(out.urgency);
    });
  }

  private dispatch(p: ThoughtPacket, calls: ExternalCall[], energy: number, requestedEnergy: number, scaled: boolean): void {
    const id = 'T' + ++this.thoughtSeq;
    const focus = strings(calls.map(c => c.focus)).join('\n');
    const batch: RelayBatch = { id, origin: p, energy, requestedEnergy, scaled, focus, remaining: calls.length, pending: new Set(), outcomes: [] };
    this.batches.set(id, batch);
    this.activeTools += calls.length;
    const lateWrites: ExternalCall[] = [];
    for (const [index, call] of calls.entries()) {
      if (!this.batches.has(id)) return;
      const { name: toolName, args, effect } = call;
      const dispatchId = 'D' + ++this.dispatchSeq;
      const canonicalArgs = canonicalizeArgs(args);
      let cacheKey = dispatchId;
      if (effect === 'read') {
        try {
          const version = this.tools.get(toolName)?.cacheVersion?.();
          cacheKey = JSON.stringify([toolName, canonicalArgs, version]);
        } catch {
          // A broken cache version hook must not strand the batch.
        }
      }
      const job: ToolDispatchJob = {
        dispatchId, toolName, args, canonicalArgs, effect, allocatedEnergy: energy,
        cacheKey,
        originThoughtId: p.id, rootIntentId: p.rootIntentId, dispatchedEpoch: p.observedEpoch,
        relayFocusPrompt: focus, relayContextTags: p.contextTags,
      };
      const tags = [...new Set([toolName, ...p.contextTags])];
      const data = { toolName, dispatchId, args, effect, originThoughtId: p.id, relayThoughtId: id, allocatedEnergy: energy };
      // Each logical submission owns a pending marker, including shared reads.
      const pending = this.blackboard.write({ type: 'pending_tool', tags, createdBy: p.id,
        epoch: p.observedEpoch, content: toolName + ' ' + canonicalArgs }, entry => batch.pending.add(entry.id));
      if (!this.batches.has(id)) return;
      // Subscribers can steer synchronously even during publication of the pending marker.
      if (effect === 'write' && p.observedEpoch < this.blackboard.getEpoch()) {
        this.activeTools--;
        batch.remaining--;
        batch.pending.delete(pending.id);
        this.supersedeEntry(pending.id, 'stale_write');
        lateWrites.push(call);
        continue;
      }
      job.pendingEntryId = pending.id;
      const status = this.toolRunner.submit(job, {
        onWritePending: () => pending.id,
        onWriteResult: (leader, ok, output, pendingId, assets, pendingIds = [pendingId]) => {
          // Retire every waiter atomically before resonance evaluates the shared evidence.
          const entry = this.blackboard.write({ type: 'tool_result', tags: [toolName, ...leader.relayContextTags],
            createdBy: leader.originThoughtId, epoch: leader.dispatchedEpoch, content: output, supersedes: pendingIds, assets });
          for (const entryId of pendingIds) {
            this.trace(p, 'BOARD_SUPERSEDE', entryId, { entryId, supersededBy: entry.id, ok });
          }
          return entry.id;
        },
        onComplete: outcome => {
          if (!this.batches.has(id)) return;
          batch.pending.delete(pending.id);
          if (this.blackboard.markSuperseded(pending.id)) {
            this.trace(p, 'BOARD_SUPERSEDE', pending.id, { entryId: pending.id, supersededBy: outcome.boardEntryId });
          }
          this.settleTool(batch, index, { ...outcome, supersededPendingId: pending.id });
        },
      });
      if (status.kind === 'dispatched') {
        this.totalToolsExecuted++;
        this.trace(p, 'TOOL_DISPATCH', toolName, { ...data, pendingEntryId: status.pendingEntryId });
      } else {
        this.totalToolsDeduped++;
        this.trace(p, 'TOOL_DEDUP', toolName, { ...data, ...status, pendingEntryId: pending.id });
      }
    }
    if (lateWrites.length && this.batches.has(id)) {
      const grant = batch.remaining ? this.allocateSessionEnergy(Math.max(this.cThink, this.eMin), 'review') : energy;
      if (!batch.remaining) this.batches.delete(id);
      this.review(p, lateWrites, grant, !this.unlimitedEnergy && grant < this.eMin);
    }
  }

  private settleTool(batch: RelayBatch, index: number, outcome: ToolCompletionOutcome): void {
    if (!this.batches.has(batch.id)) return;
    batch.outcomes[index] = outcome;
    this.activeTools--;
    if (--batch.remaining) return;
    const { origin: p, energy, id, focus } = batch;
    const results = batch.outcomes.filter(Boolean);
    const trimmedFocus = p.focusPrompt.trimStart();
    const fallbackFocus = trimmedFocus.startsWith(DEFAULT_RELAY_PREFIX)
      ? trimmedFocus
      : DEFAULT_RELAY_PREFIX + p.focusPrompt;
    const next = this.peer(p, energy, focus || fallbackFocus,
      [...p.contextTags, ...results.map(r => r.job.toolName)], 'normal', p.role, id);
    next.pinnedEntryIds = [...new Set(results.map(r => r.boardEntryId))];
    next.incomingRelay = {
      fromThoughtId: p.id, previousFocus: p.focusPrompt, onResultFocus: focus || undefined,
      completedTools: results.map(({ job, boardEntryId, ok }) => ({
        toolName: job.toolName, dispatchId: job.dispatchId, args: job.args, boardEntryId, ok,
      })),
    };
    // Results publish individually. Commit the DAG edges together at the successor's actual epoch.
    for (const { job, ok, durationMs, boardEntryId, supersededPendingId, dedupMode } of results) {
      this.trace(p, 'TOOL_DONE', job.toolName, { toolName: job.toolName, dispatchId: job.dispatchId,
        args: job.args, effect: job.effect, ok, durationMs, boardEntryId, supersededPendingId, dedupMode,
        originThoughtId: p.id, relayThoughtId: id, relayEnergy: energy, relayEpoch: next.baseEpoch });
      if (!this.batches.has(id)) return;
    }
    this.batches.delete(id);
    this.enqueue(next, results.flatMap(r => r.parts ?? []));
    this.announce(next, p, batch.requestedEnergy, batch.scaled);
    this.pump();
  }

  private echoSurfaceOutputToBoard(output: SurfaceOutput): void {
    if (!this.echoSurfaceToBoard || this.disposed) return;
    const content = excerptText(output, 1200);
    try {
      this.blackboard.write(
        {
          epoch: output.epoch,
          type: 'surface_log',
          content,
          tags: Array.from(new Set(['surface_log', ...output.tags])),
          salience: 0.92,
          createdBy: output.thoughtId,
        },
        (entry) => {
          try {
            this.recordTrace({
              type: 'BOARD_WRITE',
              epoch: output.epoch,
              thoughtId: output.thoughtId,
              summary: `surface_log ${entry.id} (${output.id}): "${truncate(output.message, 60)}"`,
              data: {
                entryId: entry.id,
                entryType: entry.type,
                entryEpoch: entry.epoch,
                currentEpoch: output.epoch,
                staleSource: false,
                surfaceId: output.id,
                tags: entry.tags,
                salience: entry.salience,
              },
            });
          } catch {
            // Isolate trace sink failures on surface echo.
          }
        }
      );
    } catch {
      // Never disrupt surface path if board echo fails.
    }
  }

  private recordThoughtErrorToBoard(
    packet: ThoughtPacket,
    epoch: number,
    errorMessage: string
  ): void {
    if (this.disposed) return;
    this.monotonicSeq += 1;
    const errorSeq = this.monotonicSeq;
    const list = this.thoughtErrorsByEpoch.get(epoch) ?? [];
    list.push({
      thoughtId: packet.id,
      focusPrompt: truncate(packet.focusPrompt, 90),
      error: errorMessage,
      seq: errorSeq,
    });
    this.thoughtErrorsByEpoch.set(epoch, list);

    if (!this.echoErrorToBoard) return;
    try {
      this.blackboard.write(
        {
          epoch,
          type: 'system_error',
          content: `[节点异常 ${packet.id}] 任务「${truncate(packet.focusPrompt, 90)}」失败：${truncate(errorMessage, 200)}`,
          tags: Array.from(new Set(['system_error', ...packet.contextTags.slice(0, 4)])),
          salience: 0.94,
          createdBy: 'engine:error',
        },
        (entry) => {
          try {
            this.recordTrace({
              type: 'BOARD_WRITE',
              epoch,
              thoughtId: packet.id,
              summary: `system_error ${entry.id} (${packet.id}): "${truncate(errorMessage, 60)}"`,
              data: {
                entryId: entry.id,
                entryType: entry.type,
                entryEpoch: entry.epoch,
                currentEpoch: epoch,
                staleSource: false,
                tags: entry.tags,
                salience: entry.salience,
              },
            });
          } catch {
            // Isolate trace sink failures on error echo.
          }
        }
      );
    } catch {
      // Never disrupt error handling if board echo fails.
    }
  }

  private tryEmitErrorQuiescenceNotice(): boolean {
    if (!this.enableQuiescenceGuard || this.disposed) return false;
    const epoch = this.blackboard.getEpoch();
    const errors = this.thoughtErrorsByEpoch.get(epoch);
    if (!errors || errors.length === 0) return false;

    const lastSurfaceSeq = this.lastSurfacePassSeqByEpoch.get(epoch) ?? 0;
    const unreportedErrors = errors.filter((item) => item.seq > lastSurfaceSeq);
    if (unreportedErrors.length === 0) return false;

    const brief = unreportedErrors
      .slice(-2)
      .map((item) => `${item.thoughtId}: ${truncate(item.error, 90)}`)
      .join('；');
    const message =
      lastSurfaceSeq > 0
        ? `后续接力分支在当前回合（E${epoch}）执行异常（${brief}），引擎已安全释放并发槽位并保留此前已交付内容与黑板记忆。你可以直接发送“继续”从当前进度接着推进。`
        : `当前回合（E${epoch}）因节点执行异常未能产出回复（${brief}），引擎已安全释放并发槽位。你可以直接发送“继续”重试，或拆小单步目标（如每次推进 1~2 章）避免单次生成超时。`;

    const decision = this.gate.evaluate({
      thoughtId: 'engine:quiescence_guard',
      baseEpoch: epoch,
      currentEpoch: epoch,
      message,
      confidence: 1,
      tags: ['system_error', 'quiescence_guard'],
      urgency: 'final',
      supersedesPrevious: false,
    });

    if (decision.passed) {
      this.monotonicSeq += 1;
      this.lastSurfacePassSeqByEpoch.set(epoch, this.monotonicSeq);
      this.lastSurfaceUrgencyByEpoch.set(epoch, decision.output.urgency);
      try {
        this.recordTrace({
          type: 'SURFACE_PASS',
          epoch,
          thoughtId: 'engine:quiescence_guard',
          summary: `engine:quiescence_guard -> USER (${decision.output.id}, final, error-notice): "${truncate(message, 64)}"`,
          data: {
            surfaceId: decision.output.id,
            baseEpoch: epoch,
            currentEpoch: epoch,
            urgency: decision.output.urgency,
            supersedesPrevious: false,
            errorNotice: true,
            confidence: 1,
            message: decision.output.message,
          },
        });
      } catch {
        // Isolate trace sink failures.
      }
      return true;
    }

    return false;
  }

  private tryEmitEnergyExhaustedNotice(): boolean {
    if (this.unlimitedEnergy || !this.enableQuiescenceGuard || this.disposed) return false;
    const epoch = this.blackboard.getEpoch();
    if (this.lastSurfaceUrgencyByEpoch.get(epoch) === 'final') return false;

    const lastSurfaceSeq = this.lastSurfacePassSeqByEpoch.get(epoch) ?? 0;
    const lastDropSeq = this.lastEnergyDropSeqByEpoch.get(epoch) ?? 0;
    const droppedAfterSurface = lastDropSeq > 0 && lastDropSeq >= lastSurfaceSeq;

    const hasActivePlan = this.blackboard
      .getActiveEntries()
      .some((e) => e.type === 'plan_anchor');
    const lastRem = this.lastThoughtDieRemEnergyByEpoch.get(epoch);
    const planExhausted = hasActivePlan && lastRem !== undefined && lastRem < this.eMin;

    if (!droppedAfterSurface && !planExhausted) return false;

    const triggerSeq = Math.max(lastDropSeq, lastSurfaceSeq, 1);
    if ((this.energyNoticeEmittedSeqByEpoch.get(epoch) ?? 0) >= triggerSeq) return false;

    const message = this.remainingSessionBudget !== null && this.remainingSessionBudget < this.eMin
      ? '会话预算已耗尽。'
      : '本轮预算已耗尽。发送“继续”可接着执行。';

    const decision = this.gate.evaluate({
      thoughtId: 'engine:energy_checkpoint',
      baseEpoch: epoch,
      currentEpoch: epoch,
      message,
      confidence: 1,
      tags: ['energy_checkpoint', 'quiescence_guard'],
      urgency: 'milestone',
      supersedesPrevious: false,
    });

    if (decision.passed) {
      this.monotonicSeq += 1;
      this.lastSurfacePassSeqByEpoch.set(epoch, this.monotonicSeq);
      this.energyNoticeEmittedSeqByEpoch.set(epoch, this.monotonicSeq);
      try {
        this.recordTrace({
          type: 'SURFACE_PASS',
          epoch,
          thoughtId: 'engine:energy_checkpoint',
          summary: `engine:energy_checkpoint -> USER (${decision.output.id}, milestone, energy-checkpoint): "${truncate(message, 64)}"`,
          data: {
            surfaceId: decision.output.id,
            baseEpoch: epoch,
            currentEpoch: epoch,
            urgency: decision.output.urgency,
            supersedesPrevious: false,
            energyCheckpoint: true,
            confidence: 1,
            message: decision.output.message,
          },
        });
      } catch {
        // Isolate trace sink failures.
      }
      return true;
    }

    return false;
  }

  private tryFireQuiescenceGuard(): boolean {
    if (this.disposed || !this.enableQuiescenceGuard || !this.currentRootIntentId) return false;

    const epoch = this.blackboard.getEpoch();
    if (this.quiescenceGuardFiredEpochs.has(epoch)) return false;

    if (this.surfacedThoughtsByEpoch.get(epoch)?.size || this.lastSurfacePassSeqByEpoch.has(epoch)) return false;
    const unsurfacedEvidence = this.blackboard.getActiveEntries().filter(entry =>
      entry.epoch === epoch && ['fact', 'decision', 'conclusion', 'tool_result'].includes(entry.type));
    if (unsurfacedEvidence.length === 0) return false;
    if (!this.unlimitedEnergy && this.resonanceEnergyPool < Math.max(this.eMin, this.cThink)) return false;

    const desired = this.unlimitedEnergy ? 100 : Math.min(this.quiescenceGuardEnergy, this.resonanceEnergyPool);
    const sessionGrant = this.unlimitedEnergy
      ? 100
      : this.allocateSessionEnergy(desired, 'resonance', {
          ruleId: 'quiescence_synthesis',
          epoch,
          unsurfacedCount: unsurfacedEvidence.length,
        });
    if (!this.unlimitedEnergy && sessionGrant < Math.max(this.eMin, this.cThink)) return false;

    this.quiescenceGuardFiredEpochs.add(epoch);
    if (!this.unlimitedEnergy) {
      this.resonanceEnergyPool -= sessionGrant;
      this.resonanceEnergyUsed += sessionGrant;
    }

    const latestEvidence = unsurfacedEvidence[unsurfacedEvidence.length - 1];
    const synthesisPacket = this.createThoughtPacket({
      parentId: 'resonance:quiescence_synthesis',
      constraints: { allowSurface: true, allowedTools: [] },
      rootIntentId: this.currentRootIntentId,
      enqueuedEpoch: epoch,
      baseEpoch: epoch,
      energy: sessionGrant,
      focusPrompt: '请依据当前黑板证据向用户报告已核实的发现或进度检查点，明确未完成事项，不得虚构后续阶段。请直接 surface。',
      pinnedEntryIds: latestEvidence ? [latestEvidence.id] : [],
      contextTags: ['resonance', 'quiescence_synthesis', 'conclusion', 'decision', 'fact', 'tool_result'],
    });

    this.enqueue(synthesisPacket);
    this.announce(synthesisPacket);

    this.recordTrace({
      type: 'RESONANCE_FIRE',
      epoch,
      thoughtId: synthesisPacket.id,
      parentId: synthesisPacket.parentId,
      energy: sessionGrant,
      summary: `rule="静默进度检查" triggered by ${latestEvidence?.id ?? 'board'} (${unsurfacedEvidence.length} unsurfaced) -> woke ${synthesisPacket.id} (E=${sessionGrant}, poolRem=${this.resonanceEnergyPool})`,
      data: {
        ruleId: 'quiescence_synthesis',
        ruleName: '静默进度检查',
        triggerEntryId: latestEvidence?.id ?? null,
        unsurfacedCount: unsurfacedEvidence.length,
        thoughtId: synthesisPacket.id,
        energy: sessionGrant,
        resonancePoolRemaining: this.resonanceEnergyPool,
      },
    });

    this.pump();
    return true;
  }

  private checkQuiescence(): void {
    if (!this.queue.length && !this.activeThoughts && !this.activeTools && this.gate.getPendingCount()) {
      this.gate.flushAll();
    }
    if (this.disposed || !this.hasBeenActive || this.active.size || !this.isQuiescent()) return;

    if (!this.stopped) {
      // Universal Quiescence-Guard: prevent high-value conclusions from dying silently on the blackboard.
      if (this.tryFireQuiescenceGuard()) {
        return;
      }

      // Error-Transparency Guard: notify user if any THOUGHT_ERROR occurred after the latest surface.
      if (!this.tryEmitErrorQuiescenceNotice()) {
        // Energy-Checkpoint Guard: notify user cleanly if a multi-step task paused due to energy depletion.
        this.tryEmitEnergyExhaustedNotice();
      }
    }

    this.hasBeenActive = false;
    try {
      this.recordTrace({
        type: 'ENGINE_QUIESCENT',
        epoch: this.blackboard.getEpoch(),
        summary: `quiescent (thoughts=${this.totalThoughtsExecuted}, tools=${this.totalToolsExecuted}, dedup=${this.totalToolsDeduped}, evicted=${this.totalThoughtsEvicted}, injected=${this.totalEnergyInjected}, cap=${this.maxSessionEnergy ?? 'none'})`,
        data: {
          totalThoughtsExecuted: this.totalThoughtsExecuted,
          totalThoughtsDeduped: this.totalThoughtsDeduped,
          totalThoughtsEvicted: this.totalThoughtsEvicted,
          totalImpulsesDeduped: this.totalImpulsesDeduped,
          totalToolsExecuted: this.totalToolsExecuted,
          totalToolsDeduped: this.totalToolsDeduped,
          totalEnergyInjected: this.totalEnergyInjected,
          maxSessionEnergy: this.maxSessionEnergy,
          activeEntries: this.blackboard.getActiveEntries().length,
          stopped: this.stopped,
        },
      });
    } catch {
      // Ensure quiescence waiters are still resolved even if trace sink throws.
    }

    const waiters = this.quiescenceWaiters.splice(0, this.quiescenceWaiters.length);
    for (const resolve of waiters) {
      resolve();
    }
  }

  private recordTrace(partial: Omit<TraceEvent, 'timestamp' | 'elapsedMs'>): TraceEvent {
    const timestamp = Date.now();
    const elapsedMs = timestamp - this.startedAt;
    const event: TraceEvent = {
      timestamp,
      elapsedMs,
      ...partial,
    };

    if (this.disposed) {
      return event;
    }

    if (event.type === 'ENERGY_DROP') this.lastEnergyDropSeqByEpoch.set(event.epoch, ++this.monotonicSeq);
    this.traceEvents.push(event);

    const formatted = formatTraceLine(event);
    if (this.onLogLine) {
      try { this.onLogLine(formatted, event); } catch { /* Isolate subscribers. */ }
    } else if (!this.quiet) {
      console.log(formatted);
    }

    for (const listener of this.traceListeners) {
      try { listener(event); } catch { /* Isolate subscribers. */ }
    }

    if (this.traceFilePath) {
      fs.appendFileSync(this.traceFilePath, `${JSON.stringify(event)}\n`, 'utf8');
    }

    return event;
  }
}

function formatTraceLine(event: TraceEvent): string {
  const timeStr = `+${String(event.elapsedMs).padStart(5, '0')}ms`;
  const epochStr = `[E${event.epoch}]`;
  const color = EVENT_COLORS[event.type] ?? ANSI.reset;
  const tag = event.type.padEnd(24, ' ');
  return `${ANSI.dim}${timeStr}${ANSI.reset} ${ANSI.yellow}${epochStr}${ANSI.reset} ${color}${tag}${ANSI.reset} ${event.summary}`;
}

function normalizePrompt(text: string): string {
  return text.trim().replace(/\s+/g, ' ').toLowerCase();
}

function extractOrdinalSignature(normalized: string): string {
  const tokens = normalized.match(/(?:第[零一二三四五六七八九十百千]+[章节步轮回合阶段])|\d+/g);
  return tokens ? tokens.join('|') : '';
}

function truncate(text: string, maxLen: number): string {
  const oneLine = text.replace(/\s+/g, ' ').trim();
  if (oneLine.length <= maxLen) return oneLine;
  return `${oneLine.slice(0, maxLen - 1)}…`;
}

function excerptText(output: SurfaceOutput, maxLen: number): string {
  const clean = output.message.trim();
  const prefix = `[已向用户完整交付 ${output.id} | ${output.urgency} | 全文共 ${clean.length} 字符`;
  if (clean.length <= maxLen) return prefix + '] ' + clean;
  const headLen = Math.floor(maxLen * 0.68);
  const tailLen = Math.max(80, maxLen - headLen - 40);
  const omitted = Math.max(1, clean.length - headLen - tailLen);
  return prefix + '（用户端已收到完整无删减全文，黑板索引仅保留首尾摘要）]\n' +
    clean.slice(0, headLen) + `\n...[KERNEL_LOG_EXCERPT_OMITTED_${omitted}_CHARS]...\n` + clean.slice(-tailLen);
}
