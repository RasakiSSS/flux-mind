import fs from 'node:fs';
import { Blackboard, sanitizeAssets } from './blackboard.js';
import { bigramDiceSimilarity, SurfaceGate } from './gate.js';
import { ResonanceEngine } from './resonance.js';
import { canonicalizeArgs, ToolRegistry } from './tools.js';
import type {
  ActiveSiblingInfo,
  BlackboardEntry,
  BlackboardEntryType,
  BlackboardSerializedState,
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
  ToolEffect,
  TraceEvent,
  TraceEventType,
  ForkReason,
  ArchivedFiberInfo,
  PendingJoinInfo,
  AssetRef,
  ContentPart,
  ToolExecutionResult,
  UserInputOptions,
  FiberStreamEvent,
  LLMStreamDelta,
} from './types.js';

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
  FIBER_STEP: ANSI.blue,
  FIBER_FORK: ANSI.cyan,
  FIBER_ARCHIVE_EVICT: ANSI.yellow,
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
    assets?: AssetRef[]
  ) => string;
  onComplete: (outcome: ToolCompletionOutcome) => void;
}

export type ToolSubmitStatus =
  | { kind: 'dispatched'; pendingEntryId: string }
  | { kind: 'dedup_cache'; cacheKey: string; reusedBoardEntryId: string; ageMs: number }
  | { kind: 'dedup_inflight'; cacheKey: string; leaderDispatchId: string; pendingEntryId: string };

interface InFlightSlot {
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
        pendingEntryId: slot.pendingEntryId,
        startedAt: slot.startedAt,
        waiterCount: slot.waiters.length,
      });
    }
    return out;
  }

  cancelAll(): number {
    let cancelledWaiters = 0;
    for (const slot of this.inFlightMap.values()) {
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
          const result = await tool.execute(job.args, job.signal);
          if (typeof result === 'string') output = result;
          else { output = result.output; parts = result.parts; assets = result.assets; }
          ok = true;
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        output = `[TOOL_ERROR] ${job.toolName} failed: ${message}`;
        ok = false;
      }

      if (this.inFlightMap.get(job.cacheKey) !== slot) return;
      const durationMs = Date.now() - slot.startedAt;
      this.inFlightMap.delete(job.cacheKey);

      // Publish the shared result before resuming any waiting fiber.
      try {
        boardEntryId = hooks.onWriteResult(job, ok, output, pendingEntryId, assets);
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
            ...(i === 0
              ? { supersededPendingId: pendingEntryId }
              : { dedupMode: 'in_flight_coalesced' }),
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
  tools?: ToolRegistry;
  defaultMaxSteps?: number;
  cThink?: number;
  eMin?: number;
  maxConcurrency?: number;
  maxSliceEntries?: number;
  halfLifeMs?: number;
  maxPinnedImpulses?: number;
  defaultImpulseEnergy?: number;
  maxArchivedFibers?: number;
  maxForkContextChars?: number;
  maxAutoRelays?: number;
  maxSessionEnergy?: number;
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


interface FiberRuntimeState {
  packet: ThoughtPacket;
  messages: ChatMessage[];
  lastSeenBoardSeq: number;
  childrenIds: string[];
  stepsExecuted: number;
  remainingEnergy: number;
  startedAt: number;
  preseededFromArchive?: boolean;
  hasSurfaced?: boolean;
  silent?: boolean;
  releasingWithoutJoin?: boolean;
  advertisedOneShot?: boolean;
  pendingSelfFork?: { focusPrompt: string; role?: string; contextTags: string[]; customMaxSteps?: number; energy: number };
  keepSnapshot?: boolean;
  joinFibers?: string[];
  forkPrompt?: string;
  initialMediaParts?: ContentPart[];
  finishStream?: () => void;
}

interface ArchivedFiberRecord extends ArchivedFiberInfo {
  frozenMessages: ChatMessage[];
  lastSeenBoardSeq: number;
  packet: ThoughtPacket;
}

interface PendingJoinRecord extends PendingJoinInfo {
  packet: ThoughtPacket;
  energy: number;
}

type Args = Record<string, unknown>;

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
  syscall('spawn', 'Launch an independent child in parallel. Returns its ID.', {
    focusPrompt: string, role: string, contextTags: list, maxSteps: { type: 'integer' }, energy: numeric, silent: { type: 'boolean' },
  }, ['focusPrompt']),
  syscall('fork', 'Fork from a released fiber snapshot, or omit fromFiberId (or pass your own ID) to actively self-fork, reset steps, and release this fiber.', { fromFiberId: string, focusPrompt: string, role: string, contextTags: list, maxSteps: { type: 'integer' }, energy: numeric }, ['focusPrompt']),
  syscall('die', 'Release this fiber, optionally waiting for children through a join continuation.', { summary: string, joinFibers: list, forkPrompt: string, keepSnapshot: { type: 'boolean' } }),
];

const guardNotice = '[KERNEL_EPOCH_GUARD] 全局 Epoch 已升级（用户刚插入新指令），该过时写操作已被护栏拦截。请阅读下方增量同步的最新用户指令后重新决定下一步。';

export class FluxEngine {
  readonly blackboard: Blackboard;
  readonly gate: SurfaceGate;
  readonly toolRunner: ToolRunner;
  readonly resonance: ResonanceEngine;

  private readonly provider: LLMProvider;
  private readonly tools: ToolRegistry;
  private readonly cThink: number;
  private readonly eMin: number;
  private readonly maxConcurrency: number;
  private readonly maxSliceEntries: number;
  private readonly defaultImpulseEnergy: number;
  private readonly unlimitedEnergy: boolean;
  private maxSessionEnergy: number;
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
  private runGeneration = 0;
  private stopped = false;
  private readonly stoppedEpochs = new Set<number>();
  private readonly defaultMaxSteps: number;
  private readonly implicitGraceMode: boolean;
  private readonly maxArchivedFibers: number;
  private readonly maxForkContextChars: number;
  private readonly maxAutoRelays: number;
  private readonly releasedPool = new Map<string, ArchivedFiberRecord>();
  private readonly pendingJoins = new Map<string, PendingJoinRecord>();
  private readonly fiberSuccessors = new Map<string, string[]>();
  private lastSurfacedFiberId: string | null = null;
  private relayDepth = 0;
  private readonly queue: FiberRuntimeState[] = [];
  private readonly active = new Map<string, FiberRuntimeState>();
  private readonly recentFocusByEpoch = new Map<
    number,
    Array<{ thoughtId: string; normalized: string; raw: string }>
  >();
  private readonly entryWriteSeq = new Map<string, number>();
  private readonly dieSummaryEntryIds = new Set<string>();
  private readonly surfacedThoughtsByEpoch = new Map<number, Set<string>>();
  private readonly lastFinalSurfaceThoughtByEpoch = new Map<number, string>();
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

  constructor(options: FluxEngineOptions) {
    this.provider = options.provider;
    this.tools = options.tools ?? new ToolRegistry();
    this.defaultMaxSteps = Math.max(1, Math.floor(numberOr(options.defaultMaxSteps, 2)));
    this.implicitGraceMode = options.defaultMaxSteps === undefined;
    this.maxArchivedFibers = Math.max(0, Math.floor(numberOr(options.maxArchivedFibers, 16)));
    this.maxForkContextChars = Math.max(1000, Math.floor(numberOr(options.maxForkContextChars, 48000)));
    this.maxAutoRelays = Math.max(0, Math.floor(numberOr(options.maxAutoRelays, 16)));
    this.cThink = options.cThink ?? 10;
    this.eMin = options.eMin ?? 10;
    this.maxConcurrency = Math.max(1, Math.floor(numberOr(options.maxConcurrency, 4)));
    this.maxSliceEntries = options.maxSliceEntries ?? 12;
    this.defaultImpulseEnergy = options.defaultImpulseEnergy ?? 60;
    this.unlimitedEnergy = options.unlimitedEnergy === true;
    this.maxSessionEnergy = Math.max(this.eMin, options.maxSessionEnergy ?? 500);
    this.autoReplenishOnIdle = options.autoReplenishOnIdle === true;
    this.maxReplenishedSessionEnergy = Math.max(
      this.maxSessionEnergy,
      options.maxReplenishedSessionEnergy ?? 5000
    );
    this.thoughtDedupThreshold = options.thoughtDedupThreshold ?? 0.85;
    this.enableQuiescenceGuard = options.enableQuiescenceGuard === true;
    this.quiescenceGuardEnergy = Math.max(this.cThink, options.quiescenceGuardEnergy ?? 20);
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
      maxPinnedImpulses: options.maxPinnedImpulses ?? 5,
    });
    this.gate = new SurfaceGate({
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
      this.entryWriteSeq.set(entry.id, this.monotonicSeq);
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

  exportBlackboard(): BlackboardSerializedState {
    return this.blackboard.exportState();
  }

  importBlackboard(state: BlackboardSerializedState): void {
    if (this.disposed) throw new Error('Cannot import blackboard into disposed FluxEngine.');
    this.blackboard.importState(state);
    this.entryWriteSeq.clear();
    let latestRoot: BlackboardEntry | undefined;
    let activeRoot: BlackboardEntry | undefined;
    for (const entry of this.blackboard.getAllEntries()) {
      this.monotonicSeq += 1;
      this.entryWriteSeq.set(entry.id, this.monotonicSeq);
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
    const cancelledJoins = this.pendingJoins.size;
    this.pendingJoins.clear();
    if (abortedThoughts === 0 && droppedQueued === 0 && cancelledTools === 0 && cancelledJoins === 0) {
      return { stopped: false, epoch, abortedThoughts: 0, droppedQueued: 0, cancelledTools: 0 };
    }

    this.runGeneration += 1;
    this.stopped = true;
    this.stoppedEpochs.add(epoch);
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

  getEnergyLedger(): EngineEnergyLedger {
    return {
      unlimitedEnergy: this.unlimitedEnergy,
      cThink: this.cThink,
      eMin: this.eMin,
      maxSessionEnergy: this.maxSessionEnergy,
      totalEnergyInjected: this.totalEnergyInjected,
      remainingSessionBudget: Math.max(0, this.maxSessionEnergy - this.totalEnergyInjected),
      resonanceEnergyPool: this.resonanceEnergyPool,
      resonanceEnergyUsed: this.resonanceEnergyUsed,
    };
  }

  getStatus() {
    return {
      epoch: this.blackboard.getEpoch(),
      archivedFibers: this.releasedPool.size,
      pendingJoins: this.pendingJoins.size,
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
      archivedFibers: Array.from(this.releasedPool.values(), ({ frozenMessages: _messages, packet: _packet, lastSeenBoardSeq: _seq, ...info }) => ({ ...info })),
      pendingJoins: Array.from(this.pendingJoins.values(), ({ packet: _packet, energy: _energy, ...info }) => ({ ...info })),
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
    return this.queue.length === 0 && this.activeThoughts === 0 && this.activeTools === 0 && this.pendingJoins.size === 0;
  }

  startIntent(prompt: string, initialEnergyOrOptions: number | UserInputOptions = 100): string {
    if (this.disposed) return '';
    const options = typeof initialEnergyOrOptions === 'number' ? {} : initialEnergyOrOptions;
    const initialEnergy = typeof initialEnergyOrOptions === 'number' ? initialEnergyOrOptions : (options.energy ?? 100);
    const extracted = this.extractMediaAndAssets(options.parts, options.assets);
    const cleanPrompt = [prompt.trim(), ...extracted.textParts].filter(Boolean).join('\n') ||
      (extracted.mediaParts.length ? '[用户发送了多模态附件]' : '');
    const requestedEnergyForTrace =
      this.unlimitedEnergy && !Number.isFinite(initialEnergy) ? 100 : initialEnergy;
    this.stopped = false;
    this.stoppedEpochs.delete(this.blackboard.getEpoch());
    this.relayDepth = 0;
    const rootIntentId = `intent_${Date.now().toString(36)}`;
    this.currentRootIntentId = rootIntentId;
    this.hasBeenActive = true;

    const epoch = this.blackboard.getEpoch();
    const rootEntry = this.blackboard.write({
      id: rootIntentId,
      epoch,
      type: 'root_intent',
      content: cleanPrompt,
      tags: ['root_intent'],
      salience: 1.0,
      createdBy: 'user',
      assets: extracted.assets,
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
      return rootIntentId;
    }

    const grantedEnergy = this.unlimitedEnergy
      ? 100
      : this.allocateSessionEnergy(initialEnergy, 'root_intent', { rootIntentId });
    if (!this.unlimitedEnergy && grantedEnergy < this.eMin) {
      return rootIntentId;
    }

    const packet = this.createThoughtPacket({
      parentId: null,
      role: 'coordinator',
      rootIntentId,
      enqueuedEpoch: epoch,
      baseEpoch: epoch,
      energy: grantedEnergy,
      focusPrompt: cleanPrompt,
      contextTags: ['root_intent'],
    });

    this.registerFocusFingerprint(epoch, packet.id, packet.focusPrompt);
    this.enqueue(packet, extracted.mediaParts);
    this.recordTrace({
      type: 'THOUGHT_SPAWN',
      epoch,
      thoughtId: packet.id,
      parentId: null,
      energy: packet.energy,
      summary: `${packet.id} <- root (E=${packet.energy}, baseEpoch=${packet.baseEpoch}) "${truncate(packet.focusPrompt, 54)}"`,
      data: {
        childId: packet.id,
        parentId: null,
        baseEpoch: packet.baseEpoch,
        inheritedFromStaleParent: false,
        requestedEnergy: requestedEnergyForTrace,
        allocatedEnergy: packet.energy,
        scaled: false,
        focusPrompt: packet.focusPrompt,
      },
    });

    this.pump();
    return rootIntentId;
  }

  injectUserInput(text: string, energyOrOptions: number | UserInputOptions = this.defaultImpulseEnergy): InjectUserInputResult {
    if (this.disposed) {
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }
    const options = typeof energyOrOptions === 'number' ? {} : energyOrOptions;
    const energy = typeof energyOrOptions === 'number' ? energyOrOptions : (options.energy ?? this.defaultImpulseEnergy);
    const extracted = this.extractMediaAndAssets(options.parts, options.assets);
    const cleanText = [text.trim(), ...extracted.textParts].filter(Boolean).join('\n') ||
      (extracted.mediaParts.length ? '[用户追加了多模态附件]' : '');
    const requestedEnergyForTrace = this.unlimitedEnergy && energy === this.defaultImpulseEnergy ? 100 : energy;
    if (!cleanText && !extracted.mediaParts.length) {
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }

    if (!this.currentRootIntentId) {
      this.startIntent(cleanText, { energy: Math.max(energy, 100), parts: options.parts, assets: options.assets });
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }

    const wasQuiescent = this.isQuiescent();
    const isIdleFollowUp = wasQuiescent && this.autoReplenishOnIdle;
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

    if (!this.unlimitedEnergy && isIdleFollowUp && energy >= this.eMin) {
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
      return { epoch: newEpoch, deduplicated: false };
    }

    if (!this.unlimitedEnergy && grantedEnergy < this.eMin) {
      // Session budget capped: blackboard already updated, refuse extra steering thought spawn.
      return { epoch: newEpoch, deduplicated: false };
    }

    const focusPrompt = cleanText;
    this.relayDepth = 0;
    const archived = wasQuiescent
      ? (this.lastSurfacedFiberId ? this.releasedPool.get(this.lastSurfacedFiberId) : undefined) ?? [...this.releasedPool.values()].at(-1)
      : undefined;
    const packet = this.createThoughtPacket({ role: wasQuiescent ? 'coordinator' : 'steering', parentId: null,
      rootIntentId: this.currentRootIntentId, enqueuedEpoch: newEpoch, baseEpoch: newEpoch, energy: grantedEnergy,
      focusPrompt, contextTags: wasQuiescent ? ['user_impulse', 'continuation'] : ['user_impulse', 'steering'],
      ...(archived ? { forkedFromId: archived.id, forkReason: 'user_continuation' as ForkReason } : {}) });
    packet.maxSteps = wasQuiescent ? this.defaultMaxSteps : Math.min(2, this.defaultMaxSteps);
    const compacted = !!archived && archived.contextChars > this.maxForkContextChars;
    packet.compacted = compacted;
    const state: FiberRuntimeState = { packet, messages: archived && !compacted ? structuredClone(archived.frozenMessages) : [],
      lastSeenBoardSeq: archived && !compacted ? archived.lastSeenBoardSeq : 0,
      preseededFromArchive: !!archived && !compacted, childrenIds: [], stepsExecuted: 0,
      remainingEnergy: grantedEnergy, startedAt: 0, keepSnapshot: wasQuiescent,
      advertisedOneShot: this.implicitGraceMode && packet.maxSteps === 2,
      ...(extracted.mediaParts.length ? { initialMediaParts: structuredClone(extracted.mediaParts) } : {}) };
    this.queue.push(state);
    this.recordTrace({
      type: 'THOUGHT_SPAWN',
      epoch: newEpoch,
      thoughtId: packet.id,
      parentId: null,
      energy: packet.energy,
      summary: `${packet.id} <- user_impulse (E=${packet.energy}, baseEpoch=${newEpoch})`,
      data: {
        childId: packet.id,
        parentId: null,
        baseEpoch: packet.baseEpoch,
        inheritedFromStaleParent: false,
        requestedEnergy: energy,
        allocatedEnergy: packet.energy,
        scaled: grantedEnergy < energy,
        focusPrompt: packet.focusPrompt,
      },
    });
    if (wasQuiescent && archived) this.recordTrace({ type: 'FIBER_FORK', epoch: newEpoch, thoughtId: packet.id,
      summary: `${packet.id} continued from ${archived.id}`, data: { childId: packet.id,
        forkedFromId: archived.id, forkReason: 'user_continuation', inheritedMessages: state.messages.length, compacted } });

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
    source: 'root_intent' | 'user_impulse' | 'resonance' | 'review',
    meta: Record<string, unknown> = {}
  ): number {
    if (this.unlimitedEnergy) return 100;
    const cleanRequested = Math.floor(requested);
    if (!Number.isFinite(cleanRequested) || cleanRequested <= 0) return 0;

    const remaining = Math.max(0, this.maxSessionEnergy - this.totalEnergyInjected);

    if (remaining < this.eMin) {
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
      role: 'resonance',
      parentId: `resonance:${rule.id}`,
      rootIntentId: this.currentRootIntentId,
      enqueuedEpoch: epoch,
      baseEpoch: epoch,
      energy: sessionGrant,
      focusPrompt: rule.focusPrompt,
      contextTags: Array.from(new Set(['resonance', ...rule.contextTags])),
    });

    this.enqueue(resonancePacket);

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

  private registerFocusFingerprint(epoch: number, thoughtId: string, focusPrompt: string): void {
    const normalized = normalizePrompt(focusPrompt);
    if (!normalized) return;
    const list = this.recentFocusByEpoch.get(epoch) ?? [];
    list.push({ thoughtId, normalized, raw: focusPrompt });
    if (list.length > 64) {
      list.shift();
    }
    this.recentFocusByEpoch.set(epoch, list);
  }

  private findDuplicateFocus(
    epoch: number,
    focusPrompt: string
  ): { thoughtId: string; raw: string; similarity: number } | null {
    const normalized = normalizePrompt(focusPrompt);
    if (!normalized) return null;
    const list = this.recentFocusByEpoch.get(epoch);
    if (!list || list.length === 0) return null;

    const candidateOrdSig = extractOrdinalSignature(normalized);

    for (const prev of list) {
      // Distinct step/chapter/line-range numbers (e.g. "第 2 步" vs "第 3 步", "lines 100-200" vs "201-300")
      // are sequential progression, never duplicate forks.
      if (candidateOrdSig !== extractOrdinalSignature(prev.normalized)) {
        continue;
      }
      const similarity = bigramDiceSimilarity(normalized, prev.normalized);
      if (similarity >= this.thoughtDedupThreshold) {
        return { thoughtId: prev.thoughtId, raw: prev.raw, similarity };
      }
    }
    return null;
  }

  private createThoughtPacket(input: Omit<ThoughtPacket, 'id' | 'status' | 'step' | 'observedEpoch' | 'maxSteps'>): ThoughtPacket {
    return {
      id: 'T' + ++this.thoughtSeq, status: 'queued', step: 1, maxSteps: this.defaultMaxSteps,
      observedEpoch: input.baseEpoch, ...input,
      ...(this.unlimitedEnergy ? { energy: 100, unlimitedEnergy: true } : {}),
    };
  }

  private enqueue(packet: ThoughtPacket, initialMediaParts?: ContentPart[]): FiberRuntimeState {
    this.hasBeenActive = true;
    const state: FiberRuntimeState = {
      packet, messages: [], lastSeenBoardSeq: 0, childrenIds: [],
      stepsExecuted: 0, remainingEnergy: packet.energy, startedAt: 0,
      keepSnapshot: true,
      advertisedOneShot: this.implicitGraceMode && packet.maxSteps === 2,
      ...(initialMediaParts?.length ? { initialMediaParts: structuredClone(initialMediaParts) } : {}),
    };
    this.queue.push(state);
    return state;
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
      const asset = part.type === 'asset_ref' ? part.asset : {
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

  private measureContextChars(messages: readonly ChatMessage[]): number {
    return messages.reduce((sum, message) => {
      const contentChars = typeof message.content === 'string'
        ? message.content.length
        : message.content.reduce((partSum, part) => partSum + (part.type === 'text' ? part.text.length : 3200), 0);
      return sum + contentChars + ('toolCalls' in message && message.toolCalls ? JSON.stringify(message.toolCalls).length : 0);
    }, 0);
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
      if (!f.stepsExecuted && epochLag >= this.maxQueueEpochLag) {
        p.status = 'evicted';
        this.totalThoughtsEvicted++;
        this.trace(p, 'THOUGHT_EVICTED_STALE', 'evicted before start', { epochLag });
        this.notifyCompleted(p.id);
        continue;
      }
      this.active.set(p.id, f);
      this.activeThoughts++;
      p.status = 'running';
      void this.runStep(f, this.runGeneration);
    }
    if (!this.queue.length && !this.activeThoughts && !this.activeTools && this.pendingJoins.size) {
      const joins = [...this.pendingJoins.values()]; this.pendingJoins.clear();
      for (const join of joins) this.triggerJoinFork(join);
    }
    this.checkQuiescence();
  }

  private initialize(f: FiberRuntimeState): void {
    const p = f.packet;
    this.totalThoughtsExecuted++;
    f.startedAt = Date.now();
    if (f.preseededFromArchive && f.messages.length) {
      const entries = this.blackboard.getEntriesSince(f.lastSeenBoardSeq).map(item => item.entry)
        .filter(e => e.createdBy !== p.id && e.type !== 'pending_tool');
      f.lastSeenBoardSeq = this.blackboard.getLatestWriteSeq();
      p.observedEpoch = p.baseEpoch = this.blackboard.getEpoch();
      p.activeSiblings = Array.from(this.active.values()).filter(x => x !== f).map(x => ({ id: x.packet.id,
        role: x.packet.role, status: x.packet.status as 'running' | 'waiting_tool', step: x.packet.step,
        maxSteps: x.packet.maxSteps, baseEpoch: x.packet.baseEpoch, energy: x.packet.energy,
        focusPrompt: x.packet.focusPrompt, runningMs: Date.now() - x.startedAt }));
      const envelopeJson = JSON.stringify({ thoughtId: p.id, forkedFromId: p.forkedFromId,
        forkReason: p.forkReason, focusPrompt: p.focusPrompt, observedEpoch: p.observedEpoch, step: 1,
        maxSteps: f.advertisedOneShot ? 1 : p.maxSteps, energyMode: this.unlimitedEnergy ? 'unlimited' : 'finite',
        activeSiblings: p.activeSiblings, boardDelta: entries });
      f.messages.push({ role: 'user', content: f.initialMediaParts?.length
        ? [{ type: 'text', text: envelopeJson }, ...structuredClone(f.initialMediaParts)] : envelopeJson });
      f.initialMediaParts = undefined;
      this.trace(p, 'THOUGHT_START', p.focusPrompt, { ...p });
      return;
    }
    p.observedEpoch = p.baseEpoch = this.blackboard.getEpoch();
    const siblings: ActiveSiblingInfo[] = [];
    for (const other of this.active.values()) {
      const { id, role, status, baseEpoch, step, maxSteps, energy, focusPrompt } = other.packet;
      if (other !== f && (status === 'running' || status === 'waiting_tool')) {
        siblings.push({ id, role, status, baseEpoch, step, maxSteps, energy, focusPrompt,
          runningMs: f.startedAt - other.startedAt });
      }
    }
    p.activeSiblings = siblings;
    const blackboard = this.blackboard.getSlice(p.rootIntentId, p.contextTags, this.maxSliceEntries,
      { pinnedEntryIds: p.pinnedEntryIds });
    f.lastSeenBoardSeq = this.blackboard.getLatestWriteSeq();
    const envelopeJson = JSON.stringify({
      thoughtId: p.id, ...p, maxSteps: f.advertisedOneShot ? 1 : p.maxSteps, energyMode: this.unlimitedEnergy ? 'unlimited' : 'finite',
      cThink: this.unlimitedEnergy ? 0 : this.cThink, eMin: this.eMin, blackboard,
    });
    f.messages.push({ role: 'user', content: f.initialMediaParts?.length
      ? [{ type: 'text', text: envelopeJson }, ...structuredClone(f.initialMediaParts)] : envelopeJson });
    f.initialMediaParts = undefined;
    this.trace(p, 'THOUGHT_START', p.focusPrompt, { ...p });
  }

  // Sample on dispatch so writes made while queued are visible to this inference.
  private appendBoardDeltaIfAny(f: FiberRuntimeState): number {
    const p = f.packet;
    const epoch = this.blackboard.getEpoch();
    const entries = this.blackboard.getEntriesSince(f.lastSeenBoardSeq)
      .map(item => item.entry).filter(e => e.createdBy !== p.id && e.type !== 'pending_tool');
    f.lastSeenBoardSeq = this.blackboard.getLatestWriteSeq();
    const finalStep = p.step === p.maxSteps;
    if (entries.length || epoch > p.observedEpoch || finalStep) {
      f.messages.push({ role: 'user', content: JSON.stringify({
        observedEpoch: epoch, step: p.step, maxSteps: p.maxSteps, boardDelta: entries,
        warning: finalStep ? 'Final fallback step: deliver findings and die now, or actively call fork({ focusPrompt }) to reset steps and continue (or spawn + die to hand off cleanly); otherwise this fiber releases after this step.' : undefined,
      }) });
      p.baseEpoch = p.observedEpoch = epoch;
    }
    return entries.length;
  }

  private canFiberSurface(f: FiberRuntimeState): boolean {
    return !this.isSupervisedBackgroundWorker(f);
  }

  private isSupervisedBackgroundWorker(f: FiberRuntimeState): boolean {
    const parentId = f.packet.parentId;
    if (parentId === null || parentId === 'resonance:quiescence_synthesis') return false;
    if (f.silent === true) return true;
    for (const join of this.pendingJoins.values()) if (join.remainingFibers.includes(f.packet.id)) return true;
    const parent = this.active.get(parentId) ?? this.queue.find(q => q.packet.id === parentId);
    return !!parent && parent.releasingWithoutJoin !== true;
  }

  private async runStep(f: FiberRuntimeState, generation: number): Promise<void> {
    const p = f.packet;
    const current = () => generation === this.runGeneration && !this.disposed;
    try {
      if (p.step === 1) this.initialize(f);
      else {
        const deltaEntriesInjected = this.appendBoardDeltaIfAny(f);
        this.trace(p, 'FIBER_STEP', 'step ' + p.step, {
          step: p.step, maxSteps: p.maxSteps, observedEpoch: p.observedEpoch, deltaEntriesInjected,
        });
      }
      if (!current()) return;
      f.stepsExecuted++;
      const thinkCost = this.unlimitedEnergy ? 0 : this.cThink;
      f.remainingEnergy = Math.max(0, f.remainingEnergy - thinkCost);
      const previews = new Map<string | number, { buffer: string; sent: number }>();
      const meta = { thoughtId: p.id, parentId: p.parentId, role: p.role, epoch: p.observedEpoch, step: p.step };
      const finishStream = () => {
        if (f.finishStream !== finishStream) return;
        f.finishStream = undefined;
        this.emitStream({ ...meta, kind: 'done', delta: '' });
      };
      f.finishStream = finishStream;
      const speaker = this.canFiberSurface(f);
      const available = speaker ? syscalls : syscalls.filter(t => t.name !== 'surface');
      const { content, toolCalls, reasoning, providerState } = await this.provider.inferStep({
        packet: structuredClone(p), step: p.step, maxSteps: p.maxSteps, messages: structuredClone(f.messages),
        tools: structuredClone([...available, ...this.tools.listDescriptors().filter(t => !syscalls.some(s => s.name === t.name))]),
        onDelta: (delta: LLMStreamDelta) => {
          if (!speaker && delta.kind !== 'reasoning') return;
          if (!current() || f.finishStream !== finishStream) return;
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
      }, this.runAbortController.signal);
      if (!current()) return;
      f.messages.push({ role: 'assistant', content, ...(reasoning ? { reasoning } : {}), ...(toolCalls.length ? { toolCalls } : {}), ...(providerState ? { providerState } : {}) });
      let die = !toolCalls.length;
      let wrote = false;
      let blocked = false;
      let surfacedAnyPass = false;
      let surfacedFinalPass = false;
      let spawnedOrForkedThisStep = false;
      const spawnedThisStepIds: string[] = [];
      const synthesis = p.parentId === 'resonance:quiescence_synthesis';
      if (die && content.trim()) {
        if (speaker) this.surface(p, { message: content.trim(), urgency: 'final', reasoning });
        else this.writeBoard(p, { entryType: 'fact', content, tags: p.contextTags });
      }

      const external: number[] = [];
      const results = toolCalls.map(({ name, args }, index) => {
        if (!current()) return '';
        switch (name) {
          case 'write_board': {
            const result = this.writeBoard(p, args, !this.isSupervisedBackgroundWorker(f));
            wrote ||= result.startsWith('Wrote ');
            return result;
          }
          case 'surface': {
            if (!speaker) {
              const message = str(args.message);
              if (message) {
                const tags = strings(args.tags);
                this.writeBoard(p, { entryType: 'fact', content: message, tags: tags.length ? tags : p.contextTags,
                  assets: Array.isArray(args.assets) ? args.assets as AssetRef[] : undefined });
                wrote = true;
              }
              return '[WORKER_SURFACE_REDIRECTED] Child worker fibers cannot message the user directly; content was saved to Blackboard as a fact for the mainline coordinator to synthesize.';
            }
            const result = this.surface(p, { ...args, reasoning });
            if (result.startsWith('Surfaced ')) {
              f.hasSurfaced = true;
              surfacedAnyPass = true;
              surfacedFinalPass ||= result.endsWith('(final)');
            }
            return result;
          }
          case 'spawn':
          case 'fork':
            spawnedOrForkedThisStep = true;
            if (name === 'spawn') {
              const before = f.childrenIds.length;
              const result = this.spawn(f, args);
              if (f.childrenIds.length > before) spawnedThisStepIds.push(...f.childrenIds.slice(before));
              return result;
            }
            return this.fork(f, args);
          case 'die':
            die = true;
            f.keepSnapshot = args.keepSnapshot !== false;
            f.joinFibers = p.role === 'steering' || blocked ? [] : strings(args.joinFibers).filter(id => id !== p.id);
            f.forkPrompt = str(args.forkPrompt);
            f.releasingWithoutJoin = f.joinFibers.length === 0;
            if (f.joinFibers.length) f.keepSnapshot = true;
            if (!wrote && str(args.summary)) {
              this.writeBoard(p, { entryType: 'conclusion', content: args.summary, tags: p.contextTags }, !this.isSupervisedBackgroundWorker(f), true);
              wrote = true;
            }
            return 'Finish requested';
          default:
            external.push(index);
            return '';
        }
      });
      const collectedMediaParts: ContentPart[] = [];
      if (!current()) return;
      const pending: Promise<void>[] = [];
      for (const i of external) {
        if (!current()) return;
        const call = toolCalls[i]!;
        if (this.tools.get(call.name)?.effect === 'write' && p.observedEpoch < this.blackboard.getEpoch()) {
          blocked = true;
          results[i] = guardNotice;
          this.trace(p, 'TOOL_BLOCKED_STALE_WRITE', call.name, {
            toolName: call.name, observedEpoch: p.observedEpoch, currentEpoch: this.blackboard.getEpoch(),
          });
          continue;
        }
        if (!pending.length) {
          p.status = 'waiting_tool';
          this.activeThoughts--;
        }
        this.activeTools++;
        pending.push(this.submitTool(p, call).then(result => {
          if (current()) {
            results[i] = result.output;
            if (result.parts?.length) collectedMediaParts.push(...result.parts);
            this.activeTools--;
          }
        }));
      }
      if (!current()) return;
      finishStream();
      if (!current()) return;
      if (pending.length) {
        queueMicrotask(() => this.pump());
        await Promise.all(pending);
        if (!current()) return;
      }
      if (!current()) return;
      toolCalls.forEach(({ id, name }, i) => {
        f.messages.push({ role: 'tool', toolCallId: id, name, content: results[i]! });
      });
      if (collectedMediaParts.length) f.messages.push({ role: 'user', content: [
        { type: 'text', text: '[Tool Media Attachment]' }, ...structuredClone(collectedMediaParts),
      ] });
      if (blocked) {
        die = false;
        f.joinFibers = undefined;
        f.forkPrompt = undefined;
        if (p.step >= p.maxSteps) {
          // A last-step guard still needs a reviewer, even if this step spent
          // the original grant. Charge any new grant to the session budget.
          if (!this.unlimitedEnergy && f.remainingEnergy < this.eMin) {
            f.remainingEnergy += this.allocateSessionEnergy(Math.max(this.eMin, this.cThink), 'review');
          }
          this.spawn(f, { role: 'review', focusPrompt: guardNotice + ' Review ' + p.id + ' ' + p.focusPrompt,
            energy: f.remainingEnergy, contextTags: ['user_impulse'] });
        }
      }
      if (synthesis) {
        die = true;
        f.keepSnapshot = false;
        f.joinFibers = [];
      } else if (surfacedAnyPass && !blocked && !external.length && !spawnedOrForkedThisStep) {
        const hasAliveChildren = f.childrenIds.some(id =>
          this.active.has(id) || this.queue.some(q => q.packet.id === id) || this.pendingJoins.has(id));
        if (p.role === 'steering') {
          die = true;
          f.keepSnapshot = false;
        } else if (surfacedFinalPass && !hasAliveChildren) die = true;
      }
      if (!die && p.step < p.maxSteps && !this.unlimitedEnergy && f.remainingEnergy < this.cThink) {
        this.lastEnergyDropSeqByEpoch.set(this.blackboard.getEpoch(), ++this.monotonicSeq);
        this.trace(p, 'ENERGY_DROP', 'cannot afford next step', { remainingEnergy: f.remainingEnergy, thinkCost });
        die = true;
      }
      if (!current()) return;
      this.release(f);
      if (blocked) f.pendingSelfFork = undefined;
      if (die && !f.joinFibers?.length && spawnedThisStepIds.length) {
        this.fiberSuccessors.set(p.id, [...spawnedThisStepIds]);
        for (const join of this.pendingJoins.values()) {
          const index = join.remainingFibers.indexOf(p.id);
          if (index >= 0) join.remainingFibers.splice(index, 1, ...spawnedThisStepIds);
        }
      }
      if (f.pendingSelfFork && !this.stopped) this.completeSelfFork(f);
      else if (die || p.step >= p.maxSteps) this.finish(f);
      else this.resume(f);
    } catch (error) {
      if (!current()) return;
      this.totalThoughtErrors++;
      f.finishStream?.();
      if (!current()) return;
      const message = error instanceof Error ? error.message : String(error);
      this.trace(p, 'THOUGHT_ERROR', message, { error: message });
      this.recordThoughtErrorToBoard(p, p.observedEpoch, message);
      this.release(f);
      this.finish(f);
    } finally {
      if (current()) this.pump();
    }
  }

  private release(f: FiberRuntimeState): void {
    if (this.active.delete(f.packet.id) && f.packet.status === 'running') this.activeThoughts--;
  }

  private finish(f: FiberRuntimeState): void {
    const p = f.packet;
    p.status = 'dead';
    const cleared = f.messages.length;
    const frozen = f.keepSnapshot === false || this.maxArchivedFibers === 0 || p.role === 'steering' || this.stopped
      ? [] : structuredClone(f.messages);
    const contextChars = frozen.length ? this.measureContextChars(frozen) : 0;
    const archived = frozen.length > 0;
    const activePendingJoin = this.pendingJoins.get(p.id);
    if (archived) {
      if (f.hasSurfaced) this.lastSurfacedFiberId = p.id;
      const record: ArchivedFiberRecord = { id: p.id, role: p.role, parentId: p.parentId, forkedFromId: p.forkedFromId,
        isMainline: p.id === this.lastSurfacedFiberId || (this.lastSurfacedFiberId === null && p.parentId === null),
        epoch: p.observedEpoch, stepsExecuted: f.stepsExecuted, messageCount: frozen.length, contextChars,
        releasedAt: Date.now(), frozenMessages: frozen,
        lastSeenBoardSeq: f.lastSeenBoardSeq, packet: structuredClone(p) };
      this.releasedPool.delete(p.id); this.releasedPool.set(p.id, record);
      while (this.releasedPool.size > this.maxArchivedFibers) {
        const pinned = new Set([...this.pendingJoins.values()].map(join => join.sourceFiberId));
        if (f.joinFibers?.length) pinned.add(p.id);
        const first = [...this.releasedPool.keys()].find(id => !pinned.has(id)) ?? this.releasedPool.keys().next().value as string;
        const old = this.releasedPool.get(first)!; old.frozenMessages.length = 0; this.releasedPool.delete(first);
        if (this.lastSurfacedFiberId === first) this.lastSurfacedFiberId = null;
        this.recordTrace({ type: 'FIBER_ARCHIVE_EVICT', epoch: this.blackboard.getEpoch(), thoughtId: first,
          summary: `evicted ${first} from released archive`, data: { evictedFiberId: first, reason: 'lru_capacity', maxArchivedFibers: this.maxArchivedFibers } });
      }
    }
    if (f.joinFibers?.length && p.role !== 'steering' && !this.stopped) {
      const joinFibers = [...new Set(f.joinFibers)];
      let reservedEnergy = this.unlimitedEnergy ? 100 : f.remainingEnergy;
      if (!this.unlimitedEnergy && reservedEnergy < this.eMin) {
        reservedEnergy += this.allocateSessionEnergy(Math.max(this.eMin, this.cThink) - reservedEnergy, 'review', { joinFrom: p.id });
      }
      if (!this.unlimitedEnergy && reservedEnergy < this.eMin) {
        this.lastEnergyDropSeqByEpoch.set(this.blackboard.getEpoch(), ++this.monotonicSeq);
        this.trace(p, 'ENERGY_DROP', 'insufficient energy for join continuation', { remainingEnergy: reservedEnergy, eMin: this.eMin });
        f.joinFibers = undefined;
      } else {
      const pending: PendingJoinRecord = { sourceFiberId: p.id, joinFibers, remainingFibers: [...joinFibers],
        forkPrompt: f.forkPrompt, reservedEnergy,
        enqueuedEpoch: this.blackboard.getEpoch(), packet: structuredClone(p), energy: reservedEnergy,
        };
      f.remainingEnergy = 0;
      const trackedTargets = [...new Set(joinFibers.flatMap(id => this.resolveFiberSuccessors(id)))];
      const alive = trackedTargets.filter(id => this.active.has(id) || this.queue.some(q => q.packet.id === id) || this.pendingJoins.has(id));
      if (alive.length) { pending.remainingFibers = alive; this.pendingJoins.set(p.id, pending); }
      else this.triggerJoinFork(pending);
      }
    }
    f.messages.length = 0;
    this.lastThoughtDieRemEnergyByEpoch.set(p.observedEpoch, f.remainingEnergy);
    this.trace(p, 'THOUGHT_DIE', 'finished after ' + p.step + ' steps', {
      stepsExecuted: f.stepsExecuted, scratchpadClearedMessages: cleared, remainingEnergy: f.remainingEnergy,
      archived, contextChars, joinFibers: activePendingJoin ? activePendingJoin.joinFibers : (f.joinFibers ?? []),
      keepSnapshot: f.keepSnapshot !== false,
      thinkCost: this.unlimitedEnergy ? 0 : this.cThink, childrenIds: f.childrenIds,
    });
    this.notifyCompleted(p.id);
  }

  private completeSelfFork(f: FiberRuntimeState): void {
    const sf = f.pendingSelfFork;
    if (!sf) return;
    f.pendingSelfFork = undefined;
    const p = f.packet;
    const childPacket = this.createThoughtPacket({ role: sf.role, parentId: p.parentId, rootIntentId: p.rootIntentId,
      enqueuedEpoch: this.blackboard.getEpoch(), baseEpoch: this.blackboard.getEpoch(), energy: sf.energy,
      focusPrompt: sf.focusPrompt, contextTags: sf.contextTags, forkedFromId: p.id, forkReason: 'self_fork',
      relayDepth: (p.relayDepth ?? 0) + 1 });
    childPacket.maxSteps = sf.customMaxSteps ?? p.maxSteps;
    for (const join of this.pendingJoins.values()) {
      const index = join.remainingFibers.indexOf(p.id);
      if (index >= 0) join.remainingFibers.splice(index, 1, childPacket.id);
    }
    this.fiberSuccessors.set(p.id, [childPacket.id]);
    this.finish(f);
    const archived = this.releasedPool.get(p.id);
    const compacted = !archived || archived.contextChars > this.maxForkContextChars;
    childPacket.compacted = compacted;
    const child: FiberRuntimeState = { packet: childPacket,
      messages: archived && !compacted ? structuredClone(archived.frozenMessages) : [],
      lastSeenBoardSeq: archived && !compacted ? archived.lastSeenBoardSeq : 0,
      preseededFromArchive: !!archived && !compacted, childrenIds: [], stepsExecuted: 0,
      remainingEnergy: sf.energy, startedAt: 0, keepSnapshot: true, silent: f.silent };
    this.queue.push(child);
    this.trace(childPacket, 'THOUGHT_SPAWN', 'self-fork continuation from ' + p.id, { childId: childPacket.id, forkedFromId: p.id });
    this.trace(childPacket, 'FIBER_FORK', 'self-fork continuation from ' + p.id, { childId: childPacket.id,
      forkedFromId: p.id, forkReason: 'self_fork', inheritedMessages: child.messages.length, compacted });
  }

  private resume(f: FiberRuntimeState): void {
    f.packet.step++;
    f.packet.energy = f.remainingEnergy;
    f.packet.status = 'queued';
    this.queue.push(f);
  }

  private resolveFiberSuccessors(id: string, seen = new Set<string>()): string[] {
    if (seen.has(id)) return [];
    seen.add(id);
    const next = this.fiberSuccessors.get(id);
    return next?.length ? next.flatMap(target => this.resolveFiberSuccessors(target, seen)) : [id];
  }

  private notifyCompleted(id?: string): void {
    for (const [key, pending] of this.pendingJoins) {
      pending.remainingFibers = pending.remainingFibers.filter(target => target !== id &&
        (this.active.has(target) || this.queue.some(q => q.packet.id === target) || this.pendingJoins.has(target) ||
          [...this.fiberSuccessors.values()].some(successors => successors.includes(target))));
      if (pending.remainingFibers.length === 0) {
        this.pendingJoins.delete(key);
        this.triggerJoinFork(pending);
      }
    }
  }

  private triggerJoinFork(join: PendingJoinRecord): void {
    const archived = this.releasedPool.get(join.sourceFiberId);
    const compacted = !archived || archived.contextChars > this.maxForkContextChars;
    const prompt = join.forkPrompt || `Continue the released parent task after children ${join.joinFibers.join(', ')} completed. Synthesize their blackboard results.`;
    const packet = this.createThoughtPacket({ role: join.packet.role,
      parentId: join.packet.parentId, rootIntentId: join.packet.rootIntentId,
      enqueuedEpoch: this.blackboard.getEpoch(), baseEpoch: this.blackboard.getEpoch(), energy: join.energy,
      focusPrompt: prompt, contextTags: join.packet.contextTags, forkedFromId: join.sourceFiberId,
      forkReason: 'join_completed' });
    packet.compacted = compacted;
    const f: FiberRuntimeState = { packet, messages: archived && !compacted ? structuredClone(archived.frozenMessages) : [],
      lastSeenBoardSeq: archived && !compacted ? archived.lastSeenBoardSeq : 0,
      preseededFromArchive: !!archived && !compacted, childrenIds: [], stepsExecuted: 0,
      remainingEnergy: join.energy, startedAt: 0, keepSnapshot: true };
    this.queue.push(f);
    this.trace(packet, 'THOUGHT_SPAWN', 'join continuation from ' + join.sourceFiberId, { childId: packet.id, forkedFromId: join.sourceFiberId });
    this.trace(packet, 'FIBER_FORK', 'join completed from ' + join.sourceFiberId, { childId: packet.id,
      forkedFromId: join.sourceFiberId, forkReason: 'join_completed', inheritedMessages: f.messages.length, compacted });
    queueMicrotask(() => this.pump());
  }

  private fork(parent: FiberRuntimeState, args: Args): string {
    const fromFiberId = str(args.fromFiberId), focusPrompt = str(args.focusPrompt);
    if (!focusPrompt) return 'Missing focusPrompt';
    if (!fromFiberId || fromFiberId === parent.packet.id) {
      if ((parent.packet.relayDepth ?? 0) >= this.maxAutoRelays) return '[FORK_REJECTED] Maximum self-fork depth (' + this.maxAutoRelays + ') reached; synthesize findings and die.';
      const energy = this.unlimitedEnergy ? 100 : parent.remainingEnergy;
      if (!this.unlimitedEnergy && energy < this.eMin) {
        this.lastEnergyDropSeqByEpoch.set(this.blackboard.getEpoch(), ++this.monotonicSeq);
        this.trace(parent.packet, 'ENERGY_DROP', focusPrompt, { remainingEnergy: energy });
        return '[ENERGY_DROP] Insufficient energy to self-fork';
      }
      parent.pendingSelfFork = { focusPrompt, role: str(args.role) || parent.packet.role,
        contextTags: strings(args.contextTags).length ? strings(args.contextTags) : parent.packet.contextTags,
        customMaxSteps: args.maxSteps !== undefined ? Math.min(50, Math.max(1, Math.floor(numberOr(args.maxSteps, this.defaultMaxSteps)))) : undefined,
        energy };
      parent.keepSnapshot = true;
      parent.releasingWithoutJoin = true;
      return 'Scheduled self-fork and release after current step completes';
    }
    if (this.active.has(fromFiberId) || this.queue.some(q => q.packet.id === fromFiberId))
      return '[FORK_REJECTED] Fiber ' + fromFiberId + ' is still active; only released fibers (or yourself) can be forked.';
    const energy = this.unlimitedEnergy ? 100 : Math.min(parent.remainingEnergy, Math.floor(numberOr(args.energy, Math.max(this.eMin, parent.remainingEnergy / 2))));
    if (!this.unlimitedEnergy && energy < this.eMin) {
      this.lastEnergyDropSeqByEpoch.set(this.blackboard.getEpoch(), ++this.monotonicSeq);
      this.trace(parent.packet, 'ENERGY_DROP', focusPrompt, { allocatedEnergy: energy, remainingEnergy: parent.remainingEnergy });
      return '[ENERGY_DROP] Insufficient energy to fork';
    }
    const epoch = this.blackboard.getEpoch();
    const duplicate = this.findDuplicateFocus(epoch, focusPrompt);
    if (duplicate) { this.totalThoughtsDeduped++; this.trace(parent.packet, 'THOUGHT_DEDUP', focusPrompt, duplicate); return '[THOUGHT_DEDUP] Already delegated to ' + duplicate.thoughtId; }
    if (!this.unlimitedEnergy) parent.remainingEnergy -= energy;
    const child = this.createThoughtPacket({ role: str(args.role) || undefined, parentId: parent.packet.id,
      rootIntentId: parent.packet.rootIntentId, enqueuedEpoch: epoch, baseEpoch: epoch, energy, focusPrompt,
      contextTags: strings(args.contextTags), forkedFromId: fromFiberId, forkReason: 'explicit_fork' });
    child.maxSteps = Math.min(50, Math.max(1, Math.floor(numberOr(args.maxSteps, this.defaultMaxSteps))));
    parent.childrenIds.push(child.id);
    this.registerFocusFingerprint(epoch, child.id, focusPrompt);
    this.hasBeenActive = true;
    const archived = this.releasedPool.get(fromFiberId);
    const compacted = !archived || archived.contextChars > this.maxForkContextChars;
    if (archived && !compacted) { this.releasedPool.delete(fromFiberId); this.releasedPool.set(fromFiberId, archived); }
    const state: FiberRuntimeState = { packet: child, messages: archived && !compacted ? structuredClone(archived.frozenMessages) : [],
      lastSeenBoardSeq: archived && !compacted ? archived.lastSeenBoardSeq : 0, preseededFromArchive: !!archived && !compacted,
      childrenIds: [], stepsExecuted: 0, remainingEnergy: energy, startedAt: 0,
      keepSnapshot: true, silent: args.silent === true,
      advertisedOneShot: this.implicitGraceMode && args.maxSteps === undefined && child.maxSteps === 2 };
    child.compacted = compacted; child.status = 'queued'; this.queue.push(state);
    this.trace(child, 'THOUGHT_SPAWN', 'forked from ' + fromFiberId, { childId: child.id, forkedFromId: fromFiberId, forkReason: 'explicit_fork' });
    this.trace(child, 'FIBER_FORK', 'forked from ' + fromFiberId, { childId: child.id, parentId: child.parentId,
      forkedFromId: fromFiberId, forkReason: 'explicit_fork', inheritedMessages: state.messages.length,
      contextChars: archived?.contextChars ?? 0, compacted, focusPrompt });
    queueMicrotask(() => this.pump());
    return 'Forked ' + child.id + ' from ' + fromFiberId + (compacted ? ' (compacted via blackboard)' : ' (cloned frozen prefix)');
  }

  private spawn(f: FiberRuntimeState, args: Args): string {
    const p = f.packet;
    const focusPrompt = str(args.focusPrompt);
    if (!focusPrompt) return 'Missing focusPrompt';
    const energy = this.unlimitedEnergy ? 100 : Math.min(f.remainingEnergy,
      Math.floor(numberOr(args.energy, Math.max(this.eMin, f.remainingEnergy / 2))));
    if (!this.unlimitedEnergy && energy < this.eMin) {
      this.lastEnergyDropSeqByEpoch.set(this.blackboard.getEpoch(), ++this.monotonicSeq);
      this.trace(p, 'ENERGY_DROP', focusPrompt, { allocatedEnergy: energy, remainingEnergy: f.remainingEnergy });
      return '[ENERGY_DROP] Insufficient energy to spawn';
    }
    const epoch = this.blackboard.getEpoch();
    const duplicate = this.findDuplicateFocus(epoch, focusPrompt);
    if (duplicate) {
      this.totalThoughtsDeduped++;
      this.trace(p, 'THOUGHT_DEDUP', focusPrompt, { ...duplicate });
      return '[THOUGHT_DEDUP] Already delegated to ' + duplicate.thoughtId;
    }
    if (!this.unlimitedEnergy) f.remainingEnergy -= energy;
    const role = str(args.role) || undefined;
    const child = this.createThoughtPacket({
      role, parentId: p.id, rootIntentId: p.rootIntentId, enqueuedEpoch: epoch, baseEpoch: epoch,
      energy, focusPrompt, contextTags: strings(args.contextTags),
    });
    child.maxSteps = Math.min(50, Math.max(1, Math.floor(numberOr(args.maxSteps, this.defaultMaxSteps))));
    f.childrenIds.push(child.id);
    this.registerFocusFingerprint(epoch, child.id, focusPrompt);
    const childState = this.enqueue(child);
    childState.silent = args.silent === true;
    childState.advertisedOneShot = this.implicitGraceMode && args.maxSteps === undefined && child.maxSteps === 2;
    const notice = 'Spawned child ' + child.id + (role ? ' (' + role + ')' : '') + ' running in parallel';
    this.trace(child, 'THOUGHT_SPAWN', notice, { childId: child.id, parentId: p.id, focusPrompt, allocatedEnergy: energy, role });
    queueMicrotask(() => this.pump());
    return notice;
  }

  private writeBoard(p: ThoughtPacket, args: Args, allowPlanControl = false, dieSummary = false): string {
    const canControlPlan = allowPlanControl || p.parentId === null;
    const requested = str(args.entryType) as BlackboardEntryType;
    const downgraded = !canControlPlan && requested === 'plan_anchor';
    const type = downgraded ? 'decision' : requested;
    const content = str(args.content);
    if (!writable.includes(type) || !content) return 'Invalid entryType or empty content';
    const stale = p.observedEpoch < this.blackboard.getEpoch();
    if (stale && CONTROL_PLANE_ENTRY_TYPES.has(type)) {
      this.trace(p, 'BOARD_BLOCKED_STALE_CONTROL', type, { entryType: type, observedEpoch: p.observedEpoch });
      return '[BLOCKED_STALE_CONTROL] Read the latest user impulse before updating ' + type;
    }
    const supersedes = strings(args.supersedes).filter(id => {
      const target = this.blackboard.getEntry(id);
      if (!canControlPlan && target?.type === 'plan_anchor') return false;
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
    if (dieSummary) this.dieSummaryEntryIds.add(entry.id);
    if (downgraded) return 'Wrote ' + entry.id + ' [decision] (worker sub-plan; global plan_anchor preserved)';
    return 'Wrote ' + entry.id + ' [' + type + ']';
  }

  private surface(p: ThoughtPacket, args: Args): string {
    const currentEpoch = this.blackboard.getEpoch();
    const assets = sanitizeAssets(Array.isArray(args.assets) ? args.assets as AssetRef[] : undefined);
    const decision = this.gate.evaluate({
      thoughtId: p.id, baseEpoch: p.observedEpoch, currentEpoch, message: str(args.message),
      reasoning: typeof args.reasoning === 'string' ? args.reasoning : undefined,
      urgency: args.urgency === 'milestone' || args.urgency === 'stream_chunk' ? args.urgency : 'final',
      tags: strings(args.tags), confidence: numberOr(args.confidence, 0.9), assets,
      supersedesPrevious: args.supersedesPrevious === true,
    });
    if (!decision.passed) {
      const { reason, detail } = decision.record;
      this.trace(p, 'SURFACE_BLOCKED', detail, { ...decision.record });
      return '[SURFACE_BLOCKED:' + reason + '] ' + detail;
    }
    const out = decision.output;
    const runtime = this.active.get(p.id) ?? this.queue.find(q => q.packet.id === p.id);
    if (runtime) runtime.hasSurfaced = true;
    if (assets) out.assets = assets;
    this.lastSurfacePassSeqByEpoch.set(currentEpoch, ++this.monotonicSeq);
    this.lastSurfaceUrgencyByEpoch.set(currentEpoch, out.urgency);
    const speakers = this.surfacedThoughtsByEpoch.get(currentEpoch) ?? new Set<string>();
    speakers.add(p.id);
    this.surfacedThoughtsByEpoch.set(currentEpoch, speakers);
    if (out.urgency === 'final') this.lastFinalSurfaceThoughtByEpoch.set(currentEpoch, p.id);
    this.trace(p, 'SURFACE_PASS', truncate(out.message, 80), { ...out, surfaceId: out.id });
    this.echoSurfaceOutputToBoard(out);
    return 'Surfaced ' + out.id + ' (' + out.urgency + ')';
  }

  private submitTool(p: ThoughtPacket, call: LLMToolCall): Promise<{ output: string; parts?: ContentPart[]; assets?: AssetRef[] }> {
    const { name: toolName, args } = call;
    const tool = this.tools.get(toolName);
    const effect = tool?.effect ?? 'read';
    const version = tool?.cacheVersion?.();
    const dispatchId = 'D' + ++this.dispatchSeq;
    const canonicalArgs = canonicalizeArgs(args);
    const job: ToolDispatchJob = {
      dispatchId, toolName, args, effect, canonicalArgs, signal: this.runAbortController.signal,
      cacheKey: effect === 'read' ? toolName + ':' + canonicalArgs + (version === undefined ? '' : ':' + version) : dispatchId,
      originThoughtId: p.id, dispatchedEpoch: p.observedEpoch, rootIntentId: p.rootIntentId,
      allocatedEnergy: 0, relayFocusPrompt: p.focusPrompt, relayContextTags: p.contextTags,
    };
    const tags = [toolName, ...p.contextTags];
    const data = { toolName, dispatchId, args, effect };
    return new Promise<{ output: string; parts?: ContentPart[]; assets?: AssetRef[] }>((resolve) => {
      const status = this.toolRunner.submit(job, {
        onWritePending: () => {
          const entry = this.blackboard.write({ type: 'pending_tool', tags, createdBy: p.id,
            epoch: job.dispatchedEpoch, content: toolName + ' ' + canonicalArgs });
          this.totalToolsExecuted++;
          this.trace(p, 'TOOL_DISPATCH', toolName, { ...data, pendingEntryId: entry.id });
          return entry.id;
        },
        onWriteResult: (_, ok, output, pendingEntryId, assets) => {
          const entry = this.blackboard.write({ type: 'tool_result', tags, createdBy: p.id,
            epoch: job.dispatchedEpoch, content: output, supersedes: [pendingEntryId], assets });
          this.trace(p, 'BOARD_SUPERSEDE', pendingEntryId, { entryId: pendingEntryId, supersededBy: entry.id });
          return entry.id;
        },
        onComplete: outcome => {
          if (!job.signal?.aborted) {
            this.trace(p, 'TOOL_DONE', toolName, { ...data, ok: outcome.ok, durationMs: outcome.durationMs,
              boardEntryId: outcome.boardEntryId, dedupMode: outcome.dedupMode });
          }
          resolve({ output: outcome.output, ...(outcome.parts ? { parts: outcome.parts } : {}), ...(outcome.assets ? { assets: outcome.assets } : {}) });
        },
      });
      if (status.kind !== 'dispatched') {
        this.totalToolsDeduped++;
        this.trace(p, 'TOOL_DEDUP', toolName, { ...data, ...status });
      }
    }).catch(error => ({ output: '[TOOL_ERROR] ' + String(error) }));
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

    const message = `⏸ 本轮能量预算已耗尽（共执行 ${this.totalThoughtsExecuted} 跳，会话累计注能 ${this.totalEnergyInjected}/${this.maxSessionEnergy}），任务已安全停驻在当前检查点（黑板蓝图与已交付记忆已完整保留）。直接发送“继续”即可补充能量无缝接力！`;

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

    const lastSurfaceSeq = this.lastSurfacePassSeqByEpoch.get(epoch);
    const unsurfacedEvidence = this.blackboard.getActiveEntries().filter((entry) => {
      if (entry.epoch !== epoch) return false;
      if (entry.type !== 'fact' && entry.type !== 'conclusion' && entry.type !== 'tool_result') {
        return false;
      }
      if (this.dieSummaryEntryIds.has(entry.id) && this.surfacedThoughtsByEpoch.get(epoch)?.has(entry.createdBy)) return false;
      if (entry.type === 'conclusion' && this.lastSurfaceUrgencyByEpoch.get(epoch) === 'final' &&
          entry.createdBy === this.lastFinalSurfaceThoughtByEpoch.get(epoch)) return false;
      if (lastSurfaceSeq === undefined) return true;
      const writeSeq = this.entryWriteSeq.get(entry.id) ?? 0;
      return writeSeq > lastSurfaceSeq;
    });

    if (unsurfacedEvidence.length === 0) return false;
    if (!this.unlimitedEnergy && this.resonanceEnergyPool < this.cThink) return false;

    const desired = this.unlimitedEnergy ? 100 : Math.min(this.quiescenceGuardEnergy, this.resonanceEnergyPool);
    const sessionGrant = this.unlimitedEnergy
      ? 100
      : this.allocateSessionEnergy(desired, 'resonance', {
          ruleId: 'quiescence_synthesis',
          epoch,
          unsurfacedCount: unsurfacedEvidence.length,
        });
    if (!this.unlimitedEnergy && sessionGrant < this.cThink) return false;

    this.quiescenceGuardFiredEpochs.add(epoch);
    if (!this.unlimitedEnergy) {
      this.resonanceEnergyPool -= sessionGrant;
      this.resonanceEnergyUsed += sessionGrant;
    }

    const latestEvidence = unsurfacedEvidence[unsurfacedEvidence.length - 1];
    const synthesisPacket = this.createThoughtPacket({
      parentId: 'resonance:quiescence_synthesis',
      rootIntentId: this.currentRootIntentId,
      enqueuedEpoch: epoch,
      baseEpoch: epoch,
      energy: sessionGrant,
      focusPrompt: `[静默兜底汇聚] 全网分支已执行完毕，当前 epoch=${epoch} 在最近一次对外汇报之后仍有 ${unsurfacedEvidence.length} 条未汇总的活跃证据（fact/conclusion/tool_result）。请勿调用外部工具或派生新分支，请直接基于当前黑板全部最新证据与活跃用户指令，输出一份完整清晰的最终总结 surface（必须设置 urgency: "final", supersedesPrevious: true）。`,
      contextTags: ['resonance', 'quiescence_synthesis', 'conclusion', 'fact', 'tool_result'],
    });

    synthesisPacket.maxSteps = 1;
    this.enqueue(synthesisPacket).keepSnapshot = false;

    this.recordTrace({
      type: 'RESONANCE_FIRE',
      epoch,
      thoughtId: synthesisPacket.id,
      parentId: synthesisPacket.parentId,
      energy: sessionGrant,
      summary: `rule="静默兜底终局汇聚" triggered by ${latestEvidence?.id ?? 'board'} (${unsurfacedEvidence.length} unsurfaced) -> woke ${synthesisPacket.id} (E=${sessionGrant}, poolRem=${this.resonanceEnergyPool})`,
      data: {
        ruleId: 'quiescence_synthesis',
        ruleName: '静默兜底终局汇聚',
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
    // The last tool callback can resolve before Promise.all resumes its fiber.
    if (this.disposed || !this.hasBeenActive || this.active.size || !this.isQuiescent()) return;

    const epoch = this.blackboard.getEpoch();
    if (!this.stoppedEpochs.has(epoch)) {
      if (!this.isQuiescent()) return;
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
        summary: `all queues empty & 0 in-flight (thoughts=${this.totalThoughtsExecuted}, tools=${this.totalToolsExecuted}, dedup=${this.totalToolsDeduped}, evicted=${this.totalThoughtsEvicted}, energy=${this.unlimitedEnergy ? 'unlimited' : `${this.totalEnergyInjected}/${this.maxSessionEnergy}`})`,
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

    this.traceEvents.push(event);

    const formatted = formatTraceLine(event);
    if (this.onLogLine) {
      this.onLogLine(formatted, event);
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
