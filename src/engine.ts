import fs from 'node:fs';
import { Blackboard } from './blackboard.js';
import { bigramDiceSimilarity, SurfaceGate } from './gate.js';
import { ResonanceEngine } from './resonance.js';
import { canonicalizeArgs, ToolRegistry } from './tools.js';
import type {
  ActiveSiblingInfo,
  BlackboardEntry,
  BlackboardEntryType,
  BlackboardSerializedState,
  DispatchToolAction,
  EngineEnergyLedger,
  EngineSnapshot,
  InFlightToolInfo,
  InjectUserInputResult,
  LLMProvider,
  ResonanceRule,
  SpawnAction,
  SurfaceAction,
  SurfaceOutput,
  SurfaceUrgency,
  StopEngineResult,
  ThoughtAction,
  ThoughtPacket,
  ToolEffect,
  TraceEvent,
  TraceEventType,
  WriteBoardAction,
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
}

export interface ToolSubmitHooks {
  onWritePending: (job: ToolDispatchJob) => string;
  onWriteResult: (
    job: ToolDispatchJob,
    ok: boolean,
    output: string,
    pendingEntryId: string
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
        // Async microtask ensures caller thought completes THOUGHT_DIE before relay spawns.
        queueMicrotask(() => {
          hooks.onComplete({
            job,
            ok: cached.ok,
            output: cached.output,
            durationMs: 0,
            boardEntryId: cached.boardEntryId,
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
      try {
        const tool = this.registry.get(job.toolName);
        if (!tool) {
          output = `[TOOL_ERROR] Unknown tool "${job.toolName}"`;
          ok = false;
        } else {
          output = await tool.execute(job.args);
          ok = true;
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        output = `[TOOL_ERROR] ${job.toolName} failed: ${message}`;
        ok = false;
      }

      const durationMs = Date.now() - slot.startedAt;
      if (this.inFlightMap.get(job.cacheKey) === slot) {
        this.inFlightMap.delete(job.cacheKey);
      }

      // Write single canonical tool_result that supersedes pending_tool before waking relays.
      try {
        boardEntryId = hooks.onWriteResult(job, ok, output, pendingEntryId);
      } catch (writeErr) {
        const message = writeErr instanceof Error ? writeErr.message : String(writeErr);
        output = `[TOOL_ERROR] ${job.toolName} result write failed: ${message}`;
        ok = false;
      }

      if (ok && boardEntryId && this.ttlMs > 0) {
        this.resultCache.set(job.cacheKey, {
          output,
          ok,
          boardEntryId,
          completedAt: Date.now(),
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
  tools: ToolRegistry;
  cThink?: number;
  eMin?: number;
  maxConcurrency?: number;
  maxSliceEntries?: number;
  halfLifeMs?: number;
  maxPinnedImpulses?: number;
  defaultImpulseEnergy?: number;
  maxSessionEnergy?: number;
  unlimitedEnergy?: boolean;
  autoReplenishOnIdle?: boolean;
  maxReplenishedSessionEnergy?: number;
  preserveSerialRelayEnergy?: boolean;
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
  onLogLine?: (formattedLine: string, event: TraceEvent) => void;
}

interface QueuedThought {
  packet: ThoughtPacket;
  seq: number;
}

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
  private readonly preserveSerialRelayEnergy: boolean;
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
  private readonly onLogLine?: (formattedLine: string, event: TraceEvent) => void;

  private readonly startedAt = Date.now();
  private runAbortController = new AbortController();
  private runGeneration = 0;
  private stopped = false;
  private readonly stoppedEpochs = new Set<number>();
  private readonly queue: QueuedThought[] = [];
  private readonly activeThoughtMap = new Map<string, ThoughtPacket>();
  private readonly activeThoughtStartedAt = new Map<string, number>();
  private readonly recentFocusByEpoch = new Map<
    number,
    Array<{ thoughtId: string; normalized: string; raw: string }>
  >();
  private readonly entryWriteSeq = new Map<string, number>();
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
  private dispatchSeq = 0;
  private queueSeq = 0;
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
    this.tools = options.tools;
    this.cThink = options.cThink ?? 10;
    this.eMin = options.eMin ?? 10;
    this.maxConcurrency = Math.max(1, options.maxConcurrency ?? 4);
    this.maxSliceEntries = options.maxSliceEntries ?? 12;
    this.defaultImpulseEnergy = options.defaultImpulseEnergy ?? 60;
    this.unlimitedEnergy = options.unlimitedEnergy === true;
    this.maxSessionEnergy = Math.max(this.eMin, options.maxSessionEnergy ?? 500);
    this.autoReplenishOnIdle = options.autoReplenishOnIdle === true;
    this.maxReplenishedSessionEnergy = Math.max(
      this.maxSessionEnergy,
      options.maxReplenishedSessionEnergy ?? 5000
    );
    this.preserveSerialRelayEnergy = options.preserveSerialRelayEnergy === true;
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
    this.disposed = true;
    this.traceListeners.clear();
    this.surfaceListeners.clear();
    this.queue.length = 0;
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

    const abortedThoughts = this.activeThoughts;
    const droppedQueued = this.queue.length;
    const cancelledTools = this.activeTools;
    if (abortedThoughts === 0 && droppedQueued === 0 && cancelledTools === 0) {
      return { stopped: false, epoch, abortedThoughts: 0, droppedQueued: 0, cancelledTools: 0 };
    }

    this.runGeneration += 1;
    this.stopped = true;
    this.stoppedEpochs.add(epoch);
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

    if (abortedThoughts === 0) this.checkQuiescence();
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
      activeThoughts: Array.from(this.activeThoughtMap.values()),
      queuedThoughts: this.queue.map((q) => q.packet),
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
    return this.queue.length === 0 && this.activeThoughts === 0 && this.activeTools === 0;
  }

  startIntent(prompt: string, initialEnergy = 100): string {
    if (this.disposed) return '';
    const cleanPrompt = prompt.trim();
    const requestedEnergyForTrace =
      this.unlimitedEnergy && !Number.isFinite(initialEnergy) ? 100 : initialEnergy;
    this.stopped = false;
    this.stoppedEpochs.delete(this.blackboard.getEpoch());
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
      rootIntentId,
      enqueuedEpoch: epoch,
      baseEpoch: epoch,
      energy: grantedEnergy,
      focusPrompt: cleanPrompt,
      contextTags: ['root_intent'],
    });

    this.registerFocusFingerprint(epoch, packet.id, packet.focusPrompt);
    this.enqueue(packet);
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

  injectUserInput(text: string, energy = this.defaultImpulseEnergy): InjectUserInputResult {
    if (this.disposed) {
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }
    const cleanText = text.trim();
    const requestedEnergyForTrace = this.unlimitedEnergy && !Number.isFinite(energy) ? 100 : energy;
    if (!cleanText) {
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }

    if (!this.currentRootIntentId) {
      this.startIntent(cleanText, Math.max(energy, 100));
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

    if (activeMatch || recentMatch) {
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

    const focusPrompt = isIdleFollowUp
      ? `上一轮已静默，用户在 epoch=${newEpoch} 发起新一轮对话/追问：“${cleanText}”。请结合黑板最新记忆（特别是 surface_log 中已向用户展示的内容与 system_error）直接响应；若属于多章节连载或分步长任务，完成当前步并写黑板锚点后，请主动利用剩余能量 spawn 下一跳持续推进，切勿半途停机。`
      : `用户刚刚插入新指令（epoch=${newEpoch}）：“${cleanText}”。请立即校准全局排查方向：评估并废止过时假设，调度符合新指令的工具或子念头。`;

    const steeringPacket = this.createThoughtPacket({
      parentId: null,
      rootIntentId: this.currentRootIntentId,
      enqueuedEpoch: newEpoch,
      baseEpoch: newEpoch,
      energy: grantedEnergy,
      focusPrompt,
      contextTags: ['user_impulse', 'steering'],
    });

    this.enqueue(steeringPacket);
    this.recordTrace({
      type: 'THOUGHT_SPAWN',
      epoch: newEpoch,
      thoughtId: steeringPacket.id,
      parentId: null,
      energy: steeringPacket.energy,
      summary: `${steeringPacket.id} <- user_impulse (E=${steeringPacket.energy}, baseEpoch=${newEpoch})`,
      data: {
        childId: steeringPacket.id,
        parentId: null,
        baseEpoch: steeringPacket.baseEpoch,
        inheritedFromStaleParent: false,
        requestedEnergy: energy,
        allocatedEnergy: steeringPacket.energy,
        scaled: grantedEnergy < energy,
        focusPrompt: steeringPacket.focusPrompt,
      },
    });

    this.pump();
    return { epoch: newEpoch, deduplicated: false };
  }

  waitForQuiescence(timeoutMs?: number): Promise<void> {
    if (this.isQuiescent()) {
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
    source: 'root_intent' | 'user_impulse' | 'resonance',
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

  private createThoughtPacket(input: Omit<ThoughtPacket, 'id'>): ThoughtPacket {
    this.thoughtSeq += 1;
    return {
      id: `T${this.thoughtSeq}`,
      ...input,
      ...(this.unlimitedEnergy ? { energy: 100, unlimitedEnergy: true } : {}),
    };
  }

  private enqueue(packet: ThoughtPacket): void {
    this.queueSeq += 1;
    this.queue.push({ packet, seq: this.queueSeq });
    // Energy priority queue: highest energy first, then freshest epoch, then FIFO.
    this.queue.sort((a, b) => {
      if (b.packet.energy !== a.packet.energy) return b.packet.energy - a.packet.energy;
      if (b.packet.baseEpoch !== a.packet.baseEpoch) return b.packet.baseEpoch - a.packet.baseEpoch;
      return a.seq - b.seq;
    });
  }

  private pump(): void {
    if (this.disposed) return;
    let evictedAny = false;
    while (this.activeThoughts < this.maxConcurrency && this.queue.length > 0) {
      const next = this.queue.shift();
      if (!next) break;
      const packet = next.packet;
      const currentEpoch = this.blackboard.getEpoch();
      const epochLag = currentEpoch - packet.enqueuedEpoch;

      // Stale zombie eviction: drop queued thoughts lagging >= maxQueueEpochLag before spending LLM tokens.
      if (epochLag >= this.maxQueueEpochLag) {
        evictedAny = true;
        this.totalThoughtsEvicted += 1;
        this.recordTrace({
          type: 'THOUGHT_EVICTED_STALE',
          epoch: currentEpoch,
          thoughtId: packet.id,
          parentId: packet.parentId,
          energy: packet.energy,
          summary: `${packet.id} evicted before start (enqueuedE=${packet.enqueuedEpoch}, curE=${currentEpoch}, lag=${epochLag} >= ${this.maxQueueEpochLag})`,
          data: {
            enqueuedEpoch: packet.enqueuedEpoch,
            currentEpoch,
            epochLag,
            maxQueueEpochLag: this.maxQueueEpochLag,
            energy: packet.energy,
            focusPrompt: packet.focusPrompt,
            reason: 'stale_queue_eviction',
          },
        });
        continue;
      }

      // Within allowed lag (< maxQueueEpochLag): refresh baseEpoch right before getSlice()
      // so the thought is judged against the blackboard snapshot it actually observes.
      packet.baseEpoch = currentEpoch;
      void this.runThought(packet);
    }

    if (evictedAny && this.isQuiescent()) {
      this.checkQuiescence();
    }
  }

  private async runThought(packet: ThoughtPacket): Promise<void> {
    // Strictly zero throwable operations between activeThoughts increment and try/finally guard.
    const myRunGen = this.runGeneration;
    const mySignal = this.runAbortController.signal;
    this.activeThoughts += 1;
    let thoughtStartedAt = Date.now();
    let actions: ThoughtAction[] = [];
    let inferError: string | null = null;
    const thinkCost = this.unlimitedEnergy ? 0 : this.cThink;
    let remainingEnergy = Math.max(0, packet.energy - thinkCost);
    let allocatedTotal = 0;
    let usedFallbackParse = false;

    try {
      this.totalThoughtsExecuted += 1;
      this.activeThoughtMap.set(packet.id, packet);
      thoughtStartedAt = Date.now();
      this.activeThoughtStartedAt.set(packet.id, thoughtStartedAt);

      this.recordTrace({
        type: 'THOUGHT_START',
        epoch: this.blackboard.getEpoch(),
        thoughtId: packet.id,
        parentId: packet.parentId,
        energy: packet.energy,
        summary: `${packet.id} start (E=${packet.energy}, baseEpoch=${packet.baseEpoch}${packet.enqueuedEpoch !== packet.baseEpoch ? `, enqE=${packet.enqueuedEpoch}` : ''}, parent=${packet.parentId ?? 'root'}) "${truncate(packet.focusPrompt, 54)}"`,
        data: {
          enqueuedEpoch: packet.enqueuedEpoch,
          baseEpoch: packet.baseEpoch,
          contextTags: packet.contextTags,
          focusPrompt: packet.focusPrompt,
          ...(packet.pinnedEntryIds && packet.pinnedEntryIds.length > 0
            ? { pinnedEntryIds: packet.pinnedEntryIds }
            : {}),
        },
      });

      const slice = this.blackboard.getSlice(
        packet.rootIntentId,
        packet.contextTags,
        this.maxSliceEntries,
        Date.now(),
        packet.pinnedEntryIds
      );
      const toolDescriptors = this.tools.listDescriptors();

      const nowMs = Date.now();
      const activeSiblings: ActiveSiblingInfo[] = [];
      for (const [otherId, otherPacket] of this.activeThoughtMap) {
        if (otherId === packet.id) continue;
        const otherStart = this.activeThoughtStartedAt.get(otherId) ?? nowMs;
        activeSiblings.push({
          id: otherPacket.id,
          baseEpoch: otherPacket.baseEpoch,
          energy: otherPacket.energy,
          focusPrompt: truncate(otherPacket.focusPrompt, 120),
          runningMs: Math.max(0, nowMs - otherStart),
        });
      }
      const inferPacket: ThoughtPacket =
        activeSiblings.length > 0 ? { ...packet, activeSiblings } : packet;

      try {
        // Strictly one-shot LLM inference: never await child thoughts or tools inside a Thought.
        actions = await this.provider.infer(
          inferPacket,
          slice,
          toolDescriptors,
          mySignal
        );
      } catch (err) {
        inferError = err instanceof Error ? err.message : String(err);
      }

      if (this.disposed) {
        return;
      }
      if (myRunGen !== this.runGeneration) {
        inferError = null;
        actions = [];
        remainingEnergy = 0;
        allocatedTotal = 0;
        return;
      }

      const currentEpochAtCompletion = this.blackboard.getEpoch();
      const isStale = packet.baseEpoch < currentEpochAtCompletion;

      if (inferError) {
        this.totalThoughtErrors += 1;
        remainingEnergy = 0;
        allocatedTotal = 0;
        const errDurationMs = Date.now() - thoughtStartedAt;

        this.recordTrace({
          type: 'THOUGHT_ERROR',
          epoch: currentEpochAtCompletion,
          thoughtId: packet.id,
          parentId: packet.parentId,
          energy: 0,
          summary: `${packet.id} infer error (${errDurationMs}ms, E:${packet.energy}->0): ${truncate(inferError, 72)}`,
          data: {
            baseEpoch: packet.baseEpoch,
            currentEpoch: currentEpochAtCompletion,
            initialEnergy: packet.energy,
            durationMs: errDurationMs,
            error: inferError,
          },
        });
        this.recordThoughtErrorToBoard(packet, currentEpochAtCompletion, inferError);
      } else {
        const writeActions: WriteBoardAction[] = [];
        const surfaceActions: SurfaceAction[] = [];
        const allocActions: Array<SpawnAction | DispatchToolAction> = [];

        for (const action of actions) {
          if (action.type === 'write_board') {
            if (action.fallbackParsed) usedFallbackParse = true;
            writeActions.push(action);
          } else if (action.type === 'surface') {
            if (action.fallbackParsed) usedFallbackParse = true;
            surfaceActions.push(action);
          } else {
            allocActions.push(action);
          }
        }

        // 1) write_board: data-plane allowed when stale, control-plane blocked & cross-epoch/control supersedes stripped.
        for (const action of writeActions) {
          const writeEpochNow = this.blackboard.getEpoch();
          const isStaleWrite = packet.baseEpoch < writeEpochNow;

          if (isStaleWrite && CONTROL_PLANE_ENTRY_TYPES.has(action.entryType as BlackboardEntryType)) {
            this.recordTrace({
              type: 'BOARD_BLOCKED_STALE_CONTROL',
              epoch: writeEpochNow,
              thoughtId: packet.id,
              summary: `${packet.id} BLOCKED stale control write [${action.entryType}] (baseEpoch=${packet.baseEpoch} < currentEpoch=${writeEpochNow})`,
              data: {
                entryType: action.entryType,
                baseEpoch: packet.baseEpoch,
                currentEpoch: writeEpochNow,
                contentPreview: truncate(action.content, 120),
                supersedes: action.supersedes
                  ? Array.isArray(action.supersedes)
                    ? action.supersedes
                    : [action.supersedes]
                  : [],
              },
            });
            continue;
          }

          let effectiveSupersedes: string[] | undefined;
          const strippedSupersedes: string[] = [];

          if (action.supersedes) {
            const rawList = Array.isArray(action.supersedes)
              ? action.supersedes
              : [action.supersedes];
            if (isStaleWrite) {
              const kept: string[] = [];
              for (const rawTargetId of rawList) {
                const targetId = rawTargetId.trim();
                if (!targetId) continue;
                const targetEntry = this.blackboard.getEntry(targetId);
                if (
                  !targetEntry ||
                  targetEntry.epoch > packet.baseEpoch ||
                  CONTROL_PLANE_ENTRY_TYPES.has(targetEntry.type)
                ) {
                  strippedSupersedes.push(targetId);
                } else {
                  kept.push(targetId);
                }
              }
              if (kept.length > 0) {
                effectiveSupersedes = kept;
              }
            } else {
              effectiveSupersedes = rawList;
            }
          }

          this.blackboard.write(
            {
              epoch: packet.baseEpoch,
              type: action.entryType,
              content: action.content,
              tags: action.tags,
              salience: action.salience,
              ...(effectiveSupersedes ? { supersedes: effectiveSupersedes } : {}),
              createdBy: packet.id,
            },
            (entry) => {
              this.recordTrace({
                type: 'BOARD_WRITE',
                epoch: writeEpochNow,
                thoughtId: packet.id,
                summary: `${packet.id} [${action.entryType}${isStaleWrite ? ', stale-pass' : ''}${strippedSupersedes.length > 0 ? `, strippedSupersedes=${strippedSupersedes.length}` : ''}${action.fallbackParsed ? ', fallback' : ''}] -> ${entry.id}: "${truncate(entry.content, 62)}"`,
                data: {
                  entryId: entry.id,
                  entryType: entry.type,
                  entryEpoch: entry.epoch,
                  currentEpoch: writeEpochNow,
                  staleSource: isStaleWrite,
                  supersedes: entry.supersedes ?? [],
                  ...(strippedSupersedes.length > 0 ? { strippedSupersedes } : {}),
                  tags: entry.tags,
                  salience: entry.salience,
                  ...(action.fallbackParsed ? { fallback_parsed: true } : {}),
                },
              });
            }
          );
        }

        // 2) surface: evaluated by SurfaceGate (stale check + urgency/incremental dedup).
        for (const action of surfaceActions) {
          const decision = this.gate.evaluate({
            thoughtId: packet.id,
            baseEpoch: packet.baseEpoch,
            currentEpoch: this.blackboard.getEpoch(),
            message: action.message,
            confidence: action.confidence,
            tags: action.tags,
            supersedesPrevious: action.supersedesPrevious,
            urgency: action.urgency,
          });

          if (decision.passed) {
            this.monotonicSeq += 1;
            this.lastSurfacePassSeqByEpoch.set(decision.output.epoch, this.monotonicSeq);
            this.lastSurfaceUrgencyByEpoch.set(decision.output.epoch, decision.output.urgency);

            this.recordTrace({
              type: 'SURFACE_PASS',
              epoch: decision.output.epoch,
              thoughtId: packet.id,
              summary: `${packet.id} -> USER (${decision.output.id}, ${decision.output.urgency}${decision.output.upgradedFrom ? `, upgraded:${decision.output.upgradedFrom}` : ''}${action.fallbackParsed ? ', fallback' : ''}): "${truncate(decision.output.message, 64)}"`,
              data: {
                surfaceId: decision.output.id,
                baseEpoch: decision.output.baseEpoch,
                currentEpoch: decision.output.epoch,
                urgency: decision.output.urgency,
                supersedesPrevious: decision.output.supersedesPrevious,
                ...(decision.output.upgradedFrom ? { upgradedFrom: decision.output.upgradedFrom } : {}),
                ...(decision.output.breakoutReason ? { breakoutReason: decision.output.breakoutReason } : {}),
                ...(action.fallbackParsed ? { fallback_parsed: true } : {}),
                confidence: decision.output.confidence,
                message: decision.output.message,
              },
            });
            this.echoSurfaceOutputToBoard(decision.output);
          } else {
            this.recordTrace({
              type: 'SURFACE_BLOCKED',
              epoch: decision.record.currentEpoch,
              thoughtId: packet.id,
              summary: `${packet.id} BLOCKED (${decision.record.reason}): ${decision.record.detail}`,
              data: {
                baseEpoch: decision.record.baseEpoch,
                currentEpoch: decision.record.currentEpoch,
                urgency: decision.record.urgency,
                reason: decision.record.reason,
                detail: decision.record.detail,
                message: decision.record.message,
                ...(action.fallbackParsed ? { fallback_parsed: true } : {}),
              },
            });
          }
        }

        // 3) Energy audit + greedy floor-preserving reallocation for spawn & dispatch_tool.
        allocatedTotal = this.auditAndDispatchAllocations(
          packet,
          remainingEnergy,
          allocActions,
          isStale
        );
      }
    } catch (unexpectedErr) {
      if (this.disposed) return;
      if (myRunGen !== this.runGeneration) {
        inferError = null;
        actions = [];
        remainingEnergy = 0;
        allocatedTotal = 0;
        return;
      }
      inferError = unexpectedErr instanceof Error ? unexpectedErr.message : String(unexpectedErr);
      remainingEnergy = 0;
      allocatedTotal = 0;
      this.totalThoughtErrors += 1;
      const errDurationMs = Date.now() - thoughtStartedAt;
      const errEpoch = this.blackboard.getEpoch();
      try {
        this.recordTrace({
          type: 'THOUGHT_ERROR',
          epoch: errEpoch,
          thoughtId: packet.id,
          parentId: packet.parentId,
          energy: 0,
          summary: `${packet.id} runtime error (${errDurationMs}ms, E:${packet.energy}->0): ${truncate(inferError, 72)}`,
          data: {
            baseEpoch: packet.baseEpoch,
            currentEpoch: errEpoch,
            initialEnergy: packet.energy,
            durationMs: errDurationMs,
            error: inferError,
          },
        });
      } catch {
        // Isolate trace sink failures on error path.
      }
      this.recordThoughtErrorToBoard(packet, errEpoch, inferError);
    } finally {
      // One-shot termination: ALWAYS release core concurrency slots BEFORE side-effectful tracing.
      const durationMs = Date.now() - thoughtStartedAt;
      const wasStopped = myRunGen !== this.runGeneration;
      if (wasStopped) {
        inferError = null;
        actions = [];
        remainingEnergy = 0;
        allocatedTotal = 0;
      }
      this.activeThoughtMap.delete(packet.id);
      this.activeThoughtStartedAt.delete(packet.id);
      this.activeThoughts = Math.max(0, this.activeThoughts - 1);

      if (!this.disposed) {
        const dieEpoch = this.blackboard.getEpoch();
        this.lastThoughtDieRemEnergyByEpoch.set(dieEpoch, remainingEnergy);

        try {
          this.recordTrace({
            type: 'THOUGHT_DIE',
            epoch: dieEpoch,
            thoughtId: packet.id,
            parentId: packet.parentId,
            energy: remainingEnergy,
            summary: `${packet.id} die (${durationMs}ms, E:${packet.energy}->rem:${remainingEnergy}->alloc:${allocatedTotal}, actions=${actions.length}${inferError ? ', ERROR' : ''})`,
            data: {
              baseEpoch: packet.baseEpoch,
              currentEpoch: this.blackboard.getEpoch(),
              initialEnergy: packet.energy,
              thinkCost: wasStopped ? 0 : inferError ? packet.energy : thinkCost,
              remainingEnergy,
              allocatedEnergy: allocatedTotal,
              actionCount: actions.length,
              durationMs,
              ...(wasStopped ? { stopped: true } : {}),
              ...(usedFallbackParse ? { fallback_parsed: true } : {}),
              ...(inferError ? { error: inferError } : {}),
            },
          });
        } catch {
          // Isolate trace/listener errors so pump() and checkQuiescence() always execute.
        }

        this.pump();
        this.checkQuiescence();
      }
    }
  }

  private auditAndDispatchAllocations(
    parent: ThoughtPacket,
    remainingEnergy: number,
    allocActions: Array<SpawnAction | DispatchToolAction>,
    parentWasStale: boolean
  ): number {
    if (allocActions.length === 0) return 0;

    const currentEpoch = this.blackboard.getEpoch();

    interface IndexedAlloc {
      req: SpawnAction | DispatchToolAction;
      originalIndex: number;
    }

    const candidates: IndexedAlloc[] = [];
    for (let i = 0; i < allocActions.length; i += 1) {
      const req = allocActions[i];
      if (!req) continue;
      if (!this.unlimitedEnergy && (!Number.isFinite(req.energy) || req.energy <= 0)) {
        const target = req.type === 'spawn' ? req.focusPrompt : req.toolName;
        this.recordTrace({
          type: 'ENERGY_DROP',
          epoch: currentEpoch,
          thoughtId: parent.id,
          energy: 0,
          summary: `${parent.id} dropped ${req.type} "${truncate(target, 36)}" (non-positive energy=${req.energy})`,
          data: {
            kind: req.type,
            target,
            requestedEnergy: req.energy,
            allocatedEnergy: 0,
            remainingEnergy,
            eMin: this.eMin,
            scaled: false,
            reason: 'non_positive_energy',
          },
        });
        continue;
      }
      const normalizedReq =
        this.unlimitedEnergy && !Number.isFinite(req.energy) ? { ...req, energy: 100 } : req;
      candidates.push({ req: normalizedReq, originalIndex: i });
    }

    if (candidates.length === 0) return 0;

    // Sort by requested energy DESC (tie-break by original action order ASC) for greedy floor preservation.
    const survivors = [...candidates].sort((a, b) => {
      if (b.req.energy !== a.req.energy) return b.req.energy - a.req.energy;
      return a.originalIndex - b.originalIndex;
    });

    const accepted: Array<{
      req: SpawnAction | DispatchToolAction;
      originalIndex: number;
      allocated: number;
      scaled: boolean;
      reallocated: boolean;
      passedThrough: boolean;
    }> = [];

    let reallocated = false;

    if (this.unlimitedEnergy) {
      for (const item of survivors) {
        accepted.push({
          req: item.req,
          originalIndex: item.originalIndex,
          allocated: 100,
          scaled: false,
          reallocated: false,
          passedThrough: false,
        });
      }
    } else while (survivors.length > 0) {
      if (remainingEnergy < this.eMin) {
        for (const item of survivors) {
          const target = item.req.type === 'spawn' ? item.req.focusPrompt : item.req.toolName;
          this.monotonicSeq += 1;
          this.lastEnergyDropSeqByEpoch.set(currentEpoch, this.monotonicSeq);
          this.recordTrace({
            type: 'ENERGY_DROP',
            epoch: currentEpoch,
            thoughtId: parent.id,
            energy: 0,
            summary: `${parent.id} dropped ${item.req.type} "${truncate(target, 36)}" (req=${item.req.energy}, rem=${remainingEnergy} < E_min=${this.eMin})`,
            data: {
              kind: item.req.type,
              target,
              requestedEnergy: item.req.energy,
              allocatedEnergy: 0,
              remainingEnergy,
              eMin: this.eMin,
              scaled: false,
              reallocated,
              reason: 'insufficient_remaining_energy',
            },
          });
        }
        break;
      }

      const sum = survivors.reduce((acc, item) => acc + item.req.energy, 0);

      if (sum <= remainingEnergy) {
        const isPureSerialRelay =
          this.preserveSerialRelayEnergy &&
          candidates.length === 1 &&
          survivors.length === 1;

        for (const item of survivors) {
          const requestedFloor = Math.floor(item.req.energy);
          if (requestedFloor < this.eMin) {
            const target = item.req.type === 'spawn' ? item.req.focusPrompt : item.req.toolName;
            this.monotonicSeq += 1;
            this.lastEnergyDropSeqByEpoch.set(currentEpoch, this.monotonicSeq);
            this.recordTrace({
              type: 'ENERGY_DROP',
              epoch: currentEpoch,
              thoughtId: parent.id,
              energy: requestedFloor,
              summary: `${parent.id} dropped ${item.req.type} "${truncate(target, 36)}" (req=${item.req.energy}, alloc=${requestedFloor} < E_min=${this.eMin}, rem=${remainingEnergy})`,
              data: {
                kind: item.req.type,
                target,
                requestedEnergy: item.req.energy,
                allocatedEnergy: requestedFloor,
                remainingEnergy,
                eMin: this.eMin,
                scaled: false,
                reallocated,
                reason: 'below_E_min',
              },
            });
          } else {
            const passedThrough = isPureSerialRelay && requestedFloor < remainingEnergy;
            const allocated = passedThrough ? remainingEnergy : requestedFloor;
            accepted.push({
              req: item.req,
              originalIndex: item.originalIndex,
              allocated,
              scaled: false,
              reallocated,
              passedThrough,
            });
          }
        }
        break;
      }

      // Over-allocated: test proportional scaling across current survivor set.
      const scaleFactor = remainingEnergy / sum;
      const tentative = survivors.map((item) => Math.floor(item.req.energy * scaleFactor));
      const allAboveMin = tentative.every((val) => val >= this.eMin);

      if (allAboveMin) {
        for (let i = 0; i < survivors.length; i += 1) {
          const item = survivors[i];
          const allocated = tentative[i];
          if (!item || allocated === undefined) continue;
          accepted.push({
            req: item.req,
            originalIndex: item.originalIndex,
            allocated,
            scaled: true,
            reallocated,
            passedThrough: false,
          });
        }
        break;
      }

      // Greedy floor preservation: drop the lowest-priority survivor and reflow energy to higher-priority branches.
      const dropped = survivors.pop();
      const droppedTentative = tentative[tentative.length - 1] ?? 0;
      if (dropped) {
        reallocated = true;
        const target = dropped.req.type === 'spawn' ? dropped.req.focusPrompt : dropped.req.toolName;
        this.recordTrace({
          type: 'ENERGY_DROP',
          epoch: currentEpoch,
          thoughtId: parent.id,
          energy: droppedTentative,
          summary: `${parent.id} dropped ${dropped.req.type} "${truncate(target, 36)}" (req=${dropped.req.energy}, scaled=${droppedTentative} < E_min=${this.eMin}, greedy-reflow)`,
          data: {
            kind: dropped.req.type,
            target,
            requestedEnergy: dropped.req.energy,
            allocatedEnergy: droppedTentative,
            remainingEnergy,
            eMin: this.eMin,
            scaled: true,
            reallocated: true,
            reason: 'greedy_reallocation_drop',
          },
        });
      }
    }

    // Restore original action order when executing accepted allocations.
    accepted.sort((a, b) => a.originalIndex - b.originalIndex);

    let allocatedTotal = 0;

    for (const item of accepted) {
      const { req, allocated, scaled } = item;
      allocatedTotal += allocated;

      // Inherit latest currentEpoch so children & tool relays bend naturally with new user impulses.
      const inheritedEpoch = this.blackboard.getEpoch();

      if (req.type === 'spawn') {
        // Anti-repeat-fork deduplication within the same epoch.
        const dup = this.findDuplicateFocus(inheritedEpoch, req.focusPrompt);
        if (dup) {
          this.totalThoughtsDeduped += 1;
          allocatedTotal -= allocated;
          this.recordTrace({
            type: 'THOUGHT_DEDUP',
            epoch: inheritedEpoch,
            thoughtId: parent.id,
            energy: allocated,
            summary: `${parent.id} DEDUP spawn "${truncate(req.focusPrompt, 42)}" (sim=${dup.similarity.toFixed(2)} >= ${this.thoughtDedupThreshold} with ${dup.thoughtId})`,
            data: {
              parentId: parent.id,
              matchedThoughtId: dup.thoughtId,
              similarity: Number(dup.similarity.toFixed(4)),
              threshold: this.thoughtDedupThreshold,
              focusPrompt: req.focusPrompt,
              matchedFocusPrompt: dup.raw,
              savedEnergy: allocated,
              epoch: inheritedEpoch,
            },
          });
          continue;
        }

        const child = this.createThoughtPacket({
          parentId: parent.id,
          rootIntentId: parent.rootIntentId,
          enqueuedEpoch: inheritedEpoch,
          baseEpoch: inheritedEpoch,
          energy: allocated,
          focusPrompt: req.focusPrompt,
          contextTags: req.contextTags,
        });

        this.registerFocusFingerprint(inheritedEpoch, child.id, child.focusPrompt);
        this.enqueue(child);
        this.recordTrace({
          type: 'THOUGHT_SPAWN',
          epoch: inheritedEpoch,
          thoughtId: child.id,
          parentId: parent.id,
          energy: allocated,
          summary: `${child.id} <- ${parent.id} (E=${allocated}${scaled ? ` scaled from ${req.energy}` : item.passedThrough ? ` pass-through from ${req.energy}` : item.reallocated ? ' greedy-kept' : ''}, baseEpoch=${inheritedEpoch}${parentWasStale ? ', upgraded' : ''}) "${truncate(child.focusPrompt, 46)}"`,
          data: {
            childId: child.id,
            parentId: parent.id,
            parentBaseEpoch: parent.baseEpoch,
            baseEpoch: child.baseEpoch,
            inheritedFromStaleParent: parentWasStale,
            requestedEnergy: req.energy,
            allocatedEnergy: allocated,
            scaled,
            reallocated: item.reallocated,
            ...(item.passedThrough ? { passedThrough: true } : {}),
            focusPrompt: child.focusPrompt,
          },
        });
      } else {
        this.dispatchOrGuardTool(parent, req, allocated, scaled, item.reallocated, parentWasStale);
      }
    }

    return allocatedTotal;
  }

  private dispatchOrGuardTool(
    parent: ThoughtPacket,
    req: DispatchToolAction,
    allocated: number,
    scaled: boolean,
    reallocated: boolean,
    parentWasStale: boolean
  ): void {
    const inheritedEpoch = this.blackboard.getEpoch();
    const canonicalArgs = canonicalizeArgs(req.args);
    const toolDef = this.tools.get(req.toolName);
    const effect: ToolEffect = toolDef?.effect ?? 'read';

    // Write-tool Epoch Safety Guardrail: stale thoughts are NEVER allowed to execute side-effect writes directly.
    if (parentWasStale && effect === 'write') {
      const reviewChild = this.createThoughtPacket({
        parentId: parent.id,
        rootIntentId: parent.rootIntentId,
        enqueuedEpoch: inheritedEpoch,
        baseEpoch: inheritedEpoch,
        energy: allocated,
        focusPrompt: `[二次复核] 过时念头 ${parent.id} (epoch=${parent.baseEpoch}) 试图执行写工具 ${req.toolName}(${canonicalArgs})，因全局 epoch 已升级至 ${inheritedEpoch} 被护栏拦截。请对照黑板最新全部 user_impulse 重新评估：是否放弃写库、改为输出方案或以新参数重派。`,
        contextTags: Array.from(
          new Set(['write_review', 'steering', req.toolName, ...(req.relayContextTags ?? [])])
        ),
      });

      this.enqueue(reviewChild);

      this.recordTrace({
        type: 'TOOL_BLOCKED_STALE_WRITE',
        epoch: inheritedEpoch,
        thoughtId: parent.id,
        energy: allocated,
        summary: `${parent.id} BLOCKED write tool:${req.toolName}(${truncate(canonicalArgs, 40)}) [baseE=${parent.baseEpoch} < curE=${inheritedEpoch}] -> review ${reviewChild.id} (E=${allocated})`,
        data: {
          toolName: req.toolName,
          args: req.args,
          effect,
          originThoughtId: parent.id,
          parentBaseEpoch: parent.baseEpoch,
          currentEpoch: inheritedEpoch,
          allocatedEnergy: allocated,
          reviewThoughtId: reviewChild.id,
          reason: 'stale_epoch_write_tool',
        },
      });

      this.recordTrace({
        type: 'THOUGHT_SPAWN',
        epoch: inheritedEpoch,
        thoughtId: reviewChild.id,
        parentId: parent.id,
        energy: allocated,
        summary: `${reviewChild.id} <- ${parent.id} [write-review] (E=${allocated}, baseEpoch=${inheritedEpoch})`,
        data: {
          childId: reviewChild.id,
          parentId: parent.id,
          parentBaseEpoch: parent.baseEpoch,
          baseEpoch: reviewChild.baseEpoch,
          inheritedFromStaleParent: true,
          downgradedFromWriteTool: req.toolName,
          requestedEnergy: req.energy,
          allocatedEnergy: allocated,
          scaled,
          reallocated,
          focusPrompt: reviewChild.focusPrompt,
        },
      });
      return;
    }

    // Async Tool Relay + Single-Flight Deduplication + pending_tool transparency.
    this.dispatchSeq += 1;
    const dispatchId = `disp_${this.dispatchSeq}`;
    const cacheKey = `${req.toolName}::${canonicalArgs}`;
    const job: ToolDispatchJob = {
      dispatchId,
      toolName: req.toolName,
      args: req.args,
      canonicalArgs,
      cacheKey,
      effect,
      allocatedEnergy: allocated,
      originThoughtId: parent.id,
      rootIntentId: parent.rootIntentId,
      dispatchedEpoch: inheritedEpoch,
      relayFocusPrompt: req.relayFocusPrompt,
      relayContextTags: req.relayContextTags ?? [],
    };

    // Increment activeTools synchronously BEFORE parent dies so quiescence cannot trigger prematurely.
    const dispatchRunGen = this.runGeneration;
    this.activeTools += 1;

    const submitStatus = this.toolRunner.submit(job, {
      onWritePending: (submittedJob) => {
        const pendingTags = Array.from(
          new Set([
            'pending_tool',
            submittedJob.toolName,
            ...submittedJob.relayContextTags,
            ...(typeof submittedJob.args.env === 'string'
              ? [submittedJob.args.env.toLowerCase()]
              : []),
          ])
        );

        const pendingEntry = this.blackboard.write({
          epoch: inheritedEpoch,
          type: 'pending_tool',
          content: `在途工具 [${submittedJob.dispatchId}]: ${submittedJob.toolName}(${submittedJob.canonicalArgs})（由 ${submittedJob.originThoughtId} 派发）`,
          tags: pendingTags,
          salience: 0.9,
          createdBy: `tool_runner:${submittedJob.dispatchId}`,
        });

        this.recordTrace({
          type: 'BOARD_WRITE',
          epoch: inheritedEpoch,
          thoughtId: submittedJob.originThoughtId,
          summary: `pending_tool ${pendingEntry.id} [${submittedJob.dispatchId}]: ${submittedJob.toolName}(${truncate(submittedJob.canonicalArgs, 44)})`,
          data: {
            entryId: pendingEntry.id,
            entryType: pendingEntry.type,
            entryEpoch: pendingEntry.epoch,
            currentEpoch: inheritedEpoch,
            staleSource: false,
            dispatchId: submittedJob.dispatchId,
            toolName: submittedJob.toolName,
            tags: pendingEntry.tags,
            salience: pendingEntry.salience,
          },
        });

        return pendingEntry.id;
      },
      onWriteResult: (leaderJob, ok, output, pendingEntryId) => {
        if (this.disposed || dispatchRunGen !== this.runGeneration) return '';
        const latestEpoch = this.blackboard.getEpoch();
        const resultTags = Array.from(
          new Set([
            'tool_result',
            leaderJob.toolName,
            ...leaderJob.relayContextTags,
            ...(typeof leaderJob.args.env === 'string' ? [leaderJob.args.env.toLowerCase()] : []),
          ])
        );

        const boardEntry = this.blackboard.write(
          {
            epoch: latestEpoch,
            type: 'tool_result',
            content: output,
            tags: resultTags,
            salience: ok ? 0.88 : 0.7,
            supersedes: [pendingEntryId],
            createdBy: `tool:${leaderJob.toolName}`,
          },
          (stored) => {
            this.recordTrace({
              type: 'BOARD_WRITE',
              epoch: latestEpoch,
              summary: `tool:${leaderJob.toolName} -> ${stored.id} (supersedes ${pendingEntryId}): "${truncate(output, 58)}"`,
              data: {
                entryId: stored.id,
                entryType: stored.type,
                entryEpoch: stored.epoch,
                currentEpoch: latestEpoch,
                staleSource: false,
                supersedes: [pendingEntryId],
                tags: stored.tags,
                salience: stored.salience,
                toolName: leaderJob.toolName,
                dispatchId: leaderJob.dispatchId,
              },
            });
          }
        );

        return boardEntry.id;
      },
      onComplete: (outcome) => {
        if (this.disposed || dispatchRunGen !== this.runGeneration) return;
        this.handleToolCompletion(outcome, dispatchRunGen);
      },
    });

    if (submitStatus.kind === 'dispatched') {
      this.totalToolsExecuted += 1;
      this.recordTrace({
        type: 'TOOL_DISPATCH',
        epoch: inheritedEpoch,
        thoughtId: parent.id,
        energy: allocated,
        summary: `${parent.id} -> tool:${req.toolName}(${canonicalArgs}) [${dispatchId}, ${effect}, relay E=${allocated}${scaled ? ` scaled from ${req.energy}` : ''}]`,
        data: {
          dispatchId,
          toolName: req.toolName,
          args: req.args,
          canonicalArgs,
          effect,
          pendingEntryId: submitStatus.pendingEntryId,
          originThoughtId: parent.id,
          dispatchedEpoch: inheritedEpoch,
          inheritedFromStaleParent: parentWasStale,
          requestedEnergy: req.energy,
          allocatedEnergy: allocated,
          scaled,
          reallocated,
        },
      });
    } else if (submitStatus.kind === 'dedup_cache') {
      this.totalToolsDeduped += 1;
      this.recordTrace({
        type: 'TOOL_DEDUP',
        epoch: inheritedEpoch,
        thoughtId: parent.id,
        energy: allocated,
        summary: `${parent.id} DEDUP(cache_hit, age=${submitStatus.ageMs}ms) tool:${req.toolName}(${truncate(canonicalArgs, 40)}) -> reuse ${submitStatus.reusedBoardEntryId}`,
        data: {
          dispatchId,
          mode: 'cache_hit',
          toolName: req.toolName,
          canonicalArgs,
          cacheKey: submitStatus.cacheKey,
          reusedBoardEntryId: submitStatus.reusedBoardEntryId,
          ageMs: submitStatus.ageMs,
          allocatedEnergy: allocated,
        },
      });
    } else {
      this.totalToolsDeduped += 1;
      this.recordTrace({
        type: 'TOOL_DEDUP',
        epoch: inheritedEpoch,
        thoughtId: parent.id,
        energy: allocated,
        summary: `${parent.id} DEDUP(in_flight_coalesced -> ${submitStatus.leaderDispatchId}) tool:${req.toolName}(${truncate(canonicalArgs, 40)})`,
        data: {
          dispatchId,
          mode: 'in_flight_coalesced',
          toolName: req.toolName,
          canonicalArgs,
          cacheKey: submitStatus.cacheKey,
          leaderDispatchId: submitStatus.leaderDispatchId,
          pendingEntryId: submitStatus.pendingEntryId,
          allocatedEnergy: allocated,
        },
      });
    }
  }

  private handleToolCompletion(outcome: ToolCompletionOutcome, dispatchRunGen: number): void {
    if (this.disposed || dispatchRunGen !== this.runGeneration) return;
    const { job, ok, durationMs, boardEntryId, supersededPendingId, dedupMode } = outcome;
    const latestEpoch = this.blackboard.getEpoch();

    try {
      if (this.disposed || dispatchRunGen !== this.runGeneration) return;
      const tags = Array.from(
        new Set([
          'tool_result',
          job.toolName,
          ...job.relayContextTags,
          ...(typeof job.args.env === 'string' ? [job.args.env.toLowerCase()] : []),
        ])
      );

      const relayPacket = this.createThoughtPacket({
        parentId: job.originThoughtId,
        rootIntentId: job.rootIntentId,
        enqueuedEpoch: latestEpoch,
        baseEpoch: latestEpoch,
        energy: job.allocatedEnergy,
        focusPrompt: `${job.relayFocusPrompt}（工具 ${job.toolName} 返回已写入黑板 ${boardEntryId}${dedupMode ? `，经单飞复用:${dedupMode}` : ''}）`,
        contextTags: tags,
        pinnedEntryIds: [boardEntryId],
      });

      this.enqueue(relayPacket);

      this.recordTrace({
        type: 'TOOL_DONE',
        epoch: latestEpoch,
        thoughtId: relayPacket.id,
        parentId: job.originThoughtId,
        energy: relayPacket.energy,
        summary: `tool:${job.toolName} done (${durationMs}ms, ${ok ? 'ok' : 'err'}${dedupMode ? `, ${dedupMode}` : ''}) -> relay ${relayPacket.id} (E=${relayPacket.energy}, baseEpoch=${latestEpoch})`,
        data: {
          dispatchId: job.dispatchId,
          toolName: job.toolName,
          originThoughtId: job.originThoughtId,
          durationMs,
          ok,
          boardEntryId,
          ...(supersededPendingId ? { supersededPendingId } : {}),
          ...(dedupMode ? { dedupMode } : {}),
          relayThoughtId: relayPacket.id,
          relayEpoch: latestEpoch,
          relayEnergy: relayPacket.energy,
        },
      });
    } finally {
      // Decrement activeTools AFTER enqueuing relay thought so quiescence cannot trigger prematurely.
      this.activeTools = Math.max(0, this.activeTools - 1);
      if (!this.disposed && dispatchRunGen === this.runGeneration) {
        this.pump();
        this.checkQuiescence();
      }
    }
  }

  private echoSurfaceOutputToBoard(output: SurfaceOutput): void {
    if (!this.echoSurfaceToBoard || this.disposed) return;
    const excerpt = excerptText(output.message, 1200);
    const content = `[已向用户输出 ${output.id} | ${output.urgency}] ${excerpt}`;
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
      focusPrompt: `[静默兜底汇聚] 全网分支已执行完毕，当前 epoch=${epoch} 在最近一次对外汇报之后仍有 ${unsurfacedEvidence.length} 条未汇总的活跃证据（fact/conclusion/tool_result）。严禁再调用任何工具（dispatch_tool）或派生新分支（spawn），请直接基于当前黑板全部最新证据与活跃用户指令，输出一份完整清晰的最终总结 surface（必须设置 urgency: "final", supersedesPrevious: true）。`,
      contextTags: ['resonance', 'quiescence_synthesis', 'conclusion', 'fact', 'tool_result'],
    });

    this.enqueue(synthesisPacket);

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
    if (this.disposed || !this.hasBeenActive || !this.isQuiescent()) return;

    const epoch = this.blackboard.getEpoch();
    if (!this.stoppedEpochs.has(epoch)) {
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

    try {
      this.recordTrace({
        type: 'ENGINE_QUIESCENT',
        epoch: this.blackboard.getEpoch(),
        summary: `all queues empty & 0 in-flight (thoughts=${this.totalThoughtsExecuted}, tools=${this.totalToolsExecuted}, dedup=${this.totalToolsDeduped}, evicted=${this.totalThoughtsEvicted}, energy=${this.totalEnergyInjected}/${this.maxSessionEnergy})`,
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

function excerptText(text: string, maxLen: number): string {
  const clean = text.trim();
  if (clean.length <= maxLen) return clean;
  const headLen = Math.floor(maxLen * 0.68);
  const tailLen = Math.max(80, maxLen - headLen - 24);
  return `${clean.slice(0, headLen)}\n... (中间略 ${clean.length - headLen - tailLen} 字) ...\n${clean.slice(-tailLen)}`;
}
