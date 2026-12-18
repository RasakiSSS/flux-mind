import fs from 'node:fs';
import { Blackboard } from './blackboard.js';
import { bigramDiceSimilarity, SurfaceGate } from './gate.js';
import { ResonanceEngine } from './resonance.js';
import { canonicalizeArgs, ToolRegistry } from './tools.js';
import type {
  BlackboardEntry,
  BlackboardEntryType,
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
  ENGINE_QUIESCENT: `${ANSI.bold}${ANSI.brightCyan}`,
};

const CONTROL_PLANE_ENTRY_TYPES = new Set<BlackboardEntryType>([
  'root_intent',
  'user_impulse',
  'steering_summary',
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
      this.inFlightMap.delete(job.cacheKey);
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
      this.inFlightMap.delete(job.cacheKey);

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
  resonanceEnergyPool?: number;
  resonanceRules?: ResonanceRule[];
  enableQuiescenceGuard?: boolean;
  quiescenceGuardEnergy?: number;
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
  private readonly maxSessionEnergy: number;
  private readonly thoughtDedupThreshold: number;
  private readonly enableQuiescenceGuard: boolean;
  private readonly quiescenceGuardEnergy: number;
  private readonly maxQueueEpochLag: number;
  private readonly impulseDedupWindowMs: number;
  private readonly traceFilePath: string | null;
  private readonly quiet: boolean;
  private readonly onTrace?: (event: TraceEvent) => void;
  private readonly onLogLine?: (formattedLine: string, event: TraceEvent) => void;

  private readonly startedAt = Date.now();
  private readonly queue: QueuedThought[] = [];
  private readonly activeThoughtMap = new Map<string, ThoughtPacket>();
  private readonly recentFocusByEpoch = new Map<
    number,
    Array<{ thoughtId: string; normalized: string; raw: string }>
  >();
  private readonly entryWriteSeq = new Map<string, number>();
  private readonly lastSurfacePassSeqByEpoch = new Map<number, number>();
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
    this.maxSessionEnergy = Math.max(this.eMin, options.maxSessionEnergy ?? 500);
    this.thoughtDedupThreshold = options.thoughtDedupThreshold ?? 0.85;
    this.enableQuiescenceGuard = options.enableQuiescenceGuard === true;
    this.quiescenceGuardEnergy = Math.max(this.cThink, options.quiescenceGuardEnergy ?? 20);
    this.maxQueueEpochLag = Math.max(1, options.maxQueueEpochLag ?? 2);
    this.impulseDedupWindowMs = Math.max(0, options.impulseDedupWindowMs ?? 60_000);
    this.resonanceEnergyPool = Math.max(0, options.resonanceEnergyPool ?? 120);
    this.traceFilePath = options.traceFilePath === undefined ? 'trace.jsonl' : options.traceFilePath;
    this.quiet = options.quiet === true;
    this.onTrace = options.onTrace;
    this.onLogLine = options.onLogLine;

    this.blackboard = new Blackboard({
      halfLifeMs: options.halfLifeMs ?? 30_000,
      maxPinnedImpulses: options.maxPinnedImpulses ?? 5,
    });
    this.gate = new SurfaceGate({
      dedupWindowMs: options.dedupWindowMs ?? 8000,
      onSurface: options.onSurface,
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
      this.monotonicSeq += 1;
      this.entryWriteSeq.set(entry.id, this.monotonicSeq);
      this.resonance.evaluate(entry, activeEntries);
    });
  }

  getEnergyLedger(): EngineEnergyLedger {
    return {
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
    const cleanPrompt = prompt.trim();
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

    if (initialEnergy < this.eMin) {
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

    const grantedEnergy = this.allocateSessionEnergy(initialEnergy, 'root_intent', {
      rootIntentId,
    });
    if (grantedEnergy < this.eMin) {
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
        requestedEnergy: initialEnergy,
        allocatedEnergy: packet.energy,
        scaled: false,
        focusPrompt: packet.focusPrompt,
      },
    });

    this.pump();
    return rootIntentId;
  }

  injectUserInput(text: string, energy = this.defaultImpulseEnergy): InjectUserInputResult {
    const cleanText = text.trim();
    if (!cleanText) {
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }

    if (!this.currentRootIntentId) {
      this.startIntent(cleanText, Math.max(energy, 100));
      return { epoch: this.blackboard.getEpoch(), deduplicated: false };
    }

    const currentEpoch = this.blackboard.getEpoch();
    const normalized = normalizePrompt(cleanText);
    const now = Date.now();

    // Idempotent duplicate impulse check: active user_impulse match OR identical to latest impulse within window.
    const activeMatch = this.blackboard
      .getActiveEntries()
      .find((e) => e.type === 'user_impulse' && normalizePrompt(e.content) === normalized);
    const latestRecorded = this.recentImpulses[this.recentImpulses.length - 1];
    const recentMatch =
      latestRecorded &&
      latestRecorded.normalized === normalized &&
      now - latestRecorded.timestamp <= this.impulseDedupWindowMs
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
          energy,
          summary: `epoch ${previousEpoch} -> ${newEpoch} | user_impulse="${truncate(cleanText, 64)}"`,
          data: {
            previousEpoch,
            newEpoch,
            userText: cleanText,
            requestedEnergy: energy,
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

    const grantedEnergy =
      energy >= this.eMin
        ? this.allocateSessionEnergy(energy, 'user_impulse', {
            newEpoch,
            userText: cleanText,
            impulseEntryId: impulseEntry.id,
          })
        : 0;

    if (energy < this.eMin) {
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

    if (grantedEnergy < this.eMin) {
      // Session budget capped: blackboard already updated, refuse extra steering thought spawn.
      return { epoch: newEpoch, deduplicated: false };
    }

    const steeringPacket = this.createThoughtPacket({
      parentId: null,
      rootIntentId: this.currentRootIntentId,
      enqueuedEpoch: newEpoch,
      baseEpoch: newEpoch,
      energy: grantedEnergy,
      focusPrompt: `用户刚刚插入新指令（epoch=${newEpoch}）：“${cleanText}”。请立即校准全局排查方向：评估并废止过时假设，调度符合新指令的工具或子念头。`,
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
    if (!this.currentRootIntentId) return;

    const epoch = this.blackboard.getEpoch();
    const desired = Math.floor(rule.triggerEnergy);

    if (desired < this.eMin || this.resonanceEnergyPool < this.eMin) {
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

    const poolGrant = Math.min(desired, this.resonanceEnergyPool);
    const sessionGrant = this.allocateSessionEnergy(poolGrant, 'resonance', {
      ruleId: rule.id,
      triggerEntryId: triggerEntry.id,
    });
    if (sessionGrant < this.eMin) {
      return;
    }

    this.resonanceEnergyPool -= sessionGrant;
    this.resonanceEnergyUsed += sessionGrant;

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

    for (const prev of list) {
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
    this.activeThoughts += 1;
    let thoughtStartedAt = Date.now();
    let actions: ThoughtAction[] = [];
    let inferError: string | null = null;
    let remainingEnergy = Math.max(0, packet.energy - this.cThink);
    let allocatedTotal = 0;
    let usedFallbackParse = false;

    try {
      this.totalThoughtsExecuted += 1;
      this.activeThoughtMap.set(packet.id, packet);
      thoughtStartedAt = Date.now();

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

      try {
        // Strictly one-shot LLM inference: never await child thoughts or tools inside a Thought.
        actions = await this.provider.infer(packet, slice, toolDescriptors);
      } catch (err) {
        inferError = err instanceof Error ? err.message : String(err);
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
      inferError = unexpectedErr instanceof Error ? unexpectedErr.message : String(unexpectedErr);
      remainingEnergy = 0;
      allocatedTotal = 0;
      this.totalThoughtErrors += 1;
      const errDurationMs = Date.now() - thoughtStartedAt;
      try {
        this.recordTrace({
          type: 'THOUGHT_ERROR',
          epoch: this.blackboard.getEpoch(),
          thoughtId: packet.id,
          parentId: packet.parentId,
          energy: 0,
          summary: `${packet.id} runtime error (${errDurationMs}ms, E:${packet.energy}->0): ${truncate(inferError, 72)}`,
          data: {
            baseEpoch: packet.baseEpoch,
            currentEpoch: this.blackboard.getEpoch(),
            initialEnergy: packet.energy,
            durationMs: errDurationMs,
            error: inferError,
          },
        });
      } catch {
        // Isolate trace sink failures on error path.
      }
    } finally {
      // One-shot termination: ALWAYS release core concurrency slots BEFORE side-effectful tracing.
      const durationMs = Date.now() - thoughtStartedAt;
      this.activeThoughtMap.delete(packet.id);
      this.activeThoughts = Math.max(0, this.activeThoughts - 1);

      try {
        this.recordTrace({
          type: 'THOUGHT_DIE',
          epoch: this.blackboard.getEpoch(),
          thoughtId: packet.id,
          parentId: packet.parentId,
          energy: remainingEnergy,
          summary: `${packet.id} die (${durationMs}ms, E:${packet.energy}->rem:${remainingEnergy}->alloc:${allocatedTotal}, actions=${actions.length}${inferError ? ', ERROR' : ''})`,
          data: {
            baseEpoch: packet.baseEpoch,
            currentEpoch: this.blackboard.getEpoch(),
            initialEnergy: packet.energy,
            thinkCost: inferError ? packet.energy : this.cThink,
            remainingEnergy,
            allocatedEnergy: allocatedTotal,
            actionCount: actions.length,
            durationMs,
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
      if (!Number.isFinite(req.energy) || req.energy <= 0) {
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
      candidates.push({ req, originalIndex: i });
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
    }> = [];

    let reallocated = false;

    while (survivors.length > 0) {
      if (remainingEnergy < this.eMin) {
        for (const item of survivors) {
          const target = item.req.type === 'spawn' ? item.req.focusPrompt : item.req.toolName;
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
        for (const item of survivors) {
          const allocated = Math.floor(item.req.energy);
          if (allocated < this.eMin) {
            const target = item.req.type === 'spawn' ? item.req.focusPrompt : item.req.toolName;
            this.recordTrace({
              type: 'ENERGY_DROP',
              epoch: currentEpoch,
              thoughtId: parent.id,
              energy: allocated,
              summary: `${parent.id} dropped ${item.req.type} "${truncate(target, 36)}" (req=${item.req.energy}, alloc=${allocated} < E_min=${this.eMin}, rem=${remainingEnergy})`,
              data: {
                kind: item.req.type,
                target,
                requestedEnergy: item.req.energy,
                allocatedEnergy: allocated,
                remainingEnergy,
                eMin: this.eMin,
                scaled: false,
                reallocated,
                reason: 'below_E_min',
              },
            });
          } else {
            accepted.push({
              req: item.req,
              originalIndex: item.originalIndex,
              allocated,
              scaled: false,
              reallocated,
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
          summary: `${child.id} <- ${parent.id} (E=${allocated}${scaled ? ` scaled from ${req.energy}` : item.reallocated ? ' greedy-kept' : ''}, baseEpoch=${inheritedEpoch}${parentWasStale ? ', upgraded' : ''}) "${truncate(child.focusPrompt, 46)}"`,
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
        this.handleToolCompletion(outcome);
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

  private handleToolCompletion(outcome: ToolCompletionOutcome): void {
    const { job, ok, durationMs, boardEntryId, supersededPendingId, dedupMode } = outcome;
    const latestEpoch = this.blackboard.getEpoch();

    try {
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
      this.pump();
      this.checkQuiescence();
    }
  }

  private tryFireQuiescenceGuard(): boolean {
    if (!this.enableQuiescenceGuard || !this.currentRootIntentId) return false;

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
    if (this.resonanceEnergyPool < this.cThink) return false;

    const desired = Math.min(this.quiescenceGuardEnergy, this.resonanceEnergyPool);
    const sessionGrant = this.allocateSessionEnergy(desired, 'resonance', {
      ruleId: 'quiescence_synthesis',
      epoch,
      unsurfacedCount: unsurfacedEvidence.length,
    });
    if (sessionGrant < this.cThink) return false;

    this.quiescenceGuardFiredEpochs.add(epoch);
    this.resonanceEnergyPool -= sessionGrant;
    this.resonanceEnergyUsed += sessionGrant;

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
    if (!this.hasBeenActive || !this.isQuiescent()) return;

    // Universal Quiescence-Guard: prevent high-value conclusions from dying silently on the blackboard.
    if (this.tryFireQuiescenceGuard()) {
      return;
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

    this.traceEvents.push(event);

    const formatted = formatTraceLine(event);
    if (this.onLogLine) {
      this.onLogLine(formatted, event);
    } else if (!this.quiet) {
      console.log(formatted);
    }

    this.onTrace?.(event);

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

function truncate(text: string, maxLen: number): string {
  const oneLine = text.replace(/\s+/g, ' ').trim();
  if (oneLine.length <= maxLen) return oneLine;
  return `${oneLine.slice(0, maxLen - 1)}…`;
}
