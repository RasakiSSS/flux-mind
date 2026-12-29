import type {
  SurfaceGateSerializedState,
  SurfaceBlockedRecord,
  SurfaceDecision,
  SurfaceOutput,
  SurfaceRequest,
  SurfaceUrgency,
} from './types.js';

export interface SurfaceGateOptions {
  dedupWindowMs?: number;
  similarityThreshold?: number;
  debounceWindowMs?: number;
  mergeSimilarityThreshold?: number;
  getCurrentEpoch?: () => number;
  onSurface?: (output: SurfaceOutput) => void;
}

interface RecentSurfaceRecord {
  outputId: string;
  epoch: number;
  urgency: SurfaceUrgency;
  normalized: string;
  timestamp: number;
}

function normalizeMessage(text: string): string {
  return text.trim().replace(/\s+/g, ' ').toLowerCase();
}

function buildBigrams(text: string): Map<string, number> {
  const compact = text.replace(/\s+/g, '');
  const counts = new Map<string, number>();
  if (compact.length < 2) {
    if (compact.length === 1) counts.set(compact, 1);
    return counts;
  }
  for (let i = 0; i < compact.length - 1; i += 1) {
    const gram = compact.slice(i, i + 2);
    counts.set(gram, (counts.get(gram) ?? 0) + 1);
  }
  return counts;
}

export function bigramDiceSimilarity(a: string, b: string): number {
  if (a === b) return 1;
  if (!a || !b) return 0;

  const gramsA = buildBigrams(a);
  const gramsB = buildBigrams(b);

  let totalA = 0;
  for (const count of gramsA.values()) totalA += count;
  let totalB = 0;
  for (const count of gramsB.values()) totalB += count;
  if (totalA === 0 || totalB === 0) return 0;

  let intersection = 0;
  for (const [gram, countA] of gramsA.entries()) {
    const countB = gramsB.get(gram);
    if (countB !== undefined) {
      intersection += Math.min(countA, countB);
    }
  }

  return (2 * intersection) / (totalA + totalB);
}

/**
 * Fraction of bigrams in `candidate` that do not appear in `previous`.
 */
function novelBigramRatio(candidate: string, previous: string): number {
  if (candidate === previous) return 0;
  const gramsNew = buildBigrams(candidate);
  const gramsPrev = buildBigrams(previous);

  let totalNew = 0;
  let novelCount = 0;
  for (const [gram, countNew] of gramsNew.entries()) {
    totalNew += countNew;
    const countPrev = gramsPrev.get(gram) ?? 0;
    if (countNew > countPrev) {
      novelCount += countNew - countPrev;
    }
  }
  return totalNew === 0 ? 0 : novelCount / totalNew;
}

type Settle = (decision: SurfaceDecision) => void;
interface Candidate {
  req: SurfaceRequest;
  settle: Settle;
  timer: ReturnType<typeof setTimeout>;
}

export class SurfaceGate {
  private readonly pending = new Set<Candidate>();
  private readonly debounceWindowMs: number;
  private readonly mergeSimilarityThreshold: number;
  private readonly getCurrentEpoch?: () => number;
  private readonly dedupWindowMs: number;
  private readonly similarityThreshold: number;
  private readonly onSurface?: (output: SurfaceOutput) => void;
  private readonly passedOutputs: SurfaceOutput[] = [];
  private readonly blockedRecords: SurfaceBlockedRecord[] = [];
  private readonly recentWindow: RecentSurfaceRecord[] = [];
  private seq = 0;

  constructor(options: SurfaceGateOptions = {}) {
    this.dedupWindowMs = options.dedupWindowMs ?? 8000;
    this.similarityThreshold = options.similarityThreshold ?? 0.8;
    this.onSurface = options.onSurface;
    this.debounceWindowMs = options.debounceWindowMs ?? 300;
    this.mergeSimilarityThreshold = options.mergeSimilarityThreshold ?? 0.55;
    this.getCurrentEpoch = options.getCurrentEpoch;
  }

  exportState(): SurfaceGateSerializedState {
    return structuredClone({ seq: this.seq, passed: this.passedOutputs, blocked: this.blockedRecords });
  }

  importState(state: SurfaceGateSerializedState): void {
    this.cancelAll();
    this.recentWindow.length = this.passedOutputs.length = this.blockedRecords.length = 0;
    this.seq = Math.max(0, state.seq ?? 0);
    for (const output of structuredClone(state.passed)) {
      this.passedOutputs.push(output);
      this.seq = Math.max(this.seq, Number(/^(?:surf_|S)(\d+)$/.exec(output.id)?.[1] ?? 0));
    }
    if (!Number.isSafeInteger(this.seq) || this.seq >= Number.MAX_SAFE_INTEGER) throw new Error('Invalid surface sequence');
    for (const record of structuredClone(state.blocked)) this.blockedRecords.push(record);
  }

  getPendingCount(): number { return this.pending.size; }

  private reject(req: SurfaceRequest, settle: Settle, detail: string): void {
    const record: SurfaceBlockedRecord = {
      thoughtId: req.thoughtId, baseEpoch: req.baseEpoch, currentEpoch: req.currentEpoch,
      message: req.message.trim(), urgency: req.urgency ?? 'milestone',
      reason: 'debounced_merged', detail, timestamp: Date.now(),
    };
    this.blockedRecords.push(record);
    settle({ passed: false, record });
  }

  private finish(candidate: Candidate, cancel = false): void {
    if (!this.pending.delete(candidate)) return;
    clearTimeout(candidate.timer);
    const { req, settle } = candidate;
    if (cancel) this.reject(req, settle, 'cancelled');
    else settle(this.evaluate({ ...req, currentEpoch: this.getCurrentEpoch?.() ?? req.currentEpoch }));
  }

  flushAll(): void { for (const item of [...this.pending]) this.finish(item); }
  cancelAll(): void { for (const item of [...this.pending]) this.finish(item, true); }

  evaluateAsync(req: SurfaceRequest, options?: { concurrentActive?: boolean }): Promise<SurfaceDecision> {
    return new Promise(resolve => this.submit(req, !!options?.concurrentActive, resolve));
  }

  // A synchronous callback lets the scheduler commit a flush before announcing quiescence.
  submit(req: SurfaceRequest, concurrent: boolean, settle: Settle): void {
    if (!concurrent || this.debounceWindowMs <= 0 || req.urgency === 'stream_chunk') {
      settle(this.evaluate(req));
      return;
    }
    const blocked = this.decide(req, false);
    if (blocked) return settle(blocked);
    const normalized = normalizeMessage(req.message);
    for (const item of this.pending) {
      const prev = item.req;
      if (prev.currentEpoch !== req.currentEpoch || prev.thoughtId === req.thoughtId) continue;
      const similar = bigramDiceSimilarity(normalized, normalizeMessage(prev.message));
      const bothFinal = req.urgency === 'final' && prev.urgency === 'final';
      if (similar < this.mergeSimilarityThreshold && !(bothFinal && similar >= 0.4)) continue;
      const score = Number(req.urgency === 'final') - Number(prev.urgency === 'final') ||
        (req.confidence ?? 0.85) - (prev.confidence ?? 0.85) ||
        buildBigrams(normalized).size - buildBigrams(normalizeMessage(prev.message)).size;
      if (score <= 0) return this.reject(req, settle, 'merged into ' + prev.thoughtId);
      const loser = item.settle;
      Object.assign(item, { req, settle });
      return this.reject(prev, loser, 'merged into ' + req.thoughtId);
    }
    const timer = setTimeout(() => this.finish(candidate), this.debounceWindowMs);
    const candidate = { req, settle, timer };
    this.pending.add(candidate);
  }

  evaluate(req: SurfaceRequest): SurfaceDecision {
    return this.decide(req, true)!;
  }

  private decide(req: SurfaceRequest, commit: boolean): SurfaceDecision | undefined {
    const now = Date.now();
    const trimmed = req.message.trim();
    const urgency: SurfaceUrgency = req.urgency ?? 'milestone';
    const supersedesPrevious = req.supersedesPrevious === true;

    if (req.baseEpoch < req.currentEpoch) {
      const record: SurfaceBlockedRecord = {
        thoughtId: req.thoughtId,
        baseEpoch: req.baseEpoch,
        currentEpoch: req.currentEpoch,
        message: trimmed,
        urgency,
        reason: 'stale_epoch',
        detail: `stale epoch (baseEpoch=${req.baseEpoch} < currentEpoch=${req.currentEpoch})`,
        timestamp: now,
      };
      this.blockedRecords.push(record);
      return { passed: false, record };
    }

    if (!trimmed) {
      const record: SurfaceBlockedRecord = {
        thoughtId: req.thoughtId,
        baseEpoch: req.baseEpoch,
        currentEpoch: req.currentEpoch,
        message: trimmed,
        urgency,
        reason: 'empty_message',
        detail: 'surface message is empty',
        timestamp: now,
      };
      this.blockedRecords.push(record);
      return { passed: false, record };
    }

    // Prune expired entries outside the short dedup window.
    const cutoff = now - this.dedupWindowMs;
    while (this.recentWindow.length > 0 && (this.recentWindow[0]?.timestamp ?? 0) < cutoff) {
      this.recentWindow.shift();
    }

    const normalized = normalizeMessage(trimmed);
    let upgradedFrom: string | undefined;
    let breakoutReason: string | undefined;

    for (const prev of this.recentWindow) {
      const similarity = bigramDiceSimilarity(normalized, prev.normalized);
      if (similarity < this.similarityThreshold) {
        continue;
      }

      const sameEpoch = prev.epoch === req.currentEpoch;
      const exactSame = normalized === prev.normalized;
      const novelRatio = novelBigramRatio(normalized, prev.normalized);
      const lengthGrowth = prev.normalized.length > 0 ? normalized.length / prev.normalized.length : 1;

      // Allow same-epoch breakthrough when upgrading to `final` or carrying explicit/substantial increment.
      let canBreakout = false;
      let reasonTag: string | undefined;

      if (sameEpoch && !exactSame) {
        if (urgency === 'final' && prev.urgency !== 'final') {
          canBreakout = true;
          reasonTag = `urgency_upgrade(${prev.urgency}->final)`;
        } else if (supersedesPrevious && (novelRatio >= 0.12 || lengthGrowth >= 1.1)) {
          canBreakout = true;
          reasonTag = `supersedes_previous(novel=${novelRatio.toFixed(2)}, growth=${lengthGrowth.toFixed(2)}x)`;
        } else if (lengthGrowth >= 1.25 && novelRatio >= 0.2) {
          canBreakout = true;
          reasonTag = `incremental_expansion(novel=${novelRatio.toFixed(2)}, growth=${lengthGrowth.toFixed(2)}x)`;
        }
      }

      if (canBreakout) {
        upgradedFrom = prev.outputId;
        breakoutReason = reasonTag;
        continue;
      }

      const record: SurfaceBlockedRecord = {
        thoughtId: req.thoughtId,
        baseEpoch: req.baseEpoch,
        currentEpoch: req.currentEpoch,
        message: trimmed,
        urgency,
        reason: 'duplicate_window',
        detail: `similar to ${prev.outputId} (similarity=${similarity.toFixed(2)} >= ${this.similarityThreshold}) within ${this.dedupWindowMs}ms`,
        timestamp: now,
      };
      this.blockedRecords.push(record);
      return { passed: false, record };
    }

    if (!commit) return undefined;
    this.seq += 1;
    const output: SurfaceOutput = {
      id: `surf_${this.seq}`,
      thoughtId: req.thoughtId,
      baseEpoch: req.baseEpoch,
      epoch: req.currentEpoch,
      message: trimmed,
      confidence: req.confidence ?? 0.85,
      tags: req.tags ?? [],
      urgency,
      supersedesPrevious,
      ...(upgradedFrom ? { upgradedFrom } : {}),
      ...(breakoutReason ? { breakoutReason } : {}),
      ...(req.assets ? { assets: req.assets } : {}),
      ...(req.reasoning ? { reasoning: req.reasoning } : {}),
      timestamp: now,
    };

    this.passedOutputs.push(output);
    this.recentWindow.push({
      outputId: output.id,
      epoch: output.epoch,
      urgency: output.urgency,
      normalized,
      timestamp: now,
    });

    this.onSurface?.(output);
    return { passed: true, output };
  }

  getPassedOutputs(): SurfaceOutput[] {
    return [...this.passedOutputs];
  }

  getBlockedRecords(): SurfaceBlockedRecord[] {
    return [...this.blockedRecords];
  }
}
