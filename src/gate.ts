import type {
  SurfaceBlockedRecord,
  SurfaceDecision,
  SurfaceOutput,
  SurfaceRequest,
  SurfaceUrgency,
} from './types.js';

export interface SurfaceGateOptions {
  dedupWindowMs?: number;
  similarityThreshold?: number;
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

export class SurfaceGate {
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
  }

  evaluate(req: SurfaceRequest): SurfaceDecision {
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
