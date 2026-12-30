import type { AssetKind, AssetRef, BlackboardEntry, BlackboardSerializedState, BlackboardWriteInput } from './types.js';

export interface BlackboardOptions {
  halfLifeMs?: number;
  salienceFloor?: number;
  maxPinnedImpulses?: number;
  maxUnpinnedToolResultChars?: number;
  maxPinnedSurfaceLogs?: number;
}

export type BlackboardWriteListener = (
  entry: BlackboardEntry,
  activeEntries: BlackboardEntry[]
) => void;

function normalizeTags(tags?: string[]): string[] {
  if (!tags || tags.length === 0) return [];
  const seen = new Set<string>();
  const out: string[] = [];
  for (const raw of tags) {
    const clean = raw.trim().toLowerCase();
    if (clean && !seen.has(clean)) {
      seen.add(clean);
      out.push(clean);
    }
  }
  return out;
}

export function sanitizeAssets(assets?: AssetRef[]): AssetRef[] | undefined {
  if (!Array.isArray(assets)) return undefined;
  const result = new Map<string, AssetRef>();
  for (const raw of assets) {
    if (!raw || typeof raw !== 'object') continue;
    const id = typeof raw.id === 'string' ? raw.id.trim() : '';
    const kind = raw.kind;
    if (!id || (kind !== 'image' && kind !== 'audio' && kind !== 'file')) continue;
    const asset: AssetRef = result.get(id) ?? { id, kind: kind as AssetKind };
    if (typeof raw.mimeType === 'string' && raw.mimeType.trim()) asset.mimeType ??= raw.mimeType.trim();
    if (typeof raw.label === 'string' && raw.label.trim()) asset.label ??= raw.label.trim();
    if (typeof raw.byteLength === 'number' && Number.isFinite(raw.byteLength) && raw.byteLength >= 0) {
      asset.byteLength ??= Math.floor(raw.byteLength);
    }
    if (typeof raw.url === 'string' && raw.url) {
      if (raw.url.startsWith('data:') || raw.url.length > 512) asset.byteLength ??= raw.url.length;
      else asset.url ??= raw.url;
    }
    result.set(id, asset);
  }
  return result.size ? [...result.values()] : undefined;
}

function normalizeSupersedes(supersedes?: string | string[]): string[] | undefined {
  if (!supersedes) return undefined;
  const list = Array.isArray(supersedes) ? supersedes : [supersedes];
  const seen = new Set<string>();
  const cleaned: string[] = [];
  for (const raw of list) {
    const s = raw.trim();
    if (s && !seen.has(s)) {
      seen.add(s);
      cleaned.push(s);
    }
  }
  return cleaned.length > 0 ? cleaned : undefined;
}

function clamp(value: number, min: number, max: number): number {
  if (!Number.isFinite(value)) return min;
  return Math.min(max, Math.max(min, value));
}

function cloneEntry(entry: BlackboardEntry): BlackboardEntry {
  return {
    ...entry,
    tags: [...entry.tags],
    ...(entry.assets ? { assets: sanitizeAssets(entry.assets) ?? [] } : {}),
    ...(entry.supersedes ? { supersedes: [...entry.supersedes] } : {}),
  };
}

export class Blackboard {
  private epoch = 1;
  private writeSeq = 0;
  private readonly entrySeqMap = new Map<string, number>();
  private seq = 0;
  private readonly halfLifeMs: number;
  private readonly salienceFloor: number;
  private readonly maxPinnedImpulses: number;
  private readonly maxUnpinnedToolResultChars: number;
  private readonly maxPinnedSurfaceLogs: number;
  private readonly entries: BlackboardEntry[] = [];
  private readonly entryMap = new Map<string, BlackboardEntry>();
  private readonly supersededIds = new Set<string>();
  private readonly writeListeners = new Set<BlackboardWriteListener>();

  constructor(options: BlackboardOptions = {}) {
    this.halfLifeMs = Math.max(1000, options.halfLifeMs ?? 30_000);
    this.salienceFloor = clamp(options.salienceFloor ?? 0.05, 0.01, 0.5);
    this.maxPinnedImpulses = Math.max(1, options.maxPinnedImpulses ?? 6);
    this.maxPinnedSurfaceLogs = Math.max(0, options.maxPinnedSurfaceLogs ?? 3);
    this.maxUnpinnedToolResultChars = Math.max(0, Math.floor(options.maxUnpinnedToolResultChars ?? 1600));
  }

  exportState(): BlackboardSerializedState {
    return {
      version: 1,
      epoch: this.epoch,
      seq: this.seq,
      entries: this.getAllEntries(),
      supersededIds: this.getSupersededIds(),
    };
  }

  importState(state: BlackboardSerializedState): void {
    if (!state || typeof state !== 'object' || !Array.isArray(state.entries) ||
        state.version !== 1 || !Array.isArray(state.supersededIds)) {
      throw new Error('Invalid blackboard state: expected version 1 with entries and supersededIds arrays.');
    }
    if (!Number.isInteger(state.epoch) || state.epoch < 1) {
      throw new Error('Invalid blackboard epoch: expected a positive integer.');
    }

    // Stage the replacement before mutating the live board. Hydration emits no writes.
    const restored = new Map<string, BlackboardEntry>();
    let maxNumericBbId = 0;
    for (const entry of state.entries) {
      if (!entry || typeof entry.id !== 'string' || !entry.id.trim() || !Array.isArray(entry.tags)) {
        throw new Error('Invalid blackboard entry: expected an ID and tags.');
      }
      if (restored.has(entry.id)) throw new Error('Duplicate blackboard entry ID: ' + entry.id);
      restored.set(entry.id, cloneEntry({ ...entry, assets: sanitizeAssets(entry.assets) }));
      const match = /^bb_(\d+)$/.exec(entry.id);
      if (match) maxNumericBbId = Math.max(maxNumericBbId, Number(match[1]));
    }

    this.entries.length = 0;
    this.entryMap.clear();
    this.writeSeq = 0;
    this.entrySeqMap.clear();
    this.supersededIds.clear();
    for (const [id, entry] of restored) {
      this.entries.push(entry);
      this.entryMap.set(id, entry);
      this.entrySeqMap.set(id, ++this.writeSeq);
    }
    for (const id of state.supersededIds) {
      if (this.entryMap.has(id)) this.supersededIds.add(id);
    }
    this.epoch = state.epoch;
    this.seq = Math.max(Number.isFinite(state.seq) ? Math.floor(state.seq) : 0, maxNumericBbId);
  }

  getLatestWriteSeq(): number {
    return this.writeSeq;
  }

  getEntriesSince(afterSeq: number): Array<{ seq: number; entry: BlackboardEntry }> {
    const result = [];
    for (let i = Math.max(0, Math.floor(afterSeq)); i < this.entries.length; i++) {
      const entry = this.entries[i]!;
      const seq = this.entrySeqMap.get(entry.id)!;
      if (seq > afterSeq && !this.isSuperseded(entry.id)) {
        result.push({ seq, entry: cloneEntry(entry) });
      }
    }
    return result;
  }

  getHalfLifeMs(): number {
    return this.halfLifeMs;
  }

  getEpoch(): number {
    return this.epoch;
  }

  bumpEpoch(): number {
    this.epoch += 1;
    return this.epoch;
  }

  onWrite(listener: BlackboardWriteListener): () => void {
    this.writeListeners.add(listener);
    return () => {
      this.writeListeners.delete(listener);
    };
  }

  write(
    input: BlackboardWriteInput,
    onStored?: (entry: BlackboardEntry) => void
  ): BlackboardEntry {
    let id: string;
    if (input.id !== undefined) {
      const explicitId = input.id.trim();
      if (!explicitId) {
        throw new Error('Blackboard entry id must be a non-empty string.');
      }
      if (this.entryMap.has(explicitId)) {
        throw new Error(`Duplicate blackboard entry id "${explicitId}" rejected.`);
      }
      id = explicitId;
    } else {
      do {
        this.seq += 1;
        id = `bb_${this.seq}`;
      } while (this.entryMap.has(id));
    }

    const rawSupersedes: string[] = [];
    if (input.supersedes) {
      if (Array.isArray(input.supersedes)) rawSupersedes.push(...input.supersedes);
      else rawSupersedes.push(input.supersedes);
    }

    // Automatically supersede previous active steering_summary or plan_anchor entries when a new one is written.
    if (input.type === 'steering_summary' || input.type === 'plan_anchor') {
      for (const prev of this.entries) {
        if (prev.type === input.type && !this.supersededIds.has(prev.id)) {
          rawSupersedes.push(prev.id);
        }
      }
    }

    const supersedes = normalizeSupersedes(rawSupersedes);
    const defaultSalience =
      input.type === 'root_intent' || input.type === 'user_impulse'
        ? 1.0
        : input.type === 'steering_summary'
          ? 0.98
          : input.type === 'plan_anchor'
            ? 0.97
            : input.type === 'system_error'
              ? 0.94
              : input.type === 'surface_log'
                ? 0.92
                : input.type === 'pending_tool'
                  ? 0.9
                  : input.type === 'tool_result' ? 0.68 : 0.78;

    const entry: BlackboardEntry = {
      id,
      epoch: input.epoch ?? this.epoch,
      type: input.type,
      content: input.type === 'tool_result' ? input.content : input.content.trim(),
      tags: normalizeTags(input.tags),
      salience: clamp(input.salience ?? defaultSalience, this.salienceFloor, 1.0),
      ...(supersedes ? { supersedes } : {}),
      createdBy: input.createdBy,
      timestamp: input.timestamp ?? Date.now(),
      ...(input.assets ? { assets: sanitizeAssets(input.assets) } : {}),
    };

    this.entries.push(entry);
    this.entryMap.set(entry.id, entry);
    this.writeSeq += 1;
    this.entrySeqMap.set(entry.id, this.writeSeq);

    if (supersedes) {
      for (const targetId of supersedes) {
        this.supersededIds.add(targetId);
      }
    }

    const safeCopy = cloneEntry(entry);
    onStored?.(safeCopy);

    if (this.writeListeners.size > 0) {
      const baseActiveEntries = this.entries.filter(
        (candidate) => !this.supersededIds.has(candidate.id)
      );
      for (const listener of this.writeListeners) {
        try {
          listener(cloneEntry(entry), baseActiveEntries.map(cloneEntry));
        } catch {
          // Isolate listener errors so one faulty subscriber cannot break others.
        }
      }
    }

    return cloneEntry(entry);
  }

  isSuperseded(id: string): boolean {
    return this.supersededIds.has(id);
  }

  markSuperseded(id: string): BlackboardEntry | null {
    const entry = this.entryMap.get(id);
    if (!entry || this.supersededIds.has(id)) {
      return null;
    }
    this.supersededIds.add(id);
    return cloneEntry(entry);
  }

  getSupersededIds(): string[] {
    return Array.from(this.supersededIds);
  }

  getEntry(id: string): BlackboardEntry | undefined {
    const entry = this.entryMap.get(id);
    return entry ? cloneEntry(entry) : undefined;
  }

  getAllEntries(): BlackboardEntry[] {
    return this.entries.map(cloneEntry);
  }

  getActiveEntries(): BlackboardEntry[] {
    return this.entries
      .filter((entry) => !this.supersededIds.has(entry.id))
      .map(cloneEntry);
  }

  getActiveUserImpulses(limit = this.maxPinnedImpulses): BlackboardEntry[] {
    const impulses = this.entries.filter(
      (entry) => entry.type === 'user_impulse' && !this.supersededIds.has(entry.id)
    );
    const sliced = impulses.length <= limit ? impulses : impulses.slice(-limit);
    return sliced.map(cloneEntry);
  }

  getLatestUserImpulse(): BlackboardEntry | undefined {
    const activeImpulses = this.getActiveUserImpulses(1);
    return activeImpulses[activeImpulses.length - 1];
  }

  /**
   * Computes dynamic wall-clock exponential half-life salience without mutating stored baselines.
   */
  getEffectiveSalience(entry: BlackboardEntry, now = Date.now()): number {
    if (entry.type === 'root_intent') return 1.0;
    if (entry.type === 'user_impulse' && !this.supersededIds.has(entry.id)) return 1.0;
    if (entry.type === 'steering_summary' && !this.supersededIds.has(entry.id)) {
      return Math.max(0.95, entry.salience);
    }
    if (entry.type === 'plan_anchor' && !this.supersededIds.has(entry.id)) {
      return Math.max(0.96, entry.salience);
    }
    if (entry.type === 'pending_tool' && !this.supersededIds.has(entry.id)) {
      return entry.salience;
    }

    const elapsedMs = Math.max(0, now - entry.timestamp);
    const decayed = entry.salience * Math.pow(0.5, elapsedMs / this.halfLifeMs);
    return Math.max(this.salienceFloor, Number(decayed.toFixed(4)));
  }

  getSlice(
    rootIntentId: string,
    contextTags: string[],
    maxEntries = 12,
    nowOrOptions: number | { now?: number; pinnedEntryIds?: string[] } = Date.now(),
    extraPinnedEntryIds?: string[]
  ): BlackboardEntry[] {
    const now =
      typeof nowOrOptions === 'number' ? nowOrOptions : (nowOrOptions.now ?? Date.now());
    const explicitPinnedIds =
      typeof nowOrOptions === 'number'
        ? extraPinnedEntryIds
        : (nowOrOptions.pinnedEntryIds ?? extraPinnedEntryIds);

    if (maxEntries <= 0 && !explicitPinnedIds?.length) return [];
    const active = this.entries.filter((entry) => !this.supersededIds.has(entry.id));
    if (active.length === 0) return [];

    const project = (entry: BlackboardEntry): BlackboardEntry => ({
      ...cloneEntry(entry),
      salience: this.getEffectiveSalience(entry, now),
    });

    const pinned: BlackboardEntry[] = [];
    const pinnedIds = new Set<string>();

    // 1) Always pin root_intent at index 0.
    let rootEntry = active.find((e) => e.id === rootIntentId);
    if (!rootEntry) {
      for (let i = active.length - 1; i >= 0; i -= 1) {
        const candidate = active[i];
        if (candidate && candidate.type === 'root_intent') {
          rootEntry = candidate;
          break;
        }
      }
    }
    if (rootEntry && maxEntries > 0) {
      pinned.push(project(rootEntry));
      pinnedIds.add(rootEntry.id);
    }

    // 2) Pin active steering_summary and the LATEST maxPinnedImpulses user_impulse entries chronologically.
    //    When truncated by maxEntries, ALWAYS retain the tail (newest instructions), never drop latest!
    if (pinned.length < maxEntries) {
      const allActiveImpulses = active.filter((e) => e.type === 'user_impulse');
      const latestImpulses =
        allActiveImpulses.length <= this.maxPinnedImpulses
          ? allActiveImpulses
          : allActiveImpulses.slice(-this.maxPinnedImpulses);
      const activeSummaries = active.filter((e) => e.type === 'steering_summary');

      const steeringChain = [...activeSummaries, ...latestImpulses].sort((a, b) => {
        if (a.epoch !== b.epoch) return a.epoch - b.epoch;
        return a.timestamp - b.timestamp;
      });

      const steeringCapacity = Math.max(0, maxEntries - pinned.length);
      const keptSteering =
        steeringChain.length <= steeringCapacity
          ? steeringChain
          : steeringChain.slice(-steeringCapacity);

      for (const item of keptSteering) {
        if (!pinnedIds.has(item.id)) {
          pinned.push(project(item));
          pinnedIds.add(item.id);
        }
      }
    }

    // 3) Unconditionally pin caller-specified active entries (e.g. tool_result for relay thought),
    //    immune to wall-clock half-life decay and maxEntries eviction.
    if (explicitPinnedIds && explicitPinnedIds.length > 0) {
      for (const rawId of explicitPinnedIds) {
        const id = rawId.trim();
        if (!id || pinnedIds.has(id) || this.supersededIds.has(id)) continue;
        const target = this.entryMap.get(id);
        if (target) {
          pinned.push(project(target));
          pinnedIds.add(target.id);
        }
      }
    }

    // 4) Pin active plan_anchor (non-decaying long-horizon blueprint & progress ledger).
    if (pinned.length < maxEntries) {
      const activePlans = active.filter(
        (e) => e.type === 'plan_anchor' && !pinnedIds.has(e.id)
      );
      if (activePlans.length > 0) {
        const latestPlan = activePlans[activePlans.length - 1]!;
        pinned.push(project(latestPlan));
        pinnedIds.add(latestPlan.id);
      }
    }

    // 5) Pin latest active surface_log entries within remaining maxEntries capacity so subsequent
    //    thoughts retain continuity with what has already been surfaced to the user.
    if (this.maxPinnedSurfaceLogs > 0 && pinned.length < maxEntries) {
      const surfaceLogs = active.filter(
        (e) => e.type === 'surface_log' && !pinnedIds.has(e.id)
      );
      if (surfaceLogs.length > 0) {
        const capacity = Math.min(this.maxPinnedSurfaceLogs, maxEntries - pinned.length);
        const recentSurfaces = surfaceLogs.slice(-capacity);
        for (const item of recentSurfaces) {
          pinned.push(project(item));
          pinnedIds.add(item.id);
        }
      }
    }

    if (pinned.length >= maxEntries) {
      return pinned;
    }

    const remainingSlots = maxEntries - pinned.length;
    const targetTagSet = new Set(normalizeTags(contextTags));

    const scored: Array<{ entry: BlackboardEntry; score: number }> = [];
    for (const rawEntry of active) {
      if (pinnedIds.has(rawEntry.id)) continue;
      // Overflowed user_impulse / steering_summary beyond maxPinnedImpulses should not crowd out working memory.
      if (rawEntry.type === 'user_impulse' || rawEntry.type === 'steering_summary') continue;
      const entry = project(rawEntry);

      let tagScore = 0;
      if (targetTagSet.size > 0 && entry.tags.length > 0) {
        let overlap = 0;
        for (const tag of entry.tags) {
          if (targetTagSet.has(tag)) overlap += 1;
        }
        if (overlap > 0) {
          tagScore = overlap / Math.sqrt(targetTagSet.size * entry.tags.length);
        }
      }

      const epochBonus = entry.epoch === this.epoch ? 0.05 : 0;
      const pendingBonus = entry.type === 'pending_tool' ? 0.15 : 0;
      const errorBonus = entry.type === 'system_error' ? 0.18 : 0;
      const score = entry.salience * 0.6 + tagScore * 0.4 + epochBonus + pendingBonus + errorBonus;
      scored.push({ entry, score });
    }

    scored.sort((a, b) => {
      if (b.score !== a.score) return b.score - a.score;
      return b.entry.timestamp - a.entry.timestamp;
    });

    const selected = scored
      .slice(0, remainingSlots)
      .map((item) => item.entry)
      .sort((a, b) => a.timestamp - b.timestamp);

    const limit = this.maxUnpinnedToolResultChars;
    for (const entry of selected) {
      if (entry.type !== 'tool_result' || entry.content.length <= limit) continue;
      const omitted = entry.content.length - limit;
      const head = Math.ceil(limit / 2);
      entry.content = entry.content.slice(0, head) +
        `...[AMBIENT_TOOL_RESULT_EXCERPT_OMITTED_${omitted}_CHARS | id=${entry.id}]...` +
        entry.content.slice(head + omitted);
    }
    return [...pinned, ...selected];
  }
}
