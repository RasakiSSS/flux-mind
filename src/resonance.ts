import type { BlackboardEntry, ResonanceRule } from './types.js';

export type ResonanceFireCallback = (
  rule: ResonanceRule,
  triggerEntry: BlackboardEntry,
  activeEntries: BlackboardEntry[]
) => void;

export interface ResonanceEngineOptions {
  rules?: ResonanceRule[];
  onFire: ResonanceFireCallback;
}

export class ResonanceEngine {
  private readonly rules = new Map<string, ResonanceRule>();
  private readonly lastFiredAt = new Map<string, number>();
  private readonly onFire: ResonanceFireCallback;

  constructor(options: ResonanceEngineOptions) {
    this.onFire = options.onFire;
    if (options.rules) {
      for (const rule of options.rules) {
        this.registerRule(rule);
      }
    }
  }

  registerRule(rule: ResonanceRule): void {
    this.rules.set(rule.id, rule);
  }

  unregisterRule(ruleId: string): void {
    this.rules.delete(ruleId);
    this.lastFiredAt.delete(ruleId);
  }

  listRules(): ResonanceRule[] {
    return Array.from(this.rules.values());
  }

  resetCooldowns(): void {
    this.lastFiredAt.clear();
  }

  evaluate(latestEntry: BlackboardEntry, activeEntries: BlackboardEntry[]): void {
    // Strictly ignore transient/audit writes; resonance evaluates real evidence/state entries.
    if (
      latestEntry.type === 'pending_tool' ||
      latestEntry.type === 'surface_log' ||
      latestEntry.type === 'system_error'
    ) {
      return;
    }

    const now = Date.now();
    for (const rule of this.rules.values()) {
      const prevFired = this.lastFiredAt.get(rule.id) ?? 0;
      if (prevFired > 0 && now - prevFired < rule.cooldownMs) {
        continue;
      }

      let matched = false;
      try {
        matched = rule.match(activeEntries, latestEntry);
      } catch {
        matched = false;
      }

      if (matched) {
        this.lastFiredAt.set(rule.id, now);
        this.onFire(rule, latestEntry, activeEntries);
      }
    }
  }
}

/**
 * Default cross-branch convergence rule:
 * Fires when blackboard holds both production slow-log evidence and missing-index evidence,
 * with no in-flight production query pending_tool remaining.
 */
export function createProdSlowQueryResonanceRule(
  overrides: Partial<ResonanceRule> = {}
): ResonanceRule {
  return {
    id: 'prod_slow_query_convergence',
    name: '生产库慢日志与缺索引跨分支汇聚',
    description:
      '当黑板同时集齐来自不同分支的生产库慢日志证据与缺索引证据，且无在途生产查询工具时，自动唤醒收敛念头。',
    match(activeEntries, latestEntry) {
      if (latestEntry.type !== 'tool_result' && latestEntry.type !== 'fact') {
        return false;
      }

      const alreadyConcluded = activeEntries.some(
        (e) => e.type === 'conclusion' && e.tags.includes('prod')
      );
      if (alreadyConcluded) return false;

      const hasProdSlowLogs = activeEntries.some(
        (e) =>
          (e.type === 'tool_result' || e.type === 'fact') &&
          e.tags.includes('prod') &&
          (e.content.includes('Using filesort') ||
            e.content.includes('rows_examined') ||
            e.content.includes('3850ms'))
      );

      const hasProdMissingIndex = activeEntries.some(
        (e) =>
          (e.type === 'tool_result' || e.type === 'fact') &&
          e.tags.includes('prod') &&
          e.content.includes('缺失复合索引')
      );

      const hasPendingProdQuery = activeEntries.some(
        (e) => e.type === 'pending_tool' && e.tags.includes('prod')
      );

      return hasProdSlowLogs && hasProdMissingIndex && !hasPendingProdQuery;
    },
    cooldownMs: 10_000,
    triggerEnergy: 30,
    focusPrompt:
      '[联想唤醒] 跨分支证据已集齐（生产库慢日志 + 生产库缺索引）且在途生产查询已清零，请整合所有活跃用户约束并输出最终根因结论与安全方案。',
    contextTags: ['resonance', 'prod', 'logs', 'schema', 'metrics', 'convergence'],
    ...overrides,
  };
}
