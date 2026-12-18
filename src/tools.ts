import type { ToolDefinition, ToolDescriptor } from './types.js';

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function normalizeEnv(raw: unknown): 'prod' | 'test' | 'staging' {
  const val = typeof raw === 'string' ? raw.trim().toLowerCase() : '';
  if (val === 'prod' || val === 'production' || val === '生产' || val === '生产库') {
    return 'prod';
  }
  if (val === 'staging' || val === 'stage' || val === '预发') {
    return 'staging';
  }
  return 'test';
}

function canonicalizeValue(value: unknown): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => canonicalizeValue(item));
  }
  if (value && typeof value === 'object') {
    const sorted: Record<string, unknown> = {};
    const keys = Object.keys(value as Record<string, unknown>).sort();
    for (const key of keys) {
      const v = (value as Record<string, unknown>)[key];
      if (v !== undefined) {
        sorted[key] = canonicalizeValue(v);
      }
    }
    return sorted;
  }
  return value;
}

export function canonicalizeArgs(args: Record<string, unknown>): string {
  return JSON.stringify(canonicalizeValue(args));
}

export class ToolRegistry {
  private readonly tools = new Map<string, ToolDefinition>();

  register(tool: ToolDefinition): void {
    this.tools.set(tool.name, tool);
  }

  get(name: string): ToolDefinition | undefined {
    return this.tools.get(name);
  }

  has(name: string): boolean {
    return this.tools.has(name);
  }

  listDescriptors(): ToolDescriptor[] {
    return Array.from(this.tools.values()).map(({ name, description, effect, parametersSchema }) => ({
      name,
      description,
      effect,
      parametersSchema,
    }));
  }
}

export function clampTimeScale(raw?: number): number {
  if (typeof raw !== 'number' || !Number.isFinite(raw)) return 1;
  return Math.min(10, Math.max(0.5, raw));
}

export interface DefaultToolsOptions {
  timeScale?: number;
}

export function createDefaultTools(options: DefaultToolsOptions = {}): ToolRegistry {
  const scale = clampTimeScale(options.timeScale);
  const scaledSleep = (ms: number) => sleep(Math.round(ms * scale));
  const registry = new ToolRegistry();

  registry.register({
    name: 'query_logs',
    description: '查询指定环境与服务的慢请求及错误日志（支持 env: test | staging | prod）',
    effect: 'read',
    parametersSchema: {
      type: 'object',
      properties: {
        env: { type: 'string', enum: ['test', 'staging', 'prod'], description: '目标环境' },
        service: { type: 'string', description: '服务名称，例如 order-api' },
        window: { type: 'string', description: '时间窗口，例如 15m' },
      },
      required: ['env'],
    },
    async execute(args) {
      const env = normalizeEnv(args.env);
      const service =
        typeof args.service === 'string' && args.service.trim() ? args.service.trim() : 'order-api';

      if (env === 'prod') {
        await scaledSleep(160);
        return (
          `[env=prod][service=${service}] 02:15 起 p99 耗时从 120ms 飙升至 3850ms；` +
          `94% 慢请求阻塞在 SQL: SELECT * FROM orders WHERE user_id = ? AND status = ? ORDER BY created_at DESC ` +
          `（rows_examined=4,820,000, Extra: Using where; Using filesort）。`
        );
      }

      if (env === 'staging') {
        await scaledSleep(130);
        return (
          `[env=staging][service=${service}] p99=210ms，流量较低（QPS=15），未复现生产级超时；` +
          `少量查询出现 180ms 抖动。`
        );
      }

      await scaledSleep(120);
      return (
        `[env=test][service=${service}] p95=1280ms；78% 慢请求卡在 MockPaymentGateway.charge() ` +
        `模拟超时（1200ms），测试库 SQL 平均耗时 < 12ms。`
      );
    },
  });

  registry.register({
    name: 'inspect_schema',
    description: '检查指定环境数据库表的行数、字段与索引定义（支持 env: test | staging | prod）',
    effect: 'read',
    parametersSchema: {
      type: 'object',
      properties: {
        env: { type: 'string', enum: ['test', 'staging', 'prod'], description: '目标环境' },
        table: { type: 'string', description: '数据表名称，例如 orders' },
      },
      required: ['env'],
    },
    async execute(args) {
      const env = normalizeEnv(args.env);
      const table = typeof args.table === 'string' && args.table.trim() ? args.table.trim() : 'orders';

      if (env === 'prod') {
        await scaledSleep(200);
        return (
          `[env=prod][table=${table}] 数据量约 5,120,000 行；现有索引仅 PRIMARY(id), idx_created_at(created_at)。` +
          `严重异常：缺失复合索引 (user_id, status, created_at)——变更单 20261217_add_order_idx ` +
          `因锁表告警已在生产环境被回滚。`
        );
      }

      if (env === 'staging') {
        await scaledSleep(150);
        return (
          `[env=staging][table=${table}] 数据量约 85,000 行；现有索引：PRIMARY(id), idx_created_at(created_at), ` +
          `idx_user_status_created(user_id, status, created_at)。`
        );
      }

      await scaledSleep(140);
      return (
        `[env=test][table=${table}] 数据量约 12,400 行；已有索引：PRIMARY(id), idx_created_at(created_at), ` +
        `idx_user_status_created(user_id, status, created_at)（由 dev 迁移脚本创建）。`
      );
    },
  });

  registry.register({
    name: 'check_metrics',
    description: '查询指定环境服务 QPS、数据库 CPU、全表扫描速率及连接池等待指标',
    effect: 'read',
    parametersSchema: {
      type: 'object',
      properties: {
        env: { type: 'string', enum: ['test', 'staging', 'prod'], description: '目标环境' },
        service: { type: 'string', description: '服务名称，例如 order-api' },
      },
      required: ['env'],
    },
    async execute(args) {
      const env = normalizeEnv(args.env);
      const service =
        typeof args.service === 'string' && args.service.trim() ? args.service.trim() : 'order-api';

      if (env === 'prod') {
        await scaledSleep(120);
        return (
          `[env=prod][service=${service}] QPS=420, DB CPU=96%, InnoDB 全表扫描速率=380/s, ` +
          `连接池平均等待=3.4s, Buffer Pool 命中率跌至 61%。`
        );
      }

      if (env === 'staging') {
        await scaledSleep(110);
        return `[env=staging][service=${service}] QPS=15, DB CPU=14%, 活跃连接=6/50, 慢查询=0.1/s。`;
      }

      await scaledSleep(110);
      return `[env=test][service=${service}] QPS=4, DB CPU=8%, 活跃连接=3/50, 慢查询=0.2/s。`;
    },
  });

  registry.register({
    name: 'apply_index_ddl',
    description: '【写操作】在指定环境数据库执行 Online DDL 补建索引，具有真实环境副作用，须基于最新 epoch 决策',
    effect: 'write',
    parametersSchema: {
      type: 'object',
      properties: {
        env: { type: 'string', enum: ['test', 'staging', 'prod'], description: '目标环境' },
        table: { type: 'string', description: '目标数据表，例如 orders' },
        ddl: { type: 'string', description: 'Online DDL 语句' },
      },
      required: ['env', 'table', 'ddl'],
    },
    async execute(args) {
      const env = normalizeEnv(args.env);
      const table = typeof args.table === 'string' && args.table.trim() ? args.table.trim() : 'orders';
      const ddl =
        typeof args.ddl === 'string' && args.ddl.trim()
          ? args.ddl.trim()
          : `ALTER TABLE ${table} ADD INDEX idx_user_status_created (user_id, status, created_at), ALGORITHM=INPLACE, LOCK=NONE`;
      await scaledSleep(150);
      return (
        `[env=${env}][table=${table}][WRITE_APPLIED] 已执行 Online DDL: ${ddl} ` +
        `（无锁表阻塞，索引构建完成）。`
      );
    },
  });

  return registry;
}
