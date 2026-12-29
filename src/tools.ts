import { lookup } from 'node:dns';
import { get as httpGet } from 'node:http';
import { get as httpsGet } from 'node:https';
import { isIP, BlockList } from 'node:net';
import { Readable } from 'node:stream';
import type { ToolDefinition, ToolDescriptor, WorkspaceDocInfo } from './types.js';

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
    name: 'execute_ddl',
    description: '【写操作】在指定环境数据库执行 Online DDL 补建索引，仅模拟写入，须基于最新 epoch 决策',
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

function workspacePath(value: string): string {
  if (typeof value !== 'string') throw new Error('Workspace path required');
  const path = value.trim().replace(/\\/g, '/').replace(/^\/+/, '').trim();
  if (!path || path.length > 2048 || path.split('/').some(part => part.trim() === '..')) {
    throw new Error('Invalid workspace path');
  }
  return path;
}

export class InMemoryWorkspace {
  private readonly docs = new Map<string, WorkspaceDocInfo>();
  private revision = 0;
  private readonly maxDocs: number;
  private readonly maxDocChars: number;

  constructor(options: { maxDocs?: number; maxDocChars?: number } = {}) {
    this.maxDocs = options.maxDocs ?? 256;
    this.maxDocChars = options.maxDocChars ?? 200_000;
  }

  delete(docPath: string): boolean {
    if (!this.docs.delete(workspacePath(docPath))) return false;
    this.revision++;
    return true;
  }

  importDocs(docs: WorkspaceDocInfo[]): void {
    if (!Array.isArray(docs) || docs.length > this.maxDocs) throw new Error('Invalid workspace document count');
    const staged = new Map<string, WorkspaceDocInfo>();
    for (const doc of docs) {
      const path = workspacePath(doc.path);
      if (staged.has(path) || path.includes('\0') || typeof doc.content !== 'string' ||
          doc.content.length > this.maxDocChars || typeof doc.title !== 'string' || doc.title.length > 2048 ||
          !Number.isSafeInteger(doc.version) || doc.version < 1 || !Number.isFinite(doc.updatedAt)) {
        throw new Error('Invalid workspace document: ' + path);
      }
      staged.set(path, { ...doc, path, chars: doc.content.length });
    }
    this.docs.clear();
    for (const [path, doc] of staged) this.docs.set(path, doc);
    this.revision++;
  }

  get version(): number { return this.revision; }

  list(): WorkspaceDocInfo[] {
    return Array.from(this.docs.values(), doc => ({ ...doc }));
  }

  read(docPath: string): WorkspaceDocInfo | undefined {
    const doc = this.docs.get(workspacePath(docPath));
    return doc && { ...doc };
  }

  write(input: { path: string; title?: string; content: string; mode?: 'overwrite' | 'append'; updatedBy?: string }): WorkspaceDocInfo {
    const path = workspacePath(input.path);
    const old = this.docs.get(path);
    if (!old && this.docs.size >= this.maxDocs) throw new Error(`Workspace limit of ${this.maxDocs} documents reached`);
    if (typeof input.content !== 'string') throw new Error('Document content must be a string');
    if (input.mode !== undefined && input.mode !== 'append' && input.mode !== 'overwrite') throw new Error('Invalid write mode');
    const prefix = input.mode === 'append' ? old?.content ?? '' : '';
    if (prefix.length + input.content.length > this.maxDocChars) throw new Error(`Document exceeds ${this.maxDocChars} characters`);
    const content = prefix + input.content;
    const title = input.title?.trim() || old?.title || path.split('/').at(-1) || path;
    if (title.length > 2048) throw new Error('Document title too long');
    const doc = { path, title, content, chars: content.length, version: (old?.version ?? 0) + 1,
      updatedAt: Date.now(), updatedBy: input.updatedBy };
    this.docs.set(path, doc);
    this.revision++;
    return { ...doc };
  }

  clear(): void {
    this.docs.clear();
    this.revision++;
  }
}

export interface LiveDemoToolsOptions {
  workspace?: InMemoryWorkspace;
  fetchImpl?: typeof fetch;
  allowNetworkFetch?: boolean;
  fetchTimeoutMs?: number;
}

const reserved = new BlockList();
for (const [network, bits] of [
  ['0.0.0.0', 8], ['10.0.0.0', 8], ['100.64.0.0', 10], ['127.0.0.0', 8],
  ['169.254.0.0', 16], ['172.16.0.0', 12], ['192.0.0.0', 24], ['192.0.2.0', 24],
  ['192.88.99.0', 24], ['192.168.0.0', 16], ['198.18.0.0', 15], ['198.51.100.0', 24],
  ['203.0.113.0', 24], ['224.0.0.0', 3],
] as const) reserved.addSubnet(network, bits);
reserved.addSubnet('2001::', 23, 'ipv6');
reserved.addSubnet('2001:db8::', 32, 'ipv6');
reserved.addSubnet('2002::', 16, 'ipv6');

function publicAddress(address: string): boolean {
  if (isIP(address) === 4) return !reserved.check(address);
  // Only global IPv6 unicast. Exclude mapped, local and transition addresses.
  return isIP(address) === 6 && /^[23][0-9a-f]{3}:/i.test(address) && !reserved.check(address, 'ipv6');
}

function publicUrl(raw: unknown): URL {
  if (typeof raw !== 'string') throw new Error('URL required');
  const url = new URL(raw);
  const host = url.hostname.toLowerCase().replace(/^\[|\]$/g, '').replace(/\.+$/, '');
  if (!['https:', 'http:'].includes(url.protocol) || url.username || url.password || !host ||
      /(^|\.)(localhost|local|internal)$/.test(host) || (isIP(host) && !publicAddress(host))) {
    throw new Error('SSRF protection blocked URL');
  }
  return url;
}

// Validate the address used by the socket itself. No second DNS lookup or automatic redirects.
function requestPublic(url: URL, signal: AbortSignal): Promise<Response> {
  return new Promise((resolve, reject) => {
    const get = url.protocol === 'https:' ? httpsGet : httpGet;
    get(url, {
      signal, agent: false,
      lookup(host, options, done) {
        lookup(host, { all: true }, (err, addresses) => {
          if (err) return done(err, '', 0);
          if (!addresses.length || addresses.some(item => !publicAddress(item.address))) {
            return done(new Error('SSRF protection blocked DNS address'), '', 0);
          }
          const first = addresses[0]!;
          if (options.all) done(null, addresses);
          else done(null, first.address, first.family);
        });
      },
    }, res => {
      const status = res.statusCode ?? 0;
      if (status < 200 || status >= 300) {
        res.destroy();
        reject(new Error('HTTP ' + status));
        return;
      }
      resolve(new Response(Readable.toWeb(res) as ReadableStream<Uint8Array>,
        { headers: { 'content-type': res.headers['content-type'] ?? '' } }));
    }).on('error', reject);
  });
}

async function excerpt(response: Response, limit: number, signal: AbortSignal): Promise<string> {
  if (!response.ok || response.redirected) {
    await response.body?.cancel();
    throw new Error('Unexpected HTTP response ' + response.status);
  }
  const reader = response.body?.getReader();
  if (!reader) return '';
  const decoder = new TextDecoder();
  let remaining = 256 * 1024;
  let text = '';
  try {
    while (remaining > 0) {
      signal.throwIfAborted();
      const { done, value } = await reader.read();
      if (done) break;
      const chunk = value.subarray(0, remaining);
      text += decoder.decode(chunk, { stream: true });
      remaining -= chunk.length;
    }
    text += decoder.decode();
  } finally {
    await reader.cancel();
  }
  if (/html/i.test(response.headers.get('content-type') ?? '') || /<(?:html|body|script|style|p|div)\b/i.test(text)) {
    const entities: Record<string, string> = { amp: '&', lt: '<', gt: '>', quot: '"', '#39': "'", nbsp: ' ' };
    text = text.replace(/<(script|style)\b[^>]*>[\s\S]*?(?:<\/\1\s*>|$)/gi, ' ')
      .replace(/<[^<>]*>/g, ' ')
      .replace(/&(amp|lt|gt|quot|#39|nbsp);/gi, (_, key: string) => entities[key.toLowerCase()]!);
  }
  return text.replace(/\s+/g, ' ').trim().slice(0, limit);
}

export function createLiveDemoTools(options: LiveDemoToolsOptions = {}): { tools: ToolRegistry; workspace: InMemoryWorkspace } {
  const workspace = options.workspace ?? new InMemoryWorkspace();
  const tools = new ToolRegistry();
  const cacheVersion = () => workspace.version;
  const path = { type: 'string' };
  tools.register({
    name: 'list_workspace_docs', effect: 'read', cacheVersion, description: '列出本会话内存画布文档的元数据。',
    parametersSchema: { type: 'object', properties: {} },
    async execute() {
      return JSON.stringify(workspace.list().map(({ content, updatedBy, ...meta }) => meta));
    },
  });
  tools.register({
    name: 'read_workspace_doc', effect: 'read', cacheVersion, description: '读取内存画布中指定路径的文档全文。',
    parametersSchema: { type: 'object', properties: { path }, required: ['path'] },
    async execute(args) {
      const doc = workspace.read(args.path as string);
      if (!doc) throw new Error('Workspace document not found');
      return doc.content;
    },
  });
  tools.register({
    name: 'delete_workspace_doc', effect: 'write', description: '删除本会话指定的内存文档。',
    parametersSchema: { type: 'object', properties: { path }, required: ['path'] },
    async execute(args) {
      return JSON.stringify({ deleted: workspace.delete(args.path as string) });
    },
  });
  tools.register({
    name: 'write_workspace_doc', effect: 'write', description: '覆盖或追加 Markdown、代码或大纲。仅保留在本会话内存中。',
    parametersSchema: { type: 'object', properties: { path, title: { type: 'string' }, content: { type: 'string' },
      mode: { type: 'string', enum: ['overwrite', 'append'] } }, required: ['path', 'content'] },
    async execute(args) {
      const { content, ...meta } = workspace.write({ path: args.path as string, content: args.content as string,
        title: args.title as string | undefined, mode: args.mode as 'overwrite' | 'append' | undefined });
      return JSON.stringify(meta);
    },
  });
  tools.register({
    name: 'fetch_url_excerpt', effect: 'read', description: '提取公网 HTTP(S) 页面正文摘要，禁止内网地址和重定向。',
    parametersSchema: { type: 'object', properties: { url: { type: 'string' },
      maxChars: { type: 'integer', minimum: 1, maximum: 20000 } }, required: ['url'] },
    async execute(args, parent) {
      if (options.allowNetworkFetch === false) throw new Error('Network fetch disabled');
      const url = publicUrl(args.url);
      const limit = typeof args.maxChars === 'number' && Number.isFinite(args.maxChars)
        ? Math.max(1, Math.min(20000, Math.floor(args.maxChars))) : 6000;
      const timeout = AbortSignal.timeout(options.fetchTimeoutMs ?? 8000);
      const signal = parent ? AbortSignal.any([parent, timeout]) : timeout;
      signal.throwIfAborted();
      const response = options.fetchImpl
        ? await options.fetchImpl(url.href, { signal, redirect: 'error' })
        : await requestPublic(url, signal);
      return excerpt(response, limit, signal);
    },
  });
  return { tools, workspace };
}
