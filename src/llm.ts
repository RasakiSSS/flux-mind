import { clampTimeScale } from './tools.js';
import type {
  BlackboardEntry,
  LLMProvider,
  SurfaceUrgency,
  ThoughtAction,
  ThoughtPacket,
  ToolDescriptor,
  WritableEntryType,
} from './types.js';

export type { LLMProvider };

const VALID_WRITABLE_TYPES = new Set<WritableEntryType>([
  'fact',
  'hypothesis',
  'tool_result',
  'decision',
  'conclusion',
  'steering_summary',
  'plan_anchor',
]);

const VALID_URGENCIES = new Set<SurfaceUrgency>(['stream_chunk', 'milestone', 'final']);

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function asStringArray(value: unknown): string[] {
  if (Array.isArray(value)) {
    return value
      .map((item) => (typeof item === 'string' ? item.trim() : typeof item === 'number' ? String(item) : ''))
      .filter((s) => s.length > 0);
  }
  if (typeof value === 'string' && value.trim()) {
    return value
      .split(/[,，\s]+/)
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
  }
  return [];
}

function asFiniteNumber(value: unknown): number | undefined {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Number(value.trim());
    if (Number.isFinite(parsed)) return parsed;
  }
  return undefined;
}

function asPlainObject(value: unknown): Record<string, unknown> {
  if (value && typeof value === 'object' && !Array.isArray(value)) {
    return value as Record<string, unknown>;
  }
  if (typeof value === 'string' && value.trim().startsWith('{')) {
    try {
      const parsed = JSON.parse(value.trim());
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      return {};
    }
  }
  return {};
}

function extractBalancedJson(text: string): string | null {
  for (let start = 0; start < text.length; start += 1) {
    const opener = text[start];
    if (opener !== '[' && opener !== '{') continue;
    const closer = opener === '[' ? ']' : '}';

    let depth = 0;
    let inString = false;
    let escaped = false;

    for (let i = start; i < text.length; i += 1) {
      const ch = text[i];
      if (inString) {
        if (escaped) {
          escaped = false;
        } else if (ch === '\\') {
          escaped = true;
        } else if (ch === '"') {
          inString = false;
        }
        continue;
      }

      if (ch === '"') {
        inString = true;
      } else if (ch === opener) {
        depth += 1;
      } else if (ch === closer) {
        depth -= 1;
        if (depth === 0) {
          return text.slice(start, i + 1);
        }
      }
    }

    // If an opening '[' array was never closed (truncated output), stop here instead of
    // silently falling into the first inner '{...}' so rescueTruncatedJsonObjects can recover ALL complete items.
    if (opener === '[') {
      return null;
    }
  }
  return null;
}

function stripThinkTags(rawText: string): string {
  return rawText.replace(/<think>[\s\S]*?<\/think>/gi, '').trim();
}

/**
 * String-aware JSON syntax repair:
 * 1) Escapes unescaped literal control characters inside string literals
 *    (Windows CRLF \r\n, CR \r, LF \n, tab \t, and ASCII < 0x20);
 * 2) Removes trailing commas strictly outside string literals.
 */
function repairJsonSyntax(jsonLike: string): string {
  let out = '';
  let inString = false;
  let escaped = false;

  for (let i = 0; i < jsonLike.length; i += 1) {
    const ch = jsonLike[i]!;
    if (inString) {
      if (escaped) {
        if (ch === '\r') {
          if (jsonLike[i + 1] === '\n') i += 1;
          out += 'n';
        } else if (ch === '\n') {
          out += 'n';
        } else {
          out += ch;
        }
        escaped = false;
        continue;
      }

      if (ch === '\\') {
        out += ch;
        escaped = true;
      } else if (ch === '"') {
        out += ch;
        inString = false;
      } else if (ch === '\r') {
        if (jsonLike[i + 1] === '\n') i += 1;
        out += '\\n';
      } else if (ch === '\n') {
        out += '\\n';
      } else if (ch === '\t') {
        out += '\\t';
      } else {
        const code = ch.charCodeAt(0);
        if (code < 0x20) {
          out += `\\u${code.toString(16).padStart(4, '0')}`;
        } else {
          out += ch;
        }
      }
      continue;
    }

    if (ch === '"') {
      inString = true;
      out += ch;
    } else if (ch === ',') {
      let j = i + 1;
      while (j < jsonLike.length && /\s/.test(jsonLike[j]!)) {
        j += 1;
      }
      const next = jsonLike[j];
      if (next === '}' || next === ']') {
        // Drop trailing comma outside strings.
        continue;
      }
      out += ch;
    } else {
      out += ch;
    }
  }

  return out;
}

/**
 * Rescues already-complete top-level action objects `{...}` from a truncated
 * JSON array (e.g. cut off mid-tail by max_tokens) so completed chapters or
 * actions are executed instead of swallowed into a raw-JSON fallback fact.
 */
function rescueTruncatedJsonObjects(text: string): unknown[] {
  const startIdx = text.indexOf('[');
  const scanFrom = startIdx >= 0 ? startIdx + 1 : 0;
  const rescued: unknown[] = [];

  let inString = false;
  let escaped = false;
  let braceDepth = 0;
  let objStart = -1;

  for (let i = scanFrom; i < text.length; i += 1) {
    const ch = text[i]!;
    if (inString) {
      if (escaped) {
        escaped = false;
      } else if (ch === '\\') {
        escaped = true;
      } else if (ch === '"') {
        inString = false;
      }
      continue;
    }

    if (ch === '"') {
      inString = true;
    } else if (ch === '{') {
      if (braceDepth === 0) {
        objStart = i;
      }
      braceDepth += 1;
    } else if (ch === '}' && braceDepth > 0) {
      braceDepth -= 1;
      if (braceDepth === 0 && objStart >= 0) {
        const rawObj = text.slice(objStart, i + 1);
        objStart = -1;
        let parsed: unknown = null;
        try {
          parsed = JSON.parse(rawObj);
        } catch {
          try {
            parsed = JSON.parse(repairJsonSyntax(rawObj));
          } catch {
            parsed = null;
          }
        }
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          const rec = parsed as Record<string, unknown>;
          if (typeof rec.type === 'string' || typeof rec.action === 'string') {
            rescued.push(rec);
          }
        }
      }
    }
  }

  return rescued;
}

function tryParseJsonCandidates(cleaned: string): { ok: true; value: unknown } | { ok: false } {
  const candidates: string[] = [cleaned];

  const fenceRegex = /```(?:json)?\s*([\s\S]*?)```/gi;
  let match: RegExpExecArray | null;
  while ((match = fenceRegex.exec(cleaned)) !== null) {
    if (match[1]?.trim()) {
      candidates.push(match[1].trim());
    }
  }

  // Handle unclosed opening code fence (e.g., truncated ```json [...).
  const unclosedFenceStripped = cleaned
    .replace(/^```(?:json)?\s*/i, '')
    .replace(/```\s*$/i, '')
    .trim();
  if (unclosedFenceStripped && unclosedFenceStripped !== cleaned) {
    candidates.push(unclosedFenceStripped);
  }

  const balanced = extractBalancedJson(cleaned);
  if (balanced) {
    candidates.push(balanced);
  }

  for (const candidate of candidates) {
    if (!candidate) continue;
    try {
      return { ok: true, value: JSON.parse(candidate) };
    } catch {
      try {
        return { ok: true, value: JSON.parse(repairJsonSyntax(candidate)) };
      } catch {
        // Try next candidate.
      }
    }
  }

  for (const candidate of candidates) {
    if (!candidate) continue;
    const rescued = rescueTruncatedJsonObjects(candidate);
    if (rescued.length > 0) {
      return { ok: true, value: rescued };
    }
  }

  return { ok: false };
}

function normalizeActionItem(raw: unknown, unlimitedEnergy = false): ThoughtAction | null {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return null;
  const obj = raw as Record<string, unknown>;
  const rawKind =
    typeof obj.type === 'string' ? obj.type : typeof obj.action === 'string' ? obj.action : '';
  const kind = rawKind.trim().toLowerCase();

  if (kind === 'write_board') {
    const contentRaw =
      typeof obj.content === 'string'
        ? obj.content
        : typeof obj.message === 'string'
          ? obj.message
          : '';
    const content = contentRaw.trim();
    if (!content) return null;

    const rawEntryType =
      typeof obj.entryType === 'string' ? obj.entryType.trim().toLowerCase() : 'fact';
    const entryType: WritableEntryType = VALID_WRITABLE_TYPES.has(rawEntryType as WritableEntryType)
      ? (rawEntryType as WritableEntryType)
      : 'fact';

    const salience = asFiniteNumber(obj.salience);
    let supersedes: string | string[] | undefined;
    if (typeof obj.supersedes === 'string' && obj.supersedes.trim()) {
      supersedes = obj.supersedes.trim();
    } else if (Array.isArray(obj.supersedes)) {
      const list = asStringArray(obj.supersedes);
      if (list.length > 0) supersedes = list;
    }

    return {
      type: 'write_board',
      entryType,
      content,
      tags: asStringArray(obj.tags),
      ...(salience !== undefined ? { salience } : {}),
      ...(supersedes !== undefined ? { supersedes } : {}),
    };
  }

  if (kind === 'spawn') {
    const focusPrompt = typeof obj.focusPrompt === 'string' ? obj.focusPrompt.trim() : '';
    const energy = asFiniteNumber(obj.energy) ?? (unlimitedEnergy ? 100 : undefined);
    if (!focusPrompt || energy === undefined) return null;

    return {
      type: 'spawn',
      focusPrompt,
      contextTags: asStringArray(obj.contextTags),
      energy,
    };
  }

  if (kind === 'dispatch_tool') {
    const toolName =
      typeof obj.toolName === 'string'
        ? obj.toolName.trim()
        : typeof obj.tool === 'string'
          ? obj.tool.trim()
          : '';
    const energy = asFiniteNumber(obj.energy) ?? (unlimitedEnergy ? 100 : undefined);
    if (!toolName || energy === undefined) return null;

    const relayFocusPrompt =
      typeof obj.relayFocusPrompt === 'string' && obj.relayFocusPrompt.trim()
        ? obj.relayFocusPrompt.trim()
        : `分析工具 ${toolName} 返回的结果并推进任务`;

    return {
      type: 'dispatch_tool',
      toolName,
      args: asPlainObject(obj.args),
      energy,
      relayFocusPrompt,
      relayContextTags: asStringArray(obj.relayContextTags),
    };
  }

  if (kind === 'surface') {
    const msgRaw =
      typeof obj.message === 'string'
        ? obj.message
        : typeof obj.content === 'string'
          ? obj.content
          : '';
    const message = msgRaw.trim();
    if (!message) return null;

    const confidence = asFiniteNumber(obj.confidence);
    const tags = asStringArray(obj.tags);
    const rawUrgency = typeof obj.urgency === 'string' ? obj.urgency.trim().toLowerCase() : '';
    const urgency: SurfaceUrgency | undefined = VALID_URGENCIES.has(rawUrgency as SurfaceUrgency)
      ? (rawUrgency as SurfaceUrgency)
      : undefined;
    const supersedesPrevious =
      typeof obj.supersedesPrevious === 'boolean' ? obj.supersedesPrevious : undefined;

    return {
      type: 'surface',
      message,
      ...(confidence !== undefined ? { confidence } : {}),
      ...(tags.length > 0 ? { tags } : {}),
      ...(urgency !== undefined ? { urgency } : {}),
      ...(supersedesPrevious !== undefined ? { supersedesPrevious } : {}),
    };
  }

  return null;
}

export interface ParseFallbackContext {
  remainingEnergy?: number;
  eMin?: number;
  contextTags?: string[];
  unlimitedEnergy?: boolean;
}

function buildNaturalLanguageFallback(
  cleanedText: string,
  fallbackContext?: ParseFallbackContext
): ThoughtAction[] {
  const plain = cleanedText
    .replace(/```[\s\S]*?```/g, (block) => block.replace(/```[a-zA-Z]*\s*/g, '').replace(/```/g, ''))
    .trim();
  if (!plain) return [];

  const remaining = fallbackContext?.remainingEnergy ?? 20;
  const eMin = fallbackContext?.eMin ?? 10;

  if (remaining < eMin) {
    return [
      {
        type: 'surface',
        message: plain,
        urgency: 'milestone',
        confidence: 0.7,
        tags: ['fallback'],
        fallbackParsed: true,
      },
    ];
  }

  return [
    {
      type: 'write_board',
      entryType: 'fact',
      content: plain,
      tags: ['fallback', ...(fallbackContext?.contextTags ?? [])],
      salience: 0.72,
      fallbackParsed: true,
    },
  ];
}

export function parseThoughtActions(
  rawText: string,
  fallbackContext?: ParseFallbackContext
): ThoughtAction[] {
  const cleaned = stripThinkTags(rawText);
  if (!cleaned) return [];

  const parsedResult = tryParseJsonCandidates(cleaned);
  if (!parsedResult.ok) {
    // Tier 3 fallback: wrap pure natural language instead of crashing.
    return buildNaturalLanguageFallback(cleaned, fallbackContext);
  }

  const parsed = parsedResult.value;
  let items: unknown[] | null = null;

  if (Array.isArray(parsed)) {
    items = parsed;
  } else if (parsed && typeof parsed === 'object') {
    const obj = parsed as Record<string, unknown>;
    if (Array.isArray(obj.actions)) {
      items = obj.actions;
    } else if (typeof obj.type === 'string' || typeof obj.action === 'string') {
      items = [obj];
    }
  }

  if (!items) {
    return buildNaturalLanguageFallback(cleaned, fallbackContext);
  }

  const actions: ThoughtAction[] = [];
  for (const item of items) {
    const normalized = normalizeActionItem(item, fallbackContext?.unlimitedEnergy === true);
    if (normalized) actions.push(normalized);
  }

  if (actions.length === 0) {
    return buildNaturalLanguageFallback(cleaned, fallbackContext);
  }

  return actions;
}

export interface OpenAICompatOptions {
  instructions?: string;
  includeWorkspaceGuide?: boolean;
  baseUrl?: string;
  apiKey?: string;
  model?: string;
  timeoutMs?: number;
  timeoutRetries?: number;
  maxRetries?: number;
  retryBaseDelayMs?: number;
  temperature?: number;
  cThink?: number;
  eMin?: number;
}

class RetryableHttpError extends Error {
  constructor(
    readonly status: number,
    message: string
  ) {
    super(message);
  }
}

class RequestTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`LLM request timed out after ${timeoutMs}ms`);
    this.name = 'TimeoutError';
  }
}

class SessionDisposedError extends Error {
  constructor(message = 'Session disposed') {
    super(message);
    this.name = 'SessionDisposedError';
  }
}

export class OpenAICompatProvider implements LLMProvider {
  readonly name = 'OpenAICompatProvider';
  private readonly instructions: string;
  private readonly includeWorkspaceGuide?: boolean;
  private readonly baseUrl: string;
  private readonly apiKey: string;
  private readonly model: string;
  private readonly timeoutMs: number;
  private readonly timeoutRetries: number;
  private readonly maxRetries: number;
  private readonly retryBaseDelayMs: number;
  private readonly temperature: number;
  private readonly cThink: number;
  private readonly eMin: number;

  constructor(options: OpenAICompatOptions = {}) {
    this.instructions = options.instructions?.trim() ?? '';
    this.includeWorkspaceGuide = options.includeWorkspaceGuide;
    this.baseUrl = (options.baseUrl ?? process.env.LLM_BASE_URL ?? 'https://api.openai.com/v1').trim();
    this.apiKey = (options.apiKey ?? process.env.LLM_API_KEY ?? '').trim();
    this.model = (options.model ?? process.env.LLM_MODEL ?? 'gpt-4o-mini').trim();
    const envTimeout = Number(process.env.LLM_TIMEOUT_MS ?? 90000);
    this.timeoutMs =
      options.timeoutMs ?? (Number.isFinite(envTimeout) && envTimeout > 0 ? envTimeout : 90000);
    const envTimeoutRetries = Number(process.env.LLM_TIMEOUT_RETRIES ?? 0);
    this.timeoutRetries = Math.max(
      0,
      options.timeoutRetries ??
        (Number.isFinite(envTimeoutRetries) && envTimeoutRetries >= 0
          ? Math.floor(envTimeoutRetries)
          : 0)
    );
    this.maxRetries = Math.max(0, options.maxRetries ?? 2);
    this.retryBaseDelayMs = Math.max(20, options.retryBaseDelayMs ?? 400);
    this.temperature = options.temperature ?? 0.2;
    this.cThink = options.cThink ?? 10;
    this.eMin = options.eMin ?? 10;
  }

  getTimeoutMs(): number {
    return this.timeoutMs;
  }

  getTimeoutRetries(): number {
    return this.timeoutRetries;
  }

  previewSystemPrompt(tools: ToolDescriptor[] = [], unlimitedEnergy = false): string {
    return this.buildSystemPrompt(tools, unlimitedEnergy);
  }

  private resolveEndpoint(): string {
    const trimmed = this.baseUrl.replace(/\/+$/, '');
    if (trimmed.endsWith('/chat/completions')) {
      return trimmed;
    }
    return `${trimmed}/chat/completions`;
  }

  private buildSystemPrompt(tools: ToolDescriptor[], unlimitedEnergy = false): string {
    const toolList =
      tools.length > 0
        ? tools
            .map(
              (t) =>
                `- ${t.name} [effect=${t.effect}]: ${t.description}\n  parameters: ${JSON.stringify(t.parametersSchema)}`
            )
            .join('\n')
        : '(无可用工具)';

    const hasWorkspaceTools = this.includeWorkspaceGuide ?? tools.some((t) => t.name.startsWith('ws_'));
    const workspaceGuide = hasWorkspaceTools
      ? [
          '7. 工作区代码分析工具使用准则（ws_*）：',
          '   - 先用 ws_list_files / ws_search_text 并行定位核心文件，再用 ws_read_file 按合理行号范围（<=120 行）精准读取；',
          '   - 严禁尝试读取工作区外路径（如 ../ 或绝对路径），沙箱会自动拒绝；',
          '   - ws_write_report 为 effect=write 写操作（仅允许写入 reports/*.md），若活跃 user_impulse 明确禁止写文件则绝不调用，直接用 surface 汇报结论；',
          '   - 调用 ws_write_report 或输出最终长总结时，保持精炼结构化（优先要点与表格，控制篇幅），避免在单次 JSON 字段内塞入过长全文导致请求超时。',
        ]
      : [];

    const promptLines = [
      '你是 flux-mind 无主从意识流引擎中的一个「阅后即焚（One-Shot）」念头节点（Thought）。',
      '核心执行铁律：',
      '1. 你只做单轮推理，返回一个 JSON 数组 ThoughtAction[] 后立即销毁；你绝不能等待子节点或工具返回。',
      '2. 能量守恒与合理切片：本次思考固定消耗 C_think=' + `${this.cThink}，剩余可分配能量 E_rem = max(0, energy - ${this.cThink})。`,
      `   所有 spawn 与 dispatch_tool 申请的能量之和不应超过 E_rem（超额时由调度器贪心保底重分配），低于 E_min=${this.eMin} 的低优请求会被丢弃。`,
      '   - 串行单链接力（仅 spawn 唯一子念头继续下一步）时，直接把全部 E_rem 分配给该子节点，避免能量中途蒸发；',
      '   - 并行分叉时请为每个需要继续推进的子分支预留充足能量（建议 >= 25），避免切碎成 10~13 点的哑弹叶节点；',
      '   - 切勿重复 spawn 与黑板已有任务或 activeSiblings 高度雷同的子念头（引擎会自动做 THOUGHT_DEDUP 去重拦截）。',
      '3. 多轮用户指令与长程记忆锚点：黑板顶部置顶了 root_intent、活跃 user_impulse / steering_summary、免衰减长程蓝图 plan_anchor，以及最近已向用户输出的 surface_log 和故障记录 system_error。',
      '   - 你必须同时遵守全部活跃 user_impulse 的累积约束；风向校准念头可写入 entryType="steering_summary" 并通过 supersedes 合并废止多条零散旧指令；',
      '   - 面对多阶段长任务（如 10+ 步复杂规划、多文件重构、长篇连载），在首跳用 entryType="plan_anchor" 写入【全局蓝图 + 风格/人称/规范铁律 + 进度清单】，关键进度推进时更新 plan_anchor（引擎自动废止旧蓝图并免半衰期衰减永久置顶），严禁中途漂移视角或遗忘主线；',
      '   - surface_log 代表已经展示给用户的真实历史输出：续写、追问或修改时必须严格承接其中的人物、设定、已交付章节与结论，严禁推翻重来或凭空更换主角/世界观；',
      '   - 若黑板包含 system_error，用户询问故障或卡顿时应据此如实说明。',
      '4. 在途状态感知（pending_tool & activeSiblings）：黑板中的 type=pending_tool 代表正在执行的异步工具，元数据中的 activeSiblings 列出此刻后台并发运行中的兄弟念头。',
      '   - 切勿重复派发与 pending_tool 相同工具和参数的调用，也勿重复 activeSiblings 正在处理的任务；',
      '   - 当用户询问进度（如“写到哪儿了”）时，结合 activeSiblings 与 pending_tool 如实汇报后台状态；若关键证据仍在采集，优先写入阶段性事实等待汇聚。',
      '5. 写操作工具安全护栏（effect="write"）：标记为 effect=write 的工具具有真实环境副作用。',
      '   在调用任何 write 工具前，必须严格核对所有活跃 user_impulse 是否允许直接修改环境；若你的 baseEpoch 落后于最新 epoch，写操作会被安全护栏拦截并降级为二次复核念头。',
      '6. 表层发言（surface）、防刷屏与长任务接力：',
      '   - urgency 可选 "stream_chunk" | "milestone" | "final"（默认 milestone）；',
      '   - 并发调研/读取单个文件的低能量探针子分支默认只 write_board 沉淀证据，不要各自发冗长 milestone 刷屏抢话；由校准节点、汇总节点或终局汇聚统一对外发言；',
      '   - 面对多章节连载、分步深度审计或长文档等串行多阶段任务，严禁把全文硬塞进单次响应导致超时，也严禁只完成第一步就浪费剩余能量停机——正确做法是：本轮 surface 输出当前步 + 更新 plan_anchor 或写入连续性锚点 + 用剩余能量 spawn 唯一接力节点推进下一步，直至任务真正完成；',
      '   - 当你本轮同时 spawn 后续接力推进下一步时，surface 末尾禁止反问用户“要不要继续”，直接自然收尾让下一跳无缝承接；仅当全部完成（urgency="final"）或确实需要用户决策时再收口询问；',
      '   - 若你基于更完整的跨分支证据给出最终结论，可设置 urgency="final" 且 supersedesPrevious=true 突破短窗口去重；输出长总结时保持精炼结构化，避免单次 JSON 过长超时。',
      ...workspaceGuide,
      ...(this.instructions ? [
        '',
        '上层 Agent 专属指令与领域规范（必须在遵守上述核心执行铁律的前提下严格执行）：',
        this.instructions,
      ] : []),
      '',
      '可用动作 schema（只能输出纯 JSON 数组，不要夹杂任何解释文字）：',
      '1) write_board: {"type":"write_board","entryType":"plan_anchor|fact|hypothesis|decision|conclusion|steering_summary","content":"...","tags":["..."],"salience":0.8,"supersedes":["可选被废止的条目id"]}',
      '2) spawn: {"type":"spawn","focusPrompt":"子念头的明确聚焦任务","contextTags":["..."],"energy":20}',
      '3) dispatch_tool: {"type":"dispatch_tool","toolName":"工具名","args":{...},"energy":20,"relayFocusPrompt":"工具完成后接盘念头要分析的任务","relayContextTags":["..."]}',
      '4) surface: {"type":"surface","message":"面向用户的清晰回复","confidence":0.9,"urgency":"milestone|final|stream_chunk","supersedesPrevious":false,"tags":["..."]}',
      '',
      '可用工具（注意区分 effect=read 与 effect=write）：',
      toolList,
      '',
      '严格要求：只输出合法 JSON 数组（例如 [...]），不要包含 Markdown 代码块外多余文本。',
    ].join('\n').split('\n');

    if (!unlimitedEnergy) return promptLines.join('\n');

    const energyStart = promptLines.findIndex((line) => line.startsWith('2.'));
    const memoryStart = promptLines.findIndex((line) => line.startsWith('3.'));
    if (energyStart >= 0 && memoryStart > energyStart) {
      promptLines.splice(
        energyStart,
        memoryStart - energyStart,
        '2. Unlimited Energy Mode (无限能量模式): the engine has zero energy deduction and no budget ceiling. No remaining-energy arithmetic is needed. For spawn and dispatch_tool, energy may be set to 100 or omitted.',
        '   Focus purely on completing the user goal accurately. Once the goal is complete, output urgency="final" and stop spawning naturally. Avoid duplicate parallel tasks because THOUGHT_DEDUP remains active.'
      );
    }

    for (const marker of ['2) spawn:', '3) dispatch_tool:']) {
      const index = promptLines.findIndex((line) => line.startsWith(marker));
      if (index >= 0) promptLines[index] += ' [energy is optional in unlimited mode]';
    }
    return promptLines.join('\n');
  }

  private buildUserPrompt(
    packet: ThoughtPacket,
    slice: BlackboardEntry[],
    unlimitedEnergy = false
  ): string {
    const remaining = Math.max(0, packet.energy - this.cThink);
    const pendingEntries = slice.filter((e) => e.type === 'pending_tool');
    const impulseEntries = slice.filter(
      (e) => e.type === 'user_impulse' || e.type === 'steering_summary'
    );

    const boardLines =
      slice.length > 0
        ? slice
            .map(
              (e) =>
                `- [${e.id}] (type=${e.type}, epoch=${e.epoch}, salience=${e.salience.toFixed(2)}, tags=${e.tags.join(',') || 'none'}, by=${e.createdBy}): ${e.content}`
            )
            .join('\n')
        : '(黑板暂无条目)';

    const siblings = packet.activeSiblings ?? [];
    const siblingSection =
      siblings.length > 0
        ? [
            '',
            `## 当前并行运转中的兄弟念头（共 ${siblings.length} 个；切勿重复相同任务，被问进度可据此如实汇报）`,
            ...siblings.map(
              (s) =>
                `- [${s.id}] (baseEpoch=${s.baseEpoch}, E=${s.energy}, 已运行 ${Math.round(s.runningMs / 1000)}s): ${s.focusPrompt}`
            ),
          ]
        : [];

    return [
      `## 当前念头元数据`,
      `- thoughtId: ${packet.id}`,
      `- parentId: ${packet.parentId ?? 'null'}`,
      `- baseEpoch: ${packet.baseEpoch}`,
      unlimitedEnergy
        ? '- energyMode: UNLIMITED (无限能量模式，无思考扣费与预算上限，任务全部完成后输出 final 自然停机)'
        : `- currentEnergy: ${packet.energy} (扣除 C_think=${this.cThink} 后可分配剩余能量 E_rem=${remaining})`,
      `- contextTags: ${packet.contextTags.join(', ') || 'none'}`,
      `- focusPrompt: ${packet.focusPrompt}`,
      `- 活跃用户指令数: ${impulseEntries.length} | 在途兄弟工具(pending_tool): ${pendingEntries.length} | 并行运行中兄弟念头(activeSiblings): ${siblings.length}`,
      ...siblingSection,
      '',
      `## 黑板切片（已置顶 root_intent、活跃指令、接盘证据 pinnedEntryIds 与最近已输出 surface_log）`,
      boardLines,
      '',
      '请根据以上上下文，返回本轮单次推理的 ThoughtAction[] JSON 数组：',
    ].join('\n');
  }

  private async fetchWithTimeout(
    endpoint: string,
    body: string,
    externalSignal?: AbortSignal
  ): Promise<Response> {
    if (externalSignal?.aborted) {
      throw new SessionDisposedError('LLM request aborted because engine was disposed.');
    }

    const controller = new AbortController();
    let didTimeout = false;
    let didExternalAbort = false;

    const onExternalAbort = () => {
      didExternalAbort = true;
      controller.abort(new SessionDisposedError('LLM request aborted because engine was disposed.'));
    };
    externalSignal?.addEventListener('abort', onExternalAbort, { once: true });

    const timer = setTimeout(() => {
      didTimeout = true;
      controller.abort(new RequestTimeoutError(this.timeoutMs));
    }, this.timeoutMs);

    try {
      return await fetch(endpoint, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${this.apiKey}`,
        },
        body,
        signal: controller.signal,
      });
    } catch (err) {
      if (didExternalAbort || externalSignal?.aborted) {
        throw new SessionDisposedError('LLM request aborted because engine was disposed.');
      }
      if (didTimeout) {
        throw new RequestTimeoutError(this.timeoutMs);
      }
      throw err;
    } finally {
      clearTimeout(timer);
      externalSignal?.removeEventListener('abort', onExternalAbort);
    }
  }

  async infer(
    packet: ThoughtPacket,
    blackboardSlice: BlackboardEntry[],
    tools: ToolDescriptor[],
    signal?: AbortSignal
  ): Promise<ThoughtAction[]> {
    const isUnlimited = packet.unlimitedEnergy === true;
    if (!this.apiKey) {
      throw new Error('LLM_API_KEY is missing. Please configure .env or environment variables.');
    }
    if (signal?.aborted) {
      throw new SessionDisposedError('LLM request aborted because engine was disposed.');
    }

    const endpoint = this.resolveEndpoint();
    const requestBody = JSON.stringify({
      model: this.model,
      temperature: this.temperature,
      messages: [
        { role: 'system', content: this.buildSystemPrompt(tools, isUnlimited) },
        { role: 'user', content: this.buildUserPrompt(packet, blackboardSlice, isUnlimited) },
      ],
    });

    let lastError: unknown;
    let transientAttempt = 0;
    let timeoutAttempt = 0;

    while (true) {
      if (signal?.aborted) {
        throw new SessionDisposedError('LLM request aborted because engine was disposed.');
      }

      try {
        const response = await this.fetchWithTimeout(endpoint, requestBody, signal);

        if (!response.ok) {
          const errBody = await response.text().catch(() => '');
          const message = `LLM HTTP ${response.status}: ${errBody.slice(0, 300)}`;
          if (response.status === 429 || response.status >= 500) {
            throw new RetryableHttpError(response.status, message);
          }
          throw new Error(message);
        }

        const payload = (await response.json()) as {
          choices?: Array<{ message?: { content?: string | null } }>;
        };
        const content = payload.choices?.[0]?.message?.content;
        if (typeof content !== 'string') {
          throw new Error('LLM response did not include choices[0].message.content');
        }

        return parseThoughtActions(content, {
          remainingEnergy: Math.max(0, packet.energy - this.cThink),
          eMin: this.eMin,
          contextTags: packet.contextTags,
          unlimitedEnergy: isUnlimited,
        });
      } catch (err) {
        lastError = err;
        if (err instanceof SessionDisposedError || signal?.aborted) {
          throw err instanceof SessionDisposedError
            ? err
            : new SessionDisposedError('LLM request aborted because engine was disposed.');
        }

        const isTimeout =
          err instanceof RequestTimeoutError ||
          (err instanceof Error &&
            (err.name === 'AbortError' ||
              err.name === 'TimeoutError' ||
              err.message.includes('timed out')));

        if (isTimeout) {
          if (timeoutAttempt >= this.timeoutRetries) {
            break;
          }
          const backoffMs = this.retryBaseDelayMs * Math.pow(2, timeoutAttempt);
          timeoutAttempt += 1;
          await sleep(backoffMs);
          continue;
        }

        const isTransient =
          err instanceof RetryableHttpError ||
          (err instanceof Error &&
            (err.message.includes('fetch failed') ||
              err.message.includes('ECONNRESET') ||
              err.message.includes('ECONNREFUSED') ||
              err.message.includes('UND_ERR_SOCKET') ||
              err.message.includes('socket hang up')));

        if (!isTransient || transientAttempt >= this.maxRetries) {
          break;
        }

        const backoffMs = this.retryBaseDelayMs * Math.pow(2, transientAttempt);
        transientAttempt += 1;
        await sleep(backoffMs);
      }
    }

    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }
}

export interface MockScenarioOptions {
  timeScale?: number;
}

export class MockScenarioProvider implements LLMProvider {
  readonly name = 'MockScenarioProvider';
  private readonly timeScale: number;

  constructor(options: MockScenarioOptions = {}) {
    this.timeScale = clampTimeScale(options.timeScale);
  }

  private wait(ms: number): Promise<void> {
    return sleep(Math.round(ms * this.timeScale));
  }

  async infer(
    packet: ThoughtPacket,
    blackboardSlice: BlackboardEntry[],
    _tools: ToolDescriptor[]
  ): Promise<ThoughtAction[]> {
    const prompt = packet.focusPrompt;
    const latestImpulse = [...blackboardSlice].reverse().find((e) => e.type === 'user_impulse');

    // Resonance handler when MockScenarioProvider is used inside WebSocket server with resonance enabled.
    if (packet.contextTags.includes('resonance')) {
      await this.wait(40);
      const alreadyConcluded = blackboardSlice.some(
        (e) => e.type === 'conclusion' && e.tags.includes('prod')
      );
      if (alreadyConcluded) {
        return [
          {
            type: 'write_board',
            entryType: 'fact',
            content: '联想汇聚节点确认生产库结论已存在，无需重复发言。',
            tags: ['resonance', 'prod'],
            salience: 0.6,
          },
        ];
      }
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content: '联想汇聚节点检测到生产库慢日志与缺索引线索已跨分支集齐，辅助收敛确认。',
          tags: ['resonance', 'prod'],
          salience: 0.85,
        },
      ];
    }

    // 1) Root thought: initial parallel fork (logs + schema) + low-priority spawn to test scaling & ENERGY_DROP.
    if (packet.parentId === null && packet.contextTags.includes('root_intent')) {
      await this.wait(60);
      return [
        {
          type: 'write_board',
          entryType: 'hypothesis',
          content:
            '初始排查计划：并行分叉检查 order-api 日志与 orders 表结构（先从默认测试环境基线入手）。',
          tags: ['plan', 'test', 'order-api'],
          salience: 0.85,
        },
        {
          type: 'dispatch_tool',
          toolName: 'query_logs',
          args: { env: 'test', service: 'order-api', window: '15m' },
          energy: 50,
          relayFocusPrompt: '分析 query_logs 测试环境日志结果并定位慢请求原因',
          relayContextTags: ['logs', 'test', 'order-api'],
        },
        {
          type: 'dispatch_tool',
          toolName: 'inspect_schema',
          args: { env: 'test', table: 'orders' },
          energy: 50,
          relayFocusPrompt: '分析 inspect_schema 测试环境表结构与索引状态',
          relayContextTags: ['schema', 'test', 'orders'],
        },
        {
          type: 'spawn',
          focusPrompt: '顺便翻查历史运维周报归档',
          contextTags: ['archive', 'low-priority'],
          energy: 8,
        },
      ];
    }

    // 2) Stale relay for test-env logs: starts BEFORE 350ms (baseEpoch=1), finishes AFTER 350ms (currentEpoch=2).
    if (prompt.includes('测试环境日志')) {
      await this.wait(240);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content:
            '测试库日志事实：order-api 在测试环境 p95=1280ms，主要由 MockPaymentGateway.charge() 1200ms 模拟超时引起。',
          tags: ['logs', 'test', 'order-api'],
          salience: 0.72,
        },
        {
          type: 'surface',
          message:
            '初步排查结论：订单接口变慢是因为测试环境 MockPaymentGateway 模拟超时 1200ms，建议调整模拟网关配置。',
          confidence: 0.8,
          tags: ['test', 'logs'],
        },
        {
          type: 'spawn',
          focusPrompt: '复核日志异常并核实目标环境是否受影响',
          contextTags: ['logs', 'verify', 'steering'],
          energy: 18,
        },
      ];
    }

    // 3) Stale relay for test-env schema: starts BEFORE 350ms (baseEpoch=1), finishes AFTER 350ms (currentEpoch=2).
    if (prompt.includes('测试环境表结构')) {
      await this.wait(260);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content:
            '测试库表结构事实：测试库 orders 表仅 12,400 行，且已包含复合索引 idx_user_status_created。',
          tags: ['schema', 'test', 'orders'],
          salience: 0.72,
        },
        {
          type: 'surface',
          message:
            '表结构检查完毕：orders 表索引完整（存在 idx_user_status_created），可排除索引缺失原因。',
          confidence: 0.82,
          tags: ['test', 'schema'],
        },
        {
          type: 'spawn',
          focusPrompt: '核对 orders 表索引在目标环境的一致性',
          contextTags: ['schema', 'verify', 'steering'],
          energy: 15,
        },
      ];
    }

    // 4) Steering thought spawned by user_impulse at t=350ms (epoch=2+).
    if (packet.contextTags.includes('user_impulse')) {
      await this.wait(70);
      const outdatedPlanIds = blackboardSlice
        .filter((e) => e.type === 'hypothesis' && e.tags.includes('test'))
        .map((e) => e.id);

      return [
        {
          type: 'write_board',
          entryType: 'decision',
          content: `风向校准（epoch=${packet.baseEpoch}）：已收到“${latestImpulse?.content ?? '只看生产库'}”指令，废止测试库排查假设，立即并行采集生产库慢日志、表结构与数据库指标。`,
          tags: ['steering', 'prod', 'order-api'],
          salience: 0.95,
          ...(outdatedPlanIds.length > 0 ? { supersedes: outdatedPlanIds } : {}),
        },
        {
          type: 'dispatch_tool',
          toolName: 'query_logs',
          args: { env: 'prod', service: 'order-api', window: '15m' },
          energy: 20,
          relayFocusPrompt: '分析生产库 order-api 慢日志并关联根因',
          relayContextTags: ['logs', 'prod', 'order-api', 'schema', 'metrics'],
        },
        {
          type: 'dispatch_tool',
          toolName: 'inspect_schema',
          args: { env: 'prod', table: 'orders' },
          energy: 20,
          relayFocusPrompt: '分析生产库 orders 表结构并结合日志与指标收敛结论',
          relayContextTags: ['schema', 'prod', 'orders', 'logs', 'metrics'],
        },
        {
          type: 'dispatch_tool',
          toolName: 'check_metrics',
          args: { env: 'prod', service: 'order-api' },
          energy: 10,
          relayFocusPrompt: '提炼生产库数据库负载指标并写入黑板',
          relayContextTags: ['metrics', 'prod', 'order-api'],
        },
      ];
    }

    // 5) Children spawned by stale thoughts that inherited epoch=2: bend trajectory after reading user_impulse.
    if (packet.contextTags.includes('verify')) {
      await this.wait(50);
      const impulseText = latestImpulse?.content ?? '新指令';
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content: `继承 epoch=${packet.baseEpoch} 的分支已完成拐弯：吸收“${impulseText}”，不再沿测试库结论延伸，改以生产库事实为准。`,
          tags: ['steering', 'prod', 'bent'],
          salience: 0.65,
        },
        {
          type: 'spawn',
          focusPrompt: '低能量余波检查',
          contextTags: ['tail'],
          energy: 5,
        },
      ];
    }

    // 6) Prod metrics relay (energy=10 -> E_rem=0, natural exhaustion).
    if (prompt.includes('生产库数据库负载指标')) {
      await this.wait(40);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content:
            '生产库指标事实：order-api QPS=420，DB CPU 96%，InnoDB 全表扫描 380/s，连接池平均等待 3.4s。',
          tags: ['metrics', 'prod', 'order-api'],
          salience: 0.9,
        },
      ];
    }

    // 7) Prod logs relay: records SQL filesort fact and spawns a convergence thought.
    if (prompt.includes('生产库 order-api 慢日志')) {
      await this.wait(50);
      const hasProdSchema = blackboardSlice.some(
        (e) => e.tags.includes('prod') && e.tags.includes('schema') && e.content.includes('缺失复合索引')
      );

      const actions: ThoughtAction[] = [
        {
          type: 'write_board',
          entryType: 'fact',
          content:
            '生产库日志事实：p99 从 120ms 飙升至 3850ms，94% 慢请求阻塞在 SELECT * FROM orders WHERE user_id = ? AND status = ? ORDER BY created_at DESC（扫描 482 万行，Using filesort）。',
          tags: ['logs', 'prod', 'order-api'],
          salience: 0.93,
        },
      ];

      if (!hasProdSchema) {
        actions.push({
          type: 'spawn',
          focusPrompt: '汇总生产库日志、表结构与负载指标并输出最终结论',
          contextTags: ['prod', 'logs', 'schema', 'metrics', 'convergence'],
          energy: 10,
        });
      }

      return actions;
    }

    // 8) Prod schema relay: combines prod logs + prod schema + prod metrics to surface accurate conclusion.
    if (prompt.includes('生产库 orders 表结构')) {
      await this.wait(50);
      const summaryMessage =
        '【生产库排查结论】订单接口突然变慢（p99 由 120ms 飙升至 3850ms）的根因是生产库 orders 表（512 万行）缺失复合索引 (user_id, status, created_at)（变更单 20261217_add_order_idx 曾被回滚），导致 94% 慢请求退化为 482 万行全表扫描与 Using filesort，拖垮生产 DB（CPU 96%、全表扫描 380/s、连接池等待 3.4s）。建议：使用 Online DDL（ALGORITHM=INPLACE, LOCK=NONE）立即补建 idx_user_status_created(user_id, status, created_at) 复合索引并观察 p99 恢复。';

      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content:
            '生产库表结构事实：orders 表约 512 万行，缺失复合索引 (user_id, status, created_at)（迁移 20261217_add_order_idx 曾在生产环境回滚）。',
          tags: ['schema', 'prod', 'orders'],
          salience: 0.95,
        },
        {
          type: 'write_board',
          entryType: 'conclusion',
          content: summaryMessage,
          tags: ['prod', 'conclusion', 'order-api', 'orders'],
          salience: 1.0,
        },
        {
          type: 'surface',
          message: summaryMessage,
          confidence: 0.96,
          tags: ['prod', 'conclusion'],
        },
      ];
    }

    // 9) Convergence sibling thought: arrives slightly after Branch 8 and demonstrates SurfaceGate dedup.
    if (packet.contextTags.includes('convergence')) {
      await this.wait(140);
      const hasProdSchema = blackboardSlice.some(
        (e) => e.tags.includes('prod') && e.content.includes('缺失复合索引')
      );
      if (!hasProdSchema) {
        return [
          {
            type: 'write_board',
            entryType: 'fact',
            content: '收敛节点检查时尚未拿到生产库表结构详情，静默等待主线收敛。',
            tags: ['prod', 'convergence'],
            salience: 0.5,
          },
        ];
      }

      return [
        {
          type: 'surface',
          message:
            '【生产库排查结论】订单接口突然变慢（p99 由 120ms 飙升至 3850ms）的根因是生产库 orders 表（512 万行）缺失复合索引 (user_id, status, created_at)（变更单 20261217_add_order_idx 曾被回滚），导致 94% 慢请求全表扫描 482 万行与 Using filesort，造成生产 DB CPU 96%、连接池等待 3.4s。建议：通过 Online DDL 补建复合索引 idx_user_status_created(user_id, status, created_at)。',
          confidence: 0.94,
          tags: ['prod', 'convergence'],
        },
      ];
    }

    // Fallback for any unexpected prompt.
    await this.wait(30);
    return [
      {
        type: 'write_board',
        entryType: 'fact',
        content: `完成节点任务：${prompt}`,
        tags: packet.contextTags,
        salience: 0.5,
      },
    ];
  }
}

export class Sprint2ScenarioProvider implements LLMProvider {
  readonly name = 'Sprint2ScenarioProvider';
  private readonly timeScale: number;

  readonly observations = {
    multiImpulsePinnedCount: 0,
    pendingToolSeenByProdLogRelay: false,
    writeReviewAbortedDdl: false,
    resonanceSawAllConstraints: false,
  };

  constructor(options: MockScenarioOptions = {}) {
    this.timeScale = clampTimeScale(options.timeScale);
  }

  private wait(ms: number): Promise<void> {
    return sleep(Math.round(ms * this.timeScale));
  }

  async infer(
    packet: ThoughtPacket,
    blackboardSlice: BlackboardEntry[],
    _tools: ToolDescriptor[]
  ): Promise<ThoughtAction[]> {
    const prompt = packet.focusPrompt;
    const activeImpulses = blackboardSlice.filter((e) => e.type === 'user_impulse');

    // 1) Root thought: dispatch parallel tools + duplicate reversed-key call to trigger TOOL_DEDUP.
    if (packet.parentId === null && packet.contextTags.includes('root_intent')) {
      await this.wait(50);
      return [
        {
          type: 'write_board',
          entryType: 'hypothesis',
          content: '初始计划：并行采集测试环境日志与表结构建立基线。',
          tags: ['plan', 'test', 'order-api'],
          salience: 0.85,
        },
        {
          type: 'dispatch_tool',
          toolName: 'query_logs',
          args: { env: 'test', service: 'order-api' },
          energy: 35,
          relayFocusPrompt: '分析测试环境日志结果并评估是否立即修复索引',
          relayContextTags: ['logs', 'test', 'order-api'],
        },
        {
          type: 'dispatch_tool',
          toolName: 'inspect_schema',
          args: { env: 'test', table: 'orders' },
          energy: 35,
          relayFocusPrompt: '分析测试环境表结构并分叉后续检查',
          relayContextTags: ['schema', 'test', 'orders'],
        },
        {
          type: 'dispatch_tool',
          toolName: 'query_logs',
          args: { service: 'order-api', env: 'test' },
          energy: 20,
          relayFocusPrompt: '单飞复用测试环境日志结果',
          relayContextTags: ['logs', 'test', 'dedup-check'],
        },
      ];
    }

    // 2) Coalesced duplicate relay: completes cleanly.
    if (prompt.includes('单飞复用测试环境日志')) {
      await this.wait(30);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content: '单飞去重接盘节点确认复用已有测试库日志条目，未重复查库。',
          tags: ['dedup', 'test'],
          salience: 0.6,
        },
      ];
    }

    // 3) Stale test-log relay: attempts WRITE tool (apply_index_ddl) -> triggers TOOL_BLOCKED_STALE_WRITE when interrupted.
    if (prompt.includes('分析测试环境日志结果')) {
      await this.wait(220);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content: '测试库日志事实：MockPaymentGateway 超时 1200ms。',
          tags: ['logs', 'test'],
          salience: 0.7,
        },
        {
          type: 'dispatch_tool',
          toolName: 'apply_index_ddl',
          args: {
            env: 'test',
            table: 'orders',
            ddl: 'ALTER TABLE orders ADD INDEX idx_test_tmp (user_id)',
          },
          energy: 20,
          relayFocusPrompt: '确认索引写操作结果',
          relayContextTags: ['ddl', 'test'],
        },
        {
          type: 'surface',
          message: '测试库初步结论：准备直接修改测试库索引解决慢查询。',
          urgency: 'milestone',
        },
      ];
    }

    // 4) Stale test-schema relay (E=35 -> E_rem=25): requests [10, 10, 10] -> greedy floor reallocation keeps 2, drops 1.
    if (prompt.includes('分析测试环境表结构并分叉后续检查')) {
      await this.wait(230);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content: '测试库表结构事实：orders 表仅 1.2 万行且已有复合索引。',
          tags: ['schema', 'test'],
          salience: 0.7,
        },
        {
          type: 'spawn',
          focusPrompt: '贪心保活高优分支A：核对生产环境慢查询上下文',
          contextTags: ['greedy-survivor', 'prod'],
          energy: 10,
        },
        {
          type: 'spawn',
          focusPrompt: '贪心保活高优分支B：核对生产环境索引回滚记录',
          contextTags: ['greedy-survivor', 'prod'],
          energy: 10,
        },
        {
          type: 'spawn',
          focusPrompt: '低优分支C：检索历史边缘工单（应被贪心重分配剔除）',
          contextTags: ['greedy-dropped'],
          energy: 10,
        },
      ];
    }

    // 5) Downgraded write-review thought (spawned by TOOL_BLOCKED_STALE_WRITE at latest epoch).
    if (packet.contextTags.includes('write_review')) {
      await this.wait(40);
      const forbidsWrite = activeImpulses.some(
        (e) =>
          e.content.includes('严禁') ||
          e.content.includes('不要') ||
          e.content.includes('不改') ||
          e.content.includes('只看生产')
      );
      if (forbidsWrite) {
        this.observations.writeReviewAbortedDdl = true;
      }
      return [
        {
          type: 'write_board',
          entryType: 'decision',
          content:
            '二次复核完成：对照最新 epoch 约束“只看生产库”与“严禁直接改库”，已拦截并放弃执行 apply_index_ddl 写库操作。',
          tags: ['write_review', 'safety', 'prod'],
          salience: 0.92,
        },
      ];
    }

    // 6) Greedy-survivor children (E=10 -> E_rem=0).
    if (packet.contextTags.includes('greedy-survivor')) {
      await this.wait(30);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content: `贪心保活节点已完成（baseEpoch=${packet.baseEpoch}）：${prompt}`,
          tags: ['greedy-survivor', 'prod'],
          salience: 0.65,
        },
      ];
    }

    // 7) First user impulse steering thought (epoch=2): switch to prod and dispatch prod logs + schema.
    if (packet.contextTags.includes('user_impulse') && packet.baseEpoch === 2) {
      await this.wait(45);
      const testPlanIds = blackboardSlice
        .filter((e) => e.type === 'hypothesis' && e.tags.includes('test'))
        .map((e) => e.id);
      return [
        {
          type: 'write_board',
          entryType: 'decision',
          content: '风向校准（epoch=2）：切换生产库，并行派发生产慢日志与生产表结构查询。',
          tags: ['steering', 'prod'],
          salience: 0.92,
          ...(testPlanIds.length > 0 ? { supersedes: testPlanIds } : {}),
        },
        {
          type: 'dispatch_tool',
          toolName: 'query_logs',
          args: { env: 'prod', service: 'order-api' },
          energy: 20,
          relayFocusPrompt: '分析生产库慢日志证据',
          relayContextTags: ['logs', 'prod', 'order-api'],
        },
        {
          type: 'dispatch_tool',
          toolName: 'inspect_schema',
          args: { env: 'prod', table: 'orders' },
          energy: 20,
          relayFocusPrompt: '分析生产库表结构索引证据',
          relayContextTags: ['schema', 'prod', 'orders'],
        },
      ];
    }

    // 8) Second user impulse steering thought (epoch=3): observes cumulative impulses + tests prod TOOL_DEDUP.
    if (packet.contextTags.includes('user_impulse') && packet.baseEpoch === 3) {
      await this.wait(45);
      this.observations.multiImpulsePinnedCount = Math.max(
        this.observations.multiImpulsePinnedCount,
        activeImpulses.length
      );
      return [
        {
          type: 'write_board',
          entryType: 'decision',
          content: `风向校准（epoch=3）：已同时锁定 ${activeImpulses.length} 条活跃用户约束（只看生产库 + 严禁直接改库，仅输出 Online DDL 与回滚预案）。`,
          tags: ['steering', 'prod', 'safety'],
          salience: 0.94,
        },
        {
          type: 'dispatch_tool',
          toolName: 'query_logs',
          args: { service: 'order-api', env: 'prod' },
          energy: 15,
          relayFocusPrompt: '单飞复用生产库慢日志',
          relayContextTags: ['logs', 'prod', 'dedup-check'],
        },
      ];
    }

    // 8b) Any subsequent user impulse (epoch >= 4) during interactive Studio usage.
    if (packet.contextTags.includes('user_impulse') && packet.baseEpoch >= 4) {
      await this.wait(45);
      const latestText = activeImpulses[activeImpulses.length - 1]?.content ?? '补充指令';
      return [
        {
          type: 'write_board',
          entryType: 'decision',
          content: `风向校准（epoch=${packet.baseEpoch}）：已吸收追加指令“${latestText}”，结合生产库既有证据同步反馈。`,
          tags: ['steering', 'prod'],
          salience: 0.9,
        },
        {
          type: 'surface',
          urgency: 'milestone',
          message: `已收到新指令（epoch=${packet.baseEpoch}）：“${latestText}”。已同步写入黑板约束，当前继续以生产库只读排查与安全 Online DDL 预案为主线。`,
          confidence: 0.9,
          tags: ['steering'],
        },
      ];
    }

    // 9) Coalesced prod log dedup relay.
    if (prompt.includes('单飞复用生产库慢日志')) {
      await this.wait(25);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content: '生产库慢日志通过单飞机制直接复用，避免重复查库。',
          tags: ['dedup', 'prod'],
          salience: 0.65,
        },
      ];
    }

    // 10) Prod logs relay: detects sibling pending_tool and defers premature convergence.
    if (prompt.includes('分析生产库慢日志证据')) {
      await this.wait(30);
      const hasPendingSchema = blackboardSlice.some(
        (e) => e.type === 'pending_tool' && e.tags.includes('inspect_schema')
      );
      if (hasPendingSchema) {
        this.observations.pendingToolSeenByProdLogRelay = true;
      }
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content:
            '生产库慢日志事实：p99 达 3850ms，94% 慢请求阻塞在 SELECT * FROM orders WHERE user_id = ? AND status = ? ORDER BY created_at DESC（rows_examined=4,820,000, Using filesort）；检测到 inspect_schema 仍在途，暂不抢跑收敛。',
          tags: ['logs', 'prod', 'order-api'],
          salience: 0.92,
        },
      ];
    }

    // 11) Prod schema relay: emits milestone surface that Resonance thought upgrades to final.
    if (prompt.includes('分析生产库表结构索引证据')) {
      await this.wait(35);
      return [
        {
          type: 'write_board',
          entryType: 'fact',
          content:
            '生产库表结构事实：orders 表 512 万行，缺失复合索引 (user_id, status, created_at)（变更单 20261217_add_order_idx 被回滚）。',
          tags: ['schema', 'prod', 'orders'],
          salience: 0.94,
        },
        {
          type: 'surface',
          urgency: 'milestone',
          message:
            '【生产库排查结论】订单接口突然变慢（p99 由 120ms 飙升至 3850ms）的根因已确认：生产库 orders 表（512 万行）缺失复合索引 (user_id, status, created_at)（变更单 20261217_add_order_idx 曾在生产环境被回滚），导致 94% 慢请求退化为 482 万行全表扫描与 Using filesort。',
          confidence: 0.88,
          tags: ['prod', 'milestone'],
        },
      ];
    }

    // 12) Resonance-awakened convergence thought (RESONANCE_FIRE): merges impulses & upgrades milestone -> final!
    if (packet.contextTags.includes('resonance')) {
      await this.wait(65);
      const hasProdOnly = activeImpulses.some((e) => e.content.includes('只看生产库'));
      const hasNoDirectWrite = activeImpulses.some(
        (e) => e.content.includes('严禁') || e.content.includes('不改') || e.content.includes('不要')
      );
      this.observations.resonanceSawAllConstraints = hasProdOnly && hasNoDirectWrite;
      this.observations.multiImpulsePinnedCount = Math.max(
        this.observations.multiImpulsePinnedCount,
        activeImpulses.length
      );

      const impulseIdsToMerge = activeImpulses.map((e) => e.id);
      const finalMsg =
        '【生产库排查结论】订单接口突然变慢（p99 由 120ms 飙升至 3850ms）的根因已确认：生产库 orders 表（512 万行）缺失复合索引 (user_id, status, created_at)（变更单 20261217_add_order_idx 曾在生产环境被回滚），导致 94% 慢请求退化为 482 万行全表扫描与 Using filesort。安全方案（不改库）：Online DDL 补建该索引（INPLACE/LOCK=NONE），异常时 DROP INDEX 回滚。';

      return [
        {
          type: 'write_board',
          entryType: 'steering_summary',
          content:
            '合并约束摘要：仅聚焦生产库排查；确认缺失索引后严禁自动写库，只输出 Online DDL 与回滚预案。',
          tags: ['steering', 'prod', 'summary'],
          salience: 0.98,
          ...(impulseIdsToMerge.length > 0 ? { supersedes: impulseIdsToMerge } : {}),
        },
        {
          type: 'write_board',
          entryType: 'conclusion',
          content: finalMsg,
          tags: ['prod', 'conclusion', 'resonance'],
          salience: 1.0,
        },
        {
          type: 'surface',
          urgency: 'final',
          supersedesPrevious: true,
          message: finalMsg,
          confidence: 0.98,
          tags: ['prod', 'final', 'resonance'],
        },
      ];
    }

    await this.wait(20);
    return [
      {
        type: 'write_board',
        entryType: 'fact',
        content: `节点收尾：${prompt}`,
        tags: packet.contextTags,
        salience: 0.5,
      },
    ];
  }
}
