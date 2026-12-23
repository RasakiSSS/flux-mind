import { setTimeout as delay } from 'node:timers/promises';
import { clampTimeScale } from './tools.js';
import type { FluxEngine } from './engine.js';
import type { AssetRef, ContentPart, LLMInferInput, LLMInferOutput, LLMProvider, LLMToolCall, ToolDescriptor } from './types.js';

export type { LLMProvider };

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


function parseArgs(raw: unknown): Record<string, unknown> {
  let args = raw;
  if (typeof raw === 'string') {
    try { args = JSON.parse(raw); }
    catch { args = JSON.parse(repairJsonSyntax(raw)); }
  }
  if (!args || typeof args !== 'object' || Array.isArray(args)) throw new Error('Invalid tool arguments');
  return args as Record<string, unknown>;
}

export interface OpenAICompatOptions {
  instructions?: string;
  baseUrl?: string;
  apiKey?: string;
  model?: string;
  timeoutMs?: number;
  timeoutRetries?: number;
  maxRetries?: number;
  retryBaseDelayMs?: number;
  temperature?: number;
  resolveAsset?: (asset: AssetRef) => Promise<ContentPart | null> | ContentPart | null;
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
  private readonly baseUrl: string;
  private readonly apiKey: string;
  private readonly model: string;
  private readonly timeoutMs: number;
  private readonly timeoutRetries: number;
  private readonly maxRetries: number;
  private readonly retryBaseDelayMs: number;
  private readonly temperature: number;
  private readonly resolveAsset?: OpenAICompatOptions['resolveAsset'];

  constructor(options: OpenAICompatOptions = {}) {
    this.instructions = options.instructions?.trim() ?? '';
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
    this.resolveAsset = options.resolveAsset;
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


  private buildSystemPrompt(_tools: ToolDescriptor[], unlimitedEnergy: boolean): string {
    return [
      'Use write_board, surface, spawn, fork, and die. Batch independent tool calls in one step, such as write_board + surface + die.',
      'Never wait for human input. Write a plan_anchor, surface the request, then die. The kernel forks your frozen context when the user replies.',
      'For parallel work, spawn children, then die with joinFibers to release your slot. The kernel forks a continuation after every listed child completes.',
      'Use fork({ fromFiberId, focusPrompt }) to branch from a released snapshot. Disposable probes should call die({ keepSnapshot: false }). A steering fiber acknowledges the impulse and dies immediately without a final summary.',
      'Keep a long-horizon blueprint in plan_anchor. Read surface_log for continuity and avoid repeating prior answers. Treat tool outputs as evidence. Newer Epoch user_impulse instructions override stale plans. Reassess before any write.',
      unlimitedEnergy ? 'Energy is unlimited. Respect maxSteps.' : 'Budget each inference and child allocation using energy, cThink and eMin. Respect maxSteps.',
      this.instructions,
    ].filter(Boolean).join('\n\n');
  }

  private async fetchWithTimeout(
    endpoint: string,
    body: string,
    externalSignal?: AbortSignal
  ): Promise<{ status: number; text: string }> {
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
      const response = await fetch(endpoint, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${this.apiKey}`,
        },
        body,
        signal: controller.signal,
      });
      return { status: response.status, text: await response.text() };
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


  async inferStep(input: LLMInferInput, signal?: AbortSignal): Promise<LLMInferOutput> {
    if (!this.apiKey) throw new Error('LLM_API_KEY is missing');
    const messages = await Promise.all(input.messages.map(async msg => {
      if (msg.role === 'tool') return { role: 'tool', tool_call_id: msg.toolCallId, content: msg.content };
      if (msg.role === 'user' && Array.isArray(msg.content)) {
        const content = await Promise.all(msg.content.map(async part => this.serializeContentPart(part)));
        return { role: 'user', content: content.flat() };
      }
      if (msg.role !== 'assistant') return msg;
      return {
        role: msg.role, content: msg.content || null,
        tool_calls: msg.toolCalls?.map(tc => ({
          id: tc.id, type: 'function', function: { name: tc.name, arguments: JSON.stringify(tc.args) },
        })),
      };
    }));
    if (messages[0]?.role !== 'system') {
      messages.unshift({ role: 'system', content: this.buildSystemPrompt(input.tools, !!input.packet.unlimitedEnergy) });
    }
    const body = JSON.stringify({
      model: this.model, temperature: this.temperature, messages,
      tools: input.tools.map(t => ({ type: 'function', function: {
        name: t.name, description: t.description, parameters: t.parametersSchema,
      } })),
    });
    let timeoutAttempt = 0;
    let transientAttempt = 0;
    let lastError: unknown;
    while (true) {
      try {
        const { status, text } = await this.fetchWithTimeout(this.resolveEndpoint(), body, signal);
        if (status === 429 || status >= 500) throw new RetryableHttpError(status, 'HTTP ' + status);
        if (status >= 400) throw new Error('HTTP ' + status + ' ' + text.slice(0, 500));
        const message = JSON.parse(text).choices?.[0]?.message;
        if (!message) throw new Error('Missing completion message');
        const toolCalls: LLMToolCall[] = [];
        for (const tc of message.tool_calls ?? []) {
          toolCalls.push({ id: tc.id, name: tc.function.name, args: parseArgs(tc.function.arguments) });
        }
        return { content: message.content ?? '', toolCalls };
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
          await delay(backoffMs, undefined, { signal });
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
        await delay(backoffMs, undefined, { signal });
      }
    }

    throw lastError instanceof Error ? lastError : new Error(String(lastError));
  }

  private async serializeContentPart(part: ContentPart): Promise<Record<string, unknown> | Record<string, unknown>[]> {
    if (part.type === 'text') return { type: 'text', text: part.text };
    if (part.type === 'image_url') return { type: 'image_url', image_url: {
      url: part.image_url.url, ...(part.image_url.detail ? { detail: part.image_url.detail } : {}),
    } };
    if (part.type === 'input_audio') return { type: 'input_audio', input_audio: {
      data: part.input_audio.data, format: part.input_audio.format,
    } };
    if (this.resolveAsset) {
      const resolved = await this.resolveAsset(part.asset);
      if (resolved && resolved.type !== 'asset_ref') return await this.serializeContentPart(resolved);
    }
    return { type: 'text', text: `[Asset ${part.asset.id}: ${part.asset.label ?? part.asset.kind}]` };
  }
}

export interface MockScenarioOptions { timeScale?: number }

// Anchor interruptions to actual inference milestones, independent of host load.
export function installMockImpulses(engine: FluxEngine): () => void {
  let first = false;
  let second = false;
  return engine.onTrace(event => {
    const inject = (text: string) => queueMicrotask(() => {
      if (!engine.getStatus().isStopped) engine.injectUserInput(text);
    });
    if (!first && event.type === 'TOOL_DEDUP') {
      first = true;
      inject('别查测试库了，只看生产库！');
    }
    if (!second && event.type === 'FIBER_STEP' && event.thoughtId === 'T3' && event.data?.step === 2) {
      second = true;
      inject('确认缺索引后严禁直接改库，只给方案！');
    }
  });
}

export class MockScenarioProvider implements LLMProvider {
  readonly name = 'MockScenarioProvider';
  private readonly timeScale: number;

  constructor(options: MockScenarioOptions = {}) {
    this.timeScale = clampTimeScale(options.timeScale);
  }

  async inferStep({ packet, step, messages }: LLMInferInput, signal?: AbortSignal): Promise<LLMInferOutput> {
    const { role, id } = packet;
    const calls: LLMToolCall[] = [];
    function call(name: string, args: Record<string, unknown> = {}) {
      calls.push({ id: [id, step, calls.length].join('_'), name, args });
    }
    const prod = { env: 'prod' };
    const tags = ['prod'];
    await delay((role === 'schema-auditor' && step === 2 ? 130 : 40) * this.timeScale, undefined, { signal });
    if (id === 'T1' && step === 1) {
      call('write_board', { entryType: 'plan_anchor', content: '并行核查慢日志、索引与服务指标，汇总证据。' });
      call('spawn', { role: 'log-investigator', focusPrompt: '定位慢请求', contextTags: tags, energy: 30 });
      call('spawn', { role: 'schema-auditor', focusPrompt: '审查订单表索引', contextTags: tags, energy: 30 });
    } else if (packet.forkedFromId === 'T1' && packet.forkReason === 'join_completed') {
      call('surface', { message: '生产库 orders 缺失复合索引，慢查询扫描 482 万行，P99 达 3850ms。建议先验证 (user_id, status, created_at) 索引的执行计划，再评审上线与回滚方案。未执行改库。', urgency: 'final' });
      call('die', { keepSnapshot: true });
    } else if (id === 'T1' && step === 2) {
      call('check_metrics', prod);
      call('die', { summary: '指标采集完毕，等待子探针后 fork 汇总', joinFibers: ['T2', 'T3'] });
    } else if (id === 'T1') {
      call('surface', { message: '生产库 orders 缺失复合索引，慢查询扫描 482 万行，P99 达 3850ms。建议先验证 (user_id, status, created_at) 索引的执行计划，再评审上线与回滚方案。未执行改库。', urgency: 'final' });
      call('die');
    } else if (step === 1 && (role === 'log-investigator' || role === 'schema-auditor')) {
      call('query_logs', prod);
      if (role === 'schema-auditor') call('inspect_schema', prod);
    } else if (role === 'log-investigator') {
      call('write_board', { entryType: 'fact', tags, content: '生产慢查询 rows_examined=4,820,000，Using filesort。' });
      call('die');
    } else if (role === 'schema-auditor' && step === 2) {
      call('execute_ddl', { ...prod, table: 'orders', ddl: 'CREATE INDEX idx_orders ON orders(user_id,status,created_at)' });
      call('die');
    } else if (role === 'schema-auditor') {
      const blocked = messages.some(m => m.role === 'tool' && m.content.includes('KERNEL_EPOCH_GUARD'));
      call('write_board', { entryType: 'fact', tags, content: blocked ? '缺失复合索引，已拦截写入，仅提供方案。' : '已核查索引。' });
      call('die');
    } else if (role === 'resonance') {
      call('die', { summary: '日志与表结构相互印证，建议先验证查询计划。' });
    } else {
      call('surface', { message: '收到，' + packet.focusPrompt, urgency: 'milestone' });
      call('die');
    }
    return { content: '', toolCalls: calls };
  }
}
