import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import { DEPTH_BUDGETS, FluxEngine } from './engine.js';
import { MockScenarioProvider, createLLMProvider, resolveLLMConfigFromEnv, parseReasoningEffort, installMockImpulses } from './llm.js';
import { createProdSlowQueryResonanceRule } from './resonance.js';
import { clampTimeScale, createDefaultTools, createLiveDemoTools, InMemoryWorkspace, ToolRegistry } from './tools.js';
import { decodeSessionArchiveZip, encodeSessionArchiveZip, validateSessionFormat } from './session.js';
import type { SessionArchiveData, SessionArchiveMeta } from './types.js';
import type {
  EngineSnapshot,
  LLMProvider,
  TraceEventType,
  WsClientMessage,
  WsServerMessage,
  AssetRef,
  ContentPart,
  LLMProtocol,
  ReasoningEffort,
} from './types.js';

export function loadDotEnv(filePath?: string): boolean {
  const candidates = filePath === undefined
    ? [path.resolve(process.cwd(), '.env'), path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', '.env')]
    : [filePath];
  const source = candidates.find(candidate => fs.existsSync(candidate));
  if (!source) return false;

  const content = fs.readFileSync(source, 'utf8').replace(/^\uFEFF/, '');
  for (const raw of content.split(/\r?\n/)) {
    const line = raw.trim().replace(/^export\s+/, '');
    if (!line || line.startsWith('#')) continue;
    const separator = line.indexOf('=');
    if (separator < 1) continue;
    const key = line.slice(0, separator).trim();
    if (!key || process.env[key]) continue;
    let value = line.slice(separator + 1).trim();
    if (value.length >= 2 && (value[0] === '"' || value[0] === "'") && value.endsWith(value[0])) {
      value = value.slice(1, -1);
    }
    process.env[key] = value;
  }
  return true;
}

const IMMEDIATE_SNAPSHOT_EVENTS = new Set<TraceEventType>([
  'THOUGHT_KILL',
  'EPOCH_BUMP',
  'BOARD_SUPERSEDE',
  'ENGINE_STOPPED',
  'ENGINE_QUIESCENT',
]);

const THROTTLED_SNAPSHOT_EVENTS = new Set<TraceEventType>([
  'THOUGHT_SPAWN',
  'THOUGHT_START',
  'THOUGHT_DIE',
  'THOUGHT_ERROR',
  'THOUGHT_DEDUP',
  'THOUGHT_EVICTED_STALE',
  'BOARD_WRITE',
  'TOOL_DISPATCH',
  'TOOL_DONE',
  'TOOL_DEDUP',
  'RESONANCE_FIRE',
  'SURFACE_PASS',
  'SURFACE_BLOCKED',
  'TOOL_BLOCKED_STALE_WRITE',
  'ENERGY_DROP',
  'SESSION_BUDGET_CAPPED',
]);

const MIME_TYPES: Record<string, string> = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
};

const protocols: LLMProtocol[] = ['openai-chat', 'openai-responses', 'anthropic', 'gemini'];

function hasLiveApiKey(protocol?: LLMProtocol): boolean {
  return (protocol ? [protocol] : protocols).some(p => !!resolveLLMConfigFromEnv(p).apiKey.trim());
}

export interface CreateEngineParams {
  sandboxTools?: boolean;
  prompt: string;
  mode: 'mock' | 'live';
  scenario: 's1' | 's2';
  timeScale: number;
  unlimitedEnergy: boolean;
  initialEnergy: number;
  protocol?: LLMProtocol;
  model?: string;
  reasoningEffort?: ReasoningEffort;
  stream?: boolean;
}

function sanitizeContentParts(value: unknown): ContentPart[] {
  if (!Array.isArray(value)) return [];
  const parts: ContentPart[] = [];
  for (const raw of value.slice(0, 6)) {
    if (!raw || typeof raw !== 'object') continue;
    const part = raw as Record<string, unknown>;
    if (part.type === 'text' && typeof part.text === 'string') {
      parts.push({ type: 'text', text: part.text });
    } else if (part.type === 'image_url' && part.image_url && typeof part.image_url === 'object') {
      const image = part.image_url as Record<string, unknown>;
      if (typeof image.url !== 'string' || !image.url) continue;
      const detail = image.detail === 'auto' || image.detail === 'low' || image.detail === 'high' ? image.detail : undefined;
      parts.push({ type: 'image_url', image_url: { url: image.url, ...(detail ? { detail } : {}) },
        ...(typeof part.label === 'string' ? { label: part.label } : {}), ...(typeof part.mimeType === 'string' ? { mimeType: part.mimeType } : {}) });
    } else if (part.type === 'input_audio' && part.input_audio && typeof part.input_audio === 'object') {
      const audio = part.input_audio as Record<string, unknown>;
      if (typeof audio.data !== 'string' || (audio.format !== 'wav' && audio.format !== 'mp3')) continue;
      parts.push({ type: 'input_audio', input_audio: { data: audio.data, format: audio.format }, ...(typeof part.label === 'string' ? { label: part.label } : {}) });
    } else if (part.type === 'input_file' && part.input_file && typeof part.input_file === 'object') {
      const file = part.input_file as Record<string, unknown>;
      if (typeof file.data !== 'string' || !file.data.trim() || typeof file.mimeType !== 'string' || !file.mimeType.trim()) continue;
      parts.push({ type: 'input_file', input_file: { data: file.data, mimeType: file.mimeType.trim(),
        ...(typeof file.filename === 'string' ? { filename: file.filename } : {}) },
        ...(typeof part.label === 'string' ? { label: part.label } : {}) });
    } else if (part.type === 'asset_ref' && part.asset && typeof part.asset === 'object') {
      const asset = part.asset as Record<string, unknown>;
      if (typeof asset.id !== 'string' || !asset.id.trim() || !['image', 'audio', 'file'].includes(String(asset.kind))) continue;
      const ref: AssetRef = { id: asset.id.trim(), kind: asset.kind as AssetRef['kind'] };
      for (const key of ['mimeType', 'label', 'url'] as const) if (typeof asset[key] === 'string') ref[key] = asset[key] as string;
      if (typeof asset.byteLength === 'number' && Number.isFinite(asset.byteLength) && asset.byteLength >= 0) ref.byteLength = asset.byteLength;
      parts.push({ type: 'asset_ref', asset: ref });
    }
  }
  return parts;
}

export interface FluxServerOptions {
  engine?: FluxEngine;
  createEngine?: (params: CreateEngineParams) => FluxEngine;
  port?: number;
  host?: string;
  publicDir?: string;
  tools?: ToolRegistry;
  snapshotThrottleMs?: number;
  traceFilePath?: string | null;
  quiet?: boolean;
  maxSessionEnergy?: number | null;
  resonanceEnergyPool?: number;
}

export interface FluxServerHandle {
  attachEngine: (engine: FluxEngine, meta?: { mode?: 'mock' | 'live' }) => () => void;
  start: () => Promise<number>;
  close: () => Promise<void>;
  getPort: () => number;
  getEngine: () => FluxEngine | null;
}

function createIdleSnapshot(): EngineSnapshot {
  return {
    timestamp: Date.now(),
    mode: 'idle',
    workspaceDocs: [],
    epoch: 1,
    rootIntentId: null,
    isQuiescent: true,
    isStopped: false,
    activeThoughts: [],
    queuedThoughts: [],
    inFlightTools: [],
    energyLedger: {
      unlimitedEnergy: false,
      cThink: 10,
      eMin: 10,
      maxSessionEnergy: null,
      totalEnergyInjected: 0,
      remainingSessionBudget: null,
      resonanceEnergyPool: 120,
      resonanceEnergyUsed: 0,
    },
    blackboard: {
      totalEntries: 0,
      halfLifeMs: 30_000,
      activeEntries: [],
      allEntries: [],
      supersededIds: [],
    },
    surfaces: {
      passed: [],
      blocked: [],
      blockedCount: 0,
    },
    recentTraces: [],
  };
}

export function createFluxServer(options: FluxServerOptions = {}): FluxServerHandle {
  const requestedPort = options.port ?? Number(process.env.PORT ?? 3210);
  const host = options.host ?? '127.0.0.1';
  const defaultPublicDir = path.resolve(
    path.dirname(fileURLToPath(import.meta.url)),
    '..',
    'public'
  );
  const publicDir = path.resolve(options.publicDir ?? defaultPublicDir);
  const snapshotThrottleMs = Math.max(20, options.snapshotThrottleMs ?? 100);
  const traceFilePath = options.traceFilePath === undefined ? 'trace.jsonl' : options.traceFilePath;
  const quiet = options.quiet === true;

  let boundPort = requestedPort;
  let sessionGeneration = 0;
  let currentEngine: FluxEngine | null = null;
  let currentWorkspace: InMemoryWorkspace | null = null;
  let currentEngineOwned = false;
  let detachCurrentListeners: (() => void) | null = null;
  let currentMode: 'mock' | 'live' | 'idle' = 'idle';
  let currentScenario: 's1' | 's2' = 's2';
  let currentTimeScale = 1;
  let currentMeta: Partial<SessionArchiveMeta> = {};
  let lastSnapshotSentAt = 0;
  let pendingSnapshotTimer: NodeJS.Timeout | null = null;

  const serveStatic = (reqPathname: string, res: http.ServerResponse): void => {
    let decodedPath: string;
    try {
      decodedPath = decodeURIComponent(reqPathname);
    } catch {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Malformed URL path' }));
      return;
    }

    // Explicitly reject raw path traversal attempts.
    if (decodedPath.includes('..') || decodedPath.includes('\0') || decodedPath.includes('\\')) {
      res.writeHead(403, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Forbidden' }));
      return;
    }

    const relativePath = decodedPath === '/' ? 'index.html' : decodedPath.replace(/^\/+/, '');
    const resolved = path.resolve(publicDir, relativePath);
    const publicPrefix = publicDir.endsWith(path.sep) ? publicDir : `${publicDir}${path.sep}`;

    if (resolved !== publicDir && !resolved.startsWith(publicPrefix)) {
      res.writeHead(403, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Forbidden' }));
      return;
    }

    if (!fs.existsSync(resolved) || !fs.statSync(resolved).isFile()) {
      res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: 'Not Found', endpoints: [
        '/', '/health', '/api/config', '/api/session/export', '/api/session/import', '/ws',
      ] }));
      return;
    }

    const ext = path.extname(resolved).toLowerCase();
    const contentType = MIME_TYPES[ext] ?? 'application/octet-stream';
    const content = fs.readFileSync(resolved);
    res.writeHead(200, {
      'Content-Type': contentType,
      'Cache-Control': 'no-cache',
    });
    res.end(content);
  };

  const httpServer = http.createServer((req, res) => {
    const rawUrl = req.url ?? '/';
    const rawPathOnly = rawUrl.split('?')[0] ?? '/';
    const reqUrl = new URL(rawUrl, `http://${req.headers.host ?? 'localhost'}`);

    res.setHeader('Access-Control-Allow-Origin', '*');
    res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
      return;
    }

    const json = (status: number, body: unknown) => {
      res.writeHead(status, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(body));
    };
    if (req.method === 'GET' && reqUrl.pathname === '/api/session/export') {
      if (!currentEngine) return json(400, { error: 'No active session to export.' });
      try {
        const archive = currentEngine.exportSession({
          ...currentMeta, mode: currentMode, scenario: currentScenario, timeScale: currentTimeScale,
        }, currentWorkspace?.list());
        const zip = encodeSessionArchiveZip(archive);
        res.writeHead(200, { 'Content-Type': 'application/zip',
          'Content-Disposition': 'attachment; filename="flux-mind-session-' + Date.now() + '.zip"',
          'Content-Length': zip.length });
        res.end(zip);
      } catch (error) {
        json(500, { error: error instanceof Error ? error.message : 'Session export failed.' });
      }
      return;
    }
    if (req.method === 'POST' && reqUrl.pathname === '/api/session/import') {
      const limit = 16 * 1024 * 1024;
      const mime = req.headers['content-type']?.split(';')[0]?.trim().toLowerCase();
      const tooLarge = () => json(413, { error: 'Archive exceeds 16 MiB.' });
      if (Number(req.headers['content-length']) > limit) {
        req.resume();
        return tooLarge();
      }
      if (mime !== 'application/json' && mime !== 'application/zip' && mime !== 'application/octet-stream') {
        req.resume();
        return json(415, { error: 'Expected ZIP or JSON.' });
      }
      const chunks: Buffer[] = [];
      let size = 0;
      req.on('data', (chunk: Buffer) => {
        if (res.writableEnded) return;
        size += chunk.length;
        if (size > limit) return tooLarge();
        chunks.push(chunk);
      });
      req.on('error', () => {
        if (!res.writableEnded) json(400, { error: 'Incomplete request.' });
      });
      req.on('end', () => {
        if (res.writableEnded) return;
        try {
          const body = Buffer.concat(chunks);
          const payload = mime === 'application/json' ? JSON.parse(body.toString()) : decodeSessionArchiveZip(body);
          const archive = payload?.archive ?? payload;
          validateSessionFormat(archive);
          json(200, importArchive(archive));
        } catch (error) {
          json(400, { error: error instanceof Error ? error.message : 'Session import failed.' });
        }
      });
      return;
    }

    if (req.method === 'GET' && reqUrl.pathname === '/health') {
      const payload = {
        status: 'ok',
        service: 'flux-mind',
        port: boundPort,
        wsPath: '/ws',
        clients: wss.clients.size,
        mode: currentMode,
        engine: currentEngine ? currentEngine.getStatus() : null,
      };
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(payload));
      return;
    }

    if (req.method === 'GET' && reqUrl.pathname === '/api/config') {
      const defaults = resolveLLMConfigFromEnv();
      const envTimeout = Number(process.env.LLM_TIMEOUT_MS ?? 90000);
      const payload = {
        liveAvailable: hasLiveApiKey(),
        defaultProtocol: defaults.protocol,
        defaultReasoningEffort: defaults.reasoningEffort ?? 'off',
        reasoningEfforts: ['off', 'low', 'medium', 'high', 'xhigh', 'max'],
        defaultStream: defaults.stream,
        protocols,
        defaultModel: defaults.model.trim(),
        defaultTimeScale: 6,
        timeScaleRange: { min: 0.5, max: 10 },
        defaultSandboxTools: true,
        liveTools: (options.tools ?? createLiveDemoTools().tools).listDescriptors().map(t => t.name),
        depthPresets: [
          { id: 'quick', label: '快速', energy: DEPTH_BUDGETS.quick },
          { id: 'standard', label: '标准', energy: DEPTH_BUDGETS.standard },
          { id: 'deep', label: '深度', energy: DEPTH_BUDGETS.deep },
          { id: 'long', label: '长任务', energy: DEPTH_BUDGETS.long },
        ],
        liveDefaults: {
          timeoutMs: Number.isFinite(envTimeout) && envTimeout > 0 ? envTimeout : 90000,
          toolDedupTtlMs: 60_000,
          enableQuiescenceGuard: true,
          unlimitedEnergy: false, initialEnergy: DEPTH_BUDGETS.deep, impulseEnergy: DEPTH_BUDGETS.deep, defaultDepth: 'deep',
        },
        scenarios: [{ id: 's2', label: '订单慢查询排查（并发只读去重 + 写拦截 + 规则汇聚）' }],
      };
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify(payload));
      return;
    }

    if (req.method === 'GET') {
      serveStatic(rawPathOnly, res);
      return;
    }

    res.writeHead(405, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'Method Not Allowed' }));
  });

  const wss = new WebSocketServer({ server: httpServer, path: '/ws', maxPayload: 16 * 1024 * 1024 });

  const sendTo = (ws: WebSocket, msg: WsServerMessage): void => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(msg));
    }
  };

  const broadcast = (msg: WsServerMessage): void => {
    const raw = JSON.stringify(msg);
    for (const client of wss.clients) {
      if (client.readyState === WebSocket.OPEN) {
        client.send(raw);
      }
    }
  };

  const buildSnapshot = (): EngineSnapshot => {
    if (!currentEngine) return createIdleSnapshot();
    const recentTraceLimit = Math.min(2000, Math.max(400, currentEngine.getTraceEvents().length));
    const snapshot = currentEngine.getSnapshot(currentMode, recentTraceLimit, { scenario: currentScenario, timeScale: currentTimeScale });
    return { ...snapshot, workspaceDocs: currentWorkspace?.list() ?? snapshot.workspaceDocs ?? [] };
  };

  const clearPendingSnapshot = (): void => {
    if (pendingSnapshotTimer) {
      clearTimeout(pendingSnapshotTimer);
      pendingSnapshotTimer = null;
    }
  };

  const flushSnapshotNow = (): void => {
    clearPendingSnapshot();
    lastSnapshotSentAt = Date.now();
    broadcast({ type: 'state_snapshot', snapshot: buildSnapshot() });
  };

  const scheduleSnapshotBroadcast = (immediate = false): void => {
    if (immediate) {
      flushSnapshotNow();
      return;
    }
    const elapsed = Date.now() - lastSnapshotSentAt;
    if (elapsed >= snapshotThrottleMs) {
      flushSnapshotNow();
      return;
    }
    if (!pendingSnapshotTimer) {
      const waitMs = Math.max(10, snapshotThrottleMs - elapsed);
      pendingSnapshotTimer = setTimeout(() => {
        pendingSnapshotTimer = null;
        flushSnapshotNow();
      }, waitMs);
    }
  };

  const createProvider = (params: CreateEngineParams): LLMProvider => {
    if (params.mode === 'mock') return new MockScenarioProvider({ timeScale: params.timeScale });
    const { protocol = resolveLLMConfigFromEnv().protocol, model, reasoningEffort, stream } = params;
    if (!hasLiveApiKey(protocol)) throw new Error('Missing API key for ' + protocol);
    return createLLMProvider({ protocol, model, reasoningEffort, stream });
  };

  const importArchive = (archive: SessionArchiveData) => {
    const { session, workspaceDocs, energyLedger } = archive;
    if (!session || typeof session.id !== 'string' || !Array.isArray(archive.traces) ||
        !Array.isArray(archive.surfaces?.passed) || !Array.isArray(archive.surfaces?.blocked) ||
        ![energyLedger?.totalEnergyInjected, energyLedger?.resonanceEnergyPool, energyLedger?.resonanceEnergyUsed]
          .every(value => Number.isFinite(value) && value >= 0)) {
      throw new Error('Invalid session archive data.');
    }
    const protocol = session.protocol ?? resolveLLMConfigFromEnv().protocol;
    const mode = session.mode === 'live' && protocols.includes(protocol) && hasLiveApiKey(protocol) ? 'live' : 'mock';
    const scenario = session.scenario === 's1' ? 's1' : 's2';
    const timeScale = mode === 'live' ? 1 : clampTimeScale(session.timeScale);
    const workspace = new InMemoryWorkspace();
    workspace.importDocs(workspaceDocs ?? []);
    const provider = createProvider({ mode, scenario, timeScale, protocol, model: session.model,
      reasoningEffort: session.reasoningEffort, prompt: session.title, initialEnergy: 0,
      unlimitedEnergy: energyLedger.unlimitedEnergy });
    const tools = mode === 'live' ? options.tools ?? createLiveDemoTools({ workspace }).tools : createDefaultTools({ timeScale });
    const engine = new FluxEngine({ provider, tools, traceFilePath, quiet,
      unlimitedEnergy: energyLedger.unlimitedEnergy, maxSessionEnergy: options.maxSessionEnergy,
      enableQuiescenceGuard: mode === 'live', autoReplenishOnIdle: mode === 'live' && options.maxSessionEnergy == null });
    try {
      engine.importSession(archive);
    } catch (error) {
      engine.dispose();
      throw error;
    }
    currentScenario = scenario;
    currentTimeScale = timeScale;
    bindEngine(engine, true, mode, workspace);
    return { ok: true, format: archive.format, session, mode, counts: {
      traces: archive.traces.length, entries: archive.blackboard.entries.length,
      surfaces: archive.surfaces.passed.length, docs: workspace.list().length,
    } };
  };

  const createDefaultEngine = (params: CreateEngineParams) => {
    const { mode, timeScale, unlimitedEnergy } = params;
    const provider = createProvider(params);
    const toolDedupTtlMs =
      mode === 'live' ? 60_000 : Math.max(5000, Math.round(5000 * timeScale));
    const scaledSurfaceDedupWindow = Math.max(8000, Math.round(8000 * timeScale));
    const sandbox = mode === 'live' && !options.tools && params.sandboxTools !== false ? createLiveDemoTools() : null;
    const tools = mode === 'mock' ? createDefaultTools({ timeScale }) : options.tools ?? sandbox?.tools ?? new ToolRegistry();
    const resonanceRules =
      mode === 'mock' ? [createProdSlowQueryResonanceRule({ triggerEnergy: 30 })] : [];

    const engine = new FluxEngine({
      provider,
      tools,
      maxSessionEnergy: options.maxSessionEnergy ?? (mode === 'mock' ? 500 : null),
      defaultImpulseEnergy: mode === 'live' ? DEPTH_BUDGETS.deep : undefined,
      unlimitedEnergy,
      autoReplenishOnIdle: mode === 'live' && options.maxSessionEnergy == null,
      resonanceEnergyPool: options.resonanceEnergyPool ?? 120,
      resonanceRules,
      enableQuiescenceGuard: mode === 'live',
      toolDedupTtlMs,
      dedupWindowMs: scaledSurfaceDedupWindow,
      traceFilePath,
      quiet,
    });
    if (mode === 'mock') installMockImpulses(engine);
    return { engine, workspace: sandbox?.workspace ?? null };
  };

  const releaseEngine = (): void => {
    clearPendingSnapshot();
    detachCurrentListeners?.();
    detachCurrentListeners = null;
    if (currentEngine && currentEngineOwned) currentEngine.dispose();
    currentEngine = null;
    currentWorkspace = null;
    currentEngineOwned = false;
    currentMode = 'idle';
  };

  const bindEngine = (engine: FluxEngine, owned: boolean, mode: 'mock' | 'live', workspace: InMemoryWorkspace | null = null): void => {
    sessionGeneration += 1;
    const myGen = sessionGeneration;
    releaseEngine();
    currentEngine = engine;
    currentWorkspace = workspace;
    currentEngineOwned = owned;
    currentMode = mode;
    currentMeta = {};
    lastSnapshotSentAt = 0;

    const unsubTrace = engine.onTrace((event) => {
      if (myGen !== sessionGeneration) return;
      broadcast({ type: 'trace', event });
      if (IMMEDIATE_SNAPSHOT_EVENTS.has(event.type)) {
        scheduleSnapshotBroadcast(true);
      } else if (THROTTLED_SNAPSHOT_EVENTS.has(event.type)) {
        scheduleSnapshotBroadcast(false);
      }
    });
    const unsubSurface = engine.onSurface((output) => {
      if (myGen === sessionGeneration) broadcast({ type: 'surface', output });
    });
    const unsubStream = engine.onStream((event) => { if (myGen === sessionGeneration) broadcast({ type: 'stream_delta', event }); });
    detachCurrentListeners = () => {
      unsubTrace();
      unsubSurface();
      unsubStream();
    };
    if (wss.clients.size > 0) scheduleSnapshotBroadcast(true);
  };

  if (options.engine) bindEngine(options.engine, false, 'live');

  const handleClientMessage = (ws: WebSocket, rawData: string): void => {
    let msg: WsClientMessage;
    try {
      msg = JSON.parse(rawData) as WsClientMessage;
    } catch {
      sendTo(ws, { type: 'error', message: 'Invalid JSON payload.' });
      return;
    }

    if (!msg || typeof msg !== 'object' || typeof msg.type !== 'string') {
      sendTo(ws, { type: 'error', message: 'Message must be an object with a string "type".' });
      return;
    }

    if (msg.type === 'snapshot') {
      sendTo(ws, { type: 'state_snapshot', snapshot: buildSnapshot() });
      return;
    }

    if (msg.type === 'start') {
      const prompt = typeof msg.prompt === 'string' ? msg.prompt.trim() : '';
      const parts = sanitizeContentParts(msg.parts);
      if (!prompt && !parts.length) {
        sendTo(ws, { type: 'error', message: '"start" requires a prompt or valid content parts.' });
        return;
      }

      const mode: 'mock' | 'live' = msg.mode === 'live' ? 'live' : 'mock';
      const scenario: 's1' | 's2' = msg.scenario === 's1' ? 's1' : 's2';
      const timeScale = mode === 'mock' ? clampTimeScale(msg.timeScale) : 1;
      const unlimitedEnergy =
        typeof msg.unlimitedEnergy === 'boolean'
          ? msg.unlimitedEnergy
          : false;

      const initialEnergy =
        typeof msg.energy === 'number' && Number.isFinite(msg.energy) && msg.energy > 0
          ? msg.energy
          : mode === 'live' ? DEPTH_BUDGETS.deep : 120;

      if ((msg.protocol !== undefined && !protocols.includes(msg.protocol)) ||
          (msg.model !== undefined && typeof msg.model !== 'string') ||
          (msg.reasoningEffort !== undefined && (typeof msg.reasoningEffort !== 'string' ||
            (msg.reasoningEffort.trim() !== '' && !parseReasoningEffort(msg.reasoningEffort)))) ||
          (msg.sandboxTools !== undefined && typeof msg.sandboxTools !== 'boolean') ||
          (msg.stream !== undefined && typeof msg.stream !== 'boolean')) {
        sendTo(ws, { type: 'error', message: 'Invalid protocol, model, reasoningEffort, sandboxTools or stream.' });
        return;
      }
      const params: CreateEngineParams = {
        prompt, mode, scenario, timeScale, unlimitedEnergy, initialEnergy,
        protocol: msg.protocol, model: msg.model?.trim() || undefined,
        reasoningEffort: msg.reasoningEffort, stream: msg.stream, sandboxTools: msg.sandboxTools,
      };
      try {
        const { engine, workspace } = options.createEngine
          ? { engine: options.createEngine(params), workspace: null }
          : createDefaultEngine(params);
        currentScenario = scenario;
        currentTimeScale = timeScale;
        bindEngine(engine, true, mode, workspace);
        currentMeta = { protocol: params.protocol, model: params.model, reasoningEffort: params.reasoningEffort };
        if (!engine.getStatus().rootIntentId) engine.startIntent(prompt, parts.length ? { energy: initialEnergy, parts } : initialEnergy);
        scheduleSnapshotBroadcast(true);
      } catch (err) {
        sendTo(ws, { type: 'error', message: err instanceof Error ? err.message : String(err) });
      }
      return;
    }

    if (msg.type === 'kill_thought') {
      const id = typeof msg.thoughtId === 'string' ? msg.thoughtId.trim() : '';
      const result = currentEngine?.killThought(id, typeof msg.reason === 'string' ? msg.reason : undefined);
      if (!result?.ok) sendTo(ws, { type: 'error', message: result?.error ?? 'No active engine session.' });
      return;
    }

    if (msg.type === 'stop') {
      if (!currentEngine) {
        sendTo(ws, { type: 'error', message: 'No active engine session to stop.' });
        return;
      }
      currentEngine.stop(
        typeof msg.reason === 'string' && msg.reason.trim()
          ? msg.reason.trim()
          : 'studio_manual_stop'
      );
      scheduleSnapshotBroadcast(true);
      return;
    }

    if (msg.type === 'impulse') {
      const text = typeof msg.text === 'string' ? msg.text.trim() : '';
      const parts = sanitizeContentParts(msg.parts);
      if (!text && !parts.length) {
        sendTo(ws, { type: 'error', message: '"impulse" requires text or valid content parts.' });
        return;
      }

      if (!currentEngine) {
        sendTo(ws, {
          type: 'error',
          message: 'No active engine session. Send {"type":"start","prompt":"..."} first.',
        });
        return;
      }

      const energy =
        typeof msg.energy === 'number' && Number.isFinite(msg.energy) ? msg.energy : undefined;
      currentEngine.injectUserInput(text, parts.length ? { energy, parts } : energy);
      return;
    }

    if (msg.type === 'supersede_entry') {
      const entryId = typeof msg.entryId === 'string' ? msg.entryId.trim() : '';
      if (!entryId) {
        sendTo(ws, { type: 'error', message: '"supersede_entry" requires a non-empty entryId.' });
        return;
      }
      if (!currentEngine) {
        sendTo(ws, {
          type: 'error',
          message: 'No active engine session for supersede_entry.',
        });
        return;
      }

      const reason =
        typeof msg.reason === 'string' && msg.reason.trim()
          ? msg.reason.trim()
          : 'manual_memory_surgery';
      const outcome = currentEngine.supersedeEntry(entryId, reason);
      if (!outcome.ok) {
        sendTo(ws, { type: 'error', message: outcome.error ?? 'Failed to supersede entry.' });
      }
      return;
    }

    sendTo(ws, {
      type: 'error',
      message: `Unsupported message type "${String((msg as { type?: unknown }).type)}".`,
    });
  };

  wss.on('connection', (ws) => {
    sendTo(ws, { type: 'state_snapshot', snapshot: buildSnapshot() });

    ws.on('message', (data) => {
      handleClientMessage(ws, data.toString('utf8'));
    });
  });

  return {
    start() {
      return new Promise<number>((resolve, reject) => {
        httpServer.once('error', reject);
        httpServer.listen(requestedPort, host, () => {
          httpServer.off('error', reject);
          const addr = httpServer.address();
          if (addr && typeof addr === 'object') {
            boundPort = addr.port;
          }
          resolve(boundPort);
        });
      });
    },
    attachEngine(engine, meta) {
      bindEngine(engine, false, meta?.mode ?? 'live');
      const generation = sessionGeneration;
      return () => {
        if (currentEngine !== engine || generation !== sessionGeneration) return;
        sessionGeneration += 1;
        releaseEngine();
        scheduleSnapshotBroadcast(true);
      };
    },
    close() {
      sessionGeneration += 1;
      releaseEngine();
      return new Promise<void>((resolve) => {
        for (const client of wss.clients) {
          client.terminate();
        }
        wss.close(() => {
          httpServer.close(() => resolve());
        });
      });
    },
    getPort() {
      return boundPort;
    },
    getEngine() {
      return currentEngine;
    },
  };
}

const isDirectRun =
  typeof process.argv[1] === 'string' &&
  path.resolve(process.argv[1]).toLowerCase() ===
    path.resolve(fileURLToPath(import.meta.url)).toLowerCase();

if (isDirectRun) {
  loadDotEnv();
  const port = Number(process.env.PORT ?? 3210);
  const server = createFluxServer({ port, host: '0.0.0.0' });

  server
    .start()
    .then((actualPort) => {
      console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
      console.log('\x1b[1m\x1b[36m  flux-mind Studio — Full-Duplex Server & Web Telemetry Console\x1b[0m');
      console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
      console.log(`Studio UI    : http://localhost:${actualPort}/`);
      console.log(`API Config   : http://localhost:${actualPort}/api/config`);
      console.log(`Health Check : http://localhost:${actualPort}/health`);
      console.log(`WebSocket    : ws://localhost:${actualPort}/ws\n`);
    })
    .catch((err) => {
      console.error('Failed to start flux-mind server:', err);
      process.exit(1);
    });

  const shutdown = () => {
    console.log('\nShutting down flux-mind server...');
    void server.close().then(() => process.exit(0));
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}
