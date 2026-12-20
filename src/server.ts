import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocket, WebSocketServer } from 'ws';
import { FluxEngine } from './engine.js';
import { MockScenarioProvider, OpenAICompatProvider, Sprint2ScenarioProvider } from './llm.js';
import { createProdSlowQueryResonanceRule } from './resonance.js';
import { clampTimeScale, createDefaultTools } from './tools.js';
import { createWorkspaceTools } from './workspace-tools.js';
import type {
  EngineSnapshot,
  LLMProvider,
  TraceEventType,
  WsClientMessage,
  WsServerMessage,
} from './types.js';

const IMMEDIATE_SNAPSHOT_EVENTS = new Set<TraceEventType>([
  'EPOCH_BUMP',
  'BOARD_SUPERSEDE',
  'ENGINE_STOPPED',
  'ENGINE_QUIESCENT',
]);

const THROTTLED_SNAPSHOT_EVENTS = new Set<TraceEventType>([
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

function loadDotEnv(filePath = path.resolve(process.cwd(), '.env')): void {
  if (!fs.existsSync(filePath)) return;
  const content = fs.readFileSync(filePath, 'utf8');
  for (const rawLine of content.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) continue;
    const eqIdx = line.indexOf('=');
    if (eqIdx <= 0) continue;
    const key = line.slice(0, eqIdx).trim();
    let value = line.slice(eqIdx + 1).trim();
    if (
      (value.startsWith('"') && value.endsWith('"')) ||
      (value.startsWith("'") && value.endsWith("'"))
    ) {
      value = value.slice(1, -1);
    }
    if (key && process.env[key] === undefined) {
      process.env[key] = value;
    }
  }
}

export interface CreateEngineParams {
  prompt: string;
  mode: 'mock' | 'live';
  scenario: 's1' | 's2';
  timeScale: number;
  unlimitedEnergy: boolean;
  initialEnergy: number;
}

export interface FluxServerOptions {
  engine?: FluxEngine;
  createEngine?: (params: CreateEngineParams) => FluxEngine;
  port?: number;
  host?: string;
  publicDir?: string;
  workspaceRoot?: string;
  snapshotThrottleMs?: number;
  traceFilePath?: string | null;
  quiet?: boolean;
  maxSessionEnergy?: number;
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
      maxSessionEnergy: 500,
      totalEnergyInjected: 0,
      remainingSessionBudget: 500,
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
  const workspaceRoot = path.resolve(options.workspaceRoot ?? process.cwd());
  const snapshotThrottleMs = Math.max(20, options.snapshotThrottleMs ?? 100);
  const traceFilePath = options.traceFilePath === undefined ? 'trace.jsonl' : options.traceFilePath;
  const quiet = options.quiet === true;

  let boundPort = requestedPort;
  let sessionGeneration = 0;
  let currentEngine: FluxEngine | null = null;
  let currentEngineOwned = false;
  let detachCurrentListeners: (() => void) | null = null;
  let currentMode: 'mock' | 'live' | 'idle' = 'idle';
  let currentScenario: 's1' | 's2' = 's2';
  let currentTimeScale = 1;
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
      res.end(JSON.stringify({ error: 'Not Found', endpoints: ['/', '/health', '/api/config', '/ws'] }));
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
    res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
    res.setHeader('Access-Control-Allow-Headers', 'Content-Type');

    if (req.method === 'OPTIONS') {
      res.writeHead(204);
      res.end();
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
      const liveAvailable = Boolean(process.env.LLM_API_KEY && process.env.LLM_API_KEY.trim().length > 0);
      const defaultModel = (process.env.LLM_MODEL ?? 'gpt-4o-mini').trim();
      const envTimeout = Number(process.env.LLM_TIMEOUT_MS ?? 90000);
      const payload = {
        liveAvailable,
        defaultModel,
        defaultTimeScale: 6,
        timeScaleRange: { min: 0.5, max: 10 },
        liveTools: ['ws_list_files', 'ws_read_file', 'ws_search_text', 'ws_write_report'],
        liveDefaults: {
          timeoutMs: Number.isFinite(envTimeout) && envTimeout > 0 ? envTimeout : 90000,
          toolDedupTtlMs: 60_000,
          enableQuiescenceGuard: true,
          unlimitedEnergy: true,
        },
        scenarios: [
          { id: 's2', label: 'Sprint 2 完整剧本（单飞 + 写拦截 + 联想唤醒）' },
          { id: 's1', label: 'Sprint 1 基础剧本（并发分叉 + 过时拦截）' },
        ],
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

  const wss = new WebSocketServer({ server: httpServer, path: '/ws' });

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
    return currentEngine
      ? currentEngine.getSnapshot(currentMode, 120, {
          scenario: currentScenario,
          timeScale: currentTimeScale,
        })
      : createIdleSnapshot();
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

  const createProvider = (
    mode: 'mock' | 'live',
    scenario: 's1' | 's2',
    timeScale: number
  ): LLMProvider => {
    if (mode === 'live') {
      if (!process.env.LLM_API_KEY || !process.env.LLM_API_KEY.trim()) {
        throw new Error('LLM_API_KEY is required when mode="live". Configure .env first.');
      }
      return new OpenAICompatProvider();
    }
    if (scenario === 's2') {
      return new Sprint2ScenarioProvider({ timeScale });
    }
    return new MockScenarioProvider({ timeScale });
  };

  const createDefaultEngine = ({
    mode, scenario, timeScale, unlimitedEnergy,
  }: CreateEngineParams): FluxEngine => {
    const provider = createProvider(mode, scenario, timeScale);
    const toolDedupTtlMs =
      mode === 'live' ? 60_000 : Math.max(5000, Math.round(5000 * timeScale));
    const scaledSurfaceDedupWindow = Math.max(8000, Math.round(8000 * timeScale));
    const tools =
      mode === 'live'
        ? createWorkspaceTools({ rootDir: workspaceRoot })
        : createDefaultTools({ timeScale });
    const resonanceRules =
      mode === 'mock' ? [createProdSlowQueryResonanceRule({ triggerEnergy: 30 })] : [];

    return new FluxEngine({
      provider,
      tools,
      maxSessionEnergy: options.maxSessionEnergy ?? 500,
      unlimitedEnergy,
      autoReplenishOnIdle: mode === 'live',
      preserveSerialRelayEnergy: mode === 'live',
      resonanceEnergyPool: options.resonanceEnergyPool ?? 120,
      resonanceRules,
      enableQuiescenceGuard: mode === 'live',
      toolDedupTtlMs,
      dedupWindowMs: scaledSurfaceDedupWindow,
      traceFilePath,
      quiet,
    });
  };

  const releaseEngine = (): void => {
    clearPendingSnapshot();
    detachCurrentListeners?.();
    detachCurrentListeners = null;
    if (currentEngine && currentEngineOwned) currentEngine.dispose();
    currentEngine = null;
    currentEngineOwned = false;
    currentMode = 'idle';
  };

  const bindEngine = (engine: FluxEngine, owned: boolean, mode: 'mock' | 'live'): void => {
    sessionGeneration += 1;
    const myGen = sessionGeneration;
    releaseEngine();
    currentEngine = engine;
    currentEngineOwned = owned;
    currentMode = mode;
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
    detachCurrentListeners = () => {
      unsubTrace();
      unsubSurface();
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
      if (!prompt) {
        sendTo(ws, { type: 'error', message: '"start" requires a non-empty prompt.' });
        return;
      }

      const mode: 'mock' | 'live' = msg.mode === 'live' ? 'live' : 'mock';
      const scenario: 's1' | 's2' = msg.scenario === 's2' ? 's2' : 's1';
      const timeScale = mode === 'mock' ? clampTimeScale(msg.timeScale) : 1;
      const unlimitedEnergy =
        typeof msg.unlimitedEnergy === 'boolean'
          ? msg.unlimitedEnergy
          : mode === 'live' && msg.energy === undefined;

      const initialEnergy =
        typeof msg.energy === 'number' && Number.isFinite(msg.energy) && msg.energy > 0
          ? msg.energy
          : 100;

      const params: CreateEngineParams = { prompt, mode, scenario, timeScale, unlimitedEnergy, initialEnergy };
      try {
        const engine = (options.createEngine ?? createDefaultEngine)(params);
        currentScenario = scenario;
        currentTimeScale = timeScale;
        bindEngine(engine, true, mode);
        if (!engine.getStatus().rootIntentId) engine.startIntent(prompt, initialEnergy);
        scheduleSnapshotBroadcast(true);
      } catch (err) {
        sendTo(ws, { type: 'error', message: err instanceof Error ? err.message : String(err) });
      }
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
      if (!text) {
        sendTo(ws, { type: 'error', message: '"impulse" requires a non-empty text.' });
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
      currentEngine.injectUserInput(text, energy);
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
