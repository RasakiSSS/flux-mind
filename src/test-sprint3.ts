import { WebSocket } from 'ws';
import { createFluxServer } from './server.js';
import type {
  EngineSnapshot,
  SurfaceOutput,
  TraceEvent,
  WsServerMessage,
} from './types.js';

interface AssertionResult {
  name: string;
  passed: boolean;
  detail: string;
}

async function main(): Promise<void> {
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');
  console.log('\x1b[1m\x1b[36m  flux-mind Sprint 3 — Studio Static Hosting, API & WS Smoke Test\x1b[0m');
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m\n');

  const server = createFluxServer({
    port: 0,
    host: '127.0.0.1',
    traceFilePath: null,
    quiet: true,
  });

  const port = await server.start();
  const baseUrl = `http://127.0.0.1:${port}`;
  const results: AssertionResult[] = [];

  try {
    // 1) Static file hosting: GET /
    const indexRes = await fetch(`${baseUrl}/`);
    const indexHtml = await indexRes.text();
    const indexType = indexRes.headers.get('content-type') ?? '';
    results.push({
      name: 'Static HTML Hosting (GET /)',
      passed:
        indexRes.status === 200 &&
        indexType.includes('text/html') &&
        indexHtml.includes('Flux-Mind Studio') &&
        indexHtml.includes('/app.js') &&
        indexHtml.includes('/style.css'),
      detail: `HTTP ${indexRes.status}, type="${indexType}", bytes=${indexHtml.length}`,
    });

    // 2) Static CSS hosting: GET /style.css
    const cssRes = await fetch(`${baseUrl}/style.css`);
    const cssBody = await cssRes.text();
    const cssType = cssRes.headers.get('content-type') ?? '';
    results.push({
      name: 'Static CSS Hosting (GET /style.css)',
      passed:
        cssRes.status === 200 &&
        cssType.includes('text/css') &&
        cssBody.includes('.studio-shell'),
      detail: `HTTP ${cssRes.status}, type="${cssType}", bytes=${cssBody.length}`,
    });

    // 3) Static JS ES Module hosting: GET /app.js
    const jsRes = await fetch(`${baseUrl}/app.js`);
    const jsBody = await jsRes.text();
    const jsType = jsRes.headers.get('content-type') ?? '';
    results.push({
      name: 'Static JS Module Hosting (GET /app.js)',
      passed:
        jsRes.status === 200 &&
        jsType.includes('javascript') &&
        jsBody.includes('supersede_entry') &&
        jsBody.includes('connectWebSocket'),
      detail: `HTTP ${jsRes.status}, type="${jsType}", bytes=${jsBody.length}`,
    });

    // 4) Config API: GET /api/config (must NEVER leak LLM_API_KEY)
    const cfgRes = await fetch(`${baseUrl}/api/config`);
    const cfgText = await cfgRes.text();
    const cfgJson = JSON.parse(cfgText) as {
      liveAvailable?: unknown;
      defaultModel?: unknown;
      defaultTimeScale?: unknown;
    };
    const leaksSecret =
      cfgText.includes('LLM_API_KEY') ||
      cfgText.toLowerCase().includes('apikey') ||
      cfgText.includes('sk-');
    results.push({
      name: 'Config Endpoint & Key Safety (GET /api/config)',
      passed:
        cfgRes.status === 200 &&
        typeof cfgJson.liveAvailable === 'boolean' &&
        typeof cfgJson.defaultModel === 'string' &&
        cfgJson.defaultTimeScale === 6 &&
        !leaksSecret,
      detail: `HTTP ${cfgRes.status}, liveAvailable=${String(cfgJson.liveAvailable)}, model=${String(cfgJson.defaultModel)}, defaultTimeScale=${String(cfgJson.defaultTimeScale)}`,
    });

    // 5) Path traversal protection
    const traversalRes = await fetch(`${baseUrl}/..%2fpackage.json`);
    results.push({
      name: 'Static Path Traversal Guard (GET /..%2fpackage.json)',
      passed: traversalRes.status === 403 || traversalRes.status === 404,
      detail: `HTTP ${traversalRes.status} (blocked)`,
    });

    // 6) Full-Duplex WS with scenario="s2", timeScale=1.5, mid-flight impulse, and Memory Surgery supersede_entry
    const traces: TraceEvent[] = [];
    const surfaces: SurfaceOutput[] = [];
    const snapshots: EngineSnapshot[] = [];
    const errors: string[] = [];

    let surgicalTargetId: string | null = null;
    let supersedeSent = false;

    await new Promise<void>((resolve, reject) => {
      const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
      let timer1: NodeJS.Timeout | undefined;
      let timer2: NodeJS.Timeout | undefined;
      const safetyTimer = setTimeout(() => {
        ws.terminate();
        reject(new Error('Sprint 3 WebSocket smoke test timed out after 15s'));
      }, 15_000);

      const cleanup = () => {
        if (timer1) clearTimeout(timer1);
        if (timer2) clearTimeout(timer2);
        clearTimeout(safetyTimer);
      };

      ws.on('error', (err) => {
        cleanup();
        reject(err);
      });

      ws.on('open', () => {
        console.log(`[S3 Test] Connected to ws://127.0.0.1:${port}/ws`);
        ws.send(
          JSON.stringify({
            type: 'start',
            prompt: '排查订单接口突然变慢',
            mode: 'mock',
            scenario: 's2',
            energy: 100,
            timeScale: 1.5,
          })
        );

        // Mid-flight impulse #1 scaled for timeScale=1.5 (~390ms)
        timer1 = setTimeout(() => {
          console.log('[S3 Test] Sending impulse #1: "别查测试库了，只看生产库！"');
          ws.send(JSON.stringify({ type: 'impulse', text: '别查测试库了，只看生产库！' }));
        }, 390);

        // Mid-flight impulse #2 scaled for timeScale=1.5 (~480ms)
        timer2 = setTimeout(() => {
          console.log('[S3 Test] Sending impulse #2: "确认缺索引后严禁直接改库，只输出 Online DDL 与回滚预案！"');
          ws.send(
            JSON.stringify({
              type: 'impulse',
              text: '确认缺索引后严禁直接改库，只输出 Online DDL 与回滚预案！',
            })
          );
        }, 480);
      });

      ws.on('message', (raw) => {
        const msg = JSON.parse(raw.toString('utf8')) as WsServerMessage;
        if (msg.type === 'trace') {
          traces.push(msg.event);

          // Trigger Memory Surgery on the first hypothesis entry written to blackboard.
          if (
            !supersedeSent &&
            msg.event.type === 'BOARD_WRITE' &&
            msg.event.data?.entryType === 'hypothesis' &&
            typeof msg.event.data?.entryId === 'string'
          ) {
            supersedeSent = true;
            surgicalTargetId = msg.event.data.entryId;
            console.log(`[S3 Test] Sending supersede_entry (Memory Surgery) for ${surgicalTargetId}`);
            ws.send(
              JSON.stringify({
                type: 'supersede_entry',
                entryId: surgicalTargetId,
                reason: 'sprint3_smoke_test_surgery',
              })
            );
          }

          if (msg.event.type === 'ENGINE_QUIESCENT') {
            console.log(
              `[S3 Test] Received ENGINE_QUIESCENT at +${msg.event.elapsedMs}ms (traces=${traces.length}, surfaces=${surfaces.length}, snapshots=${snapshots.length})`
            );
            cleanup();
            ws.close();
          }
        } else if (msg.type === 'surface') {
          surfaces.push(msg.output);
          console.log(
            `[S3 Test] Live surface ${msg.output.id} [${msg.output.urgency}${msg.output.upgradedFrom ? ` upgraded:${msg.output.upgradedFrom}` : ''}]: ${msg.output.message.slice(0, 62)}...`
          );
        } else if (msg.type === 'state_snapshot') {
          snapshots.push(msg.snapshot);
        } else if (msg.type === 'error') {
          errors.push(msg.message);
        }
      });

      ws.on('close', () => {
        cleanup();
        resolve();
      });
    });

    const latestSnap = snapshots[snapshots.length - 1];
    const hasBoardSupersedeTrace = traces.some(
      (e) => e.type === 'BOARD_SUPERSEDE' && e.data?.entryId === surgicalTargetId
    );
    const snapshotMarkedSuperseded =
      Boolean(surgicalTargetId) &&
      Boolean(latestSnap?.blackboard.supersededIds.includes(surgicalTargetId!)) &&
      Boolean(latestSnap?.blackboard.allEntries.some((e) => e.id === surgicalTargetId)) &&
      !latestSnap?.blackboard.activeEntries.some((e) => e.id === surgicalTargetId);

    results.push({
      name: 'Memory Surgery via WS (supersede_entry -> BOARD_SUPERSEDE + Snapshot)',
      passed: hasBoardSupersedeTrace && snapshotMarkedSuperseded && errors.length === 0,
      detail: `target=${surgicalTargetId ?? 'none'}, traceRecorded=${hasBoardSupersedeTrace}, removedFromActive=${snapshotMarkedSuperseded}, errors=${errors.length}`,
    });

    const hasEpoch2And3 =
      traces.some((e) => e.type === 'EPOCH_BUMP' && e.epoch === 2) &&
      traces.some((e) => e.type === 'EPOCH_BUMP' && e.epoch === 3);
    const hasDedup = traces.some((e) => e.type === 'TOOL_DEDUP');
    const hasStaleWriteBlock = traces.some((e) => e.type === 'TOOL_BLOCKED_STALE_WRITE');
    const hasResonance = traces.some((e) => e.type === 'RESONANCE_FIRE');
    const quiescentEvent = traces.find((e) => e.type === 'ENGINE_QUIESCENT');
    const hasFinalUpgradedSurface = surfaces.some(
      (s) => s.urgency === 'final' && Boolean(s.upgradedFrom)
    );
    const timeScaledProperly = (quiescentEvent?.elapsedMs ?? 0) >= 750;

    results.push({
      name: 'WS Sprint 2 Scenario + timeScale=1.5 + Full-Duplex Convergence',
      passed:
        errors.length === 0 &&
        hasEpoch2And3 &&
        hasDedup &&
        hasStaleWriteBlock &&
        hasResonance &&
        hasFinalUpgradedSurface &&
        Boolean(quiescentEvent) &&
        timeScaledProperly,
      detail: `elapsed=${quiescentEvent?.elapsedMs ?? '?'}ms, epoch2&3=${hasEpoch2And3}, dedup=${hasDedup}, staleWriteBlocked=${hasStaleWriteBlock}, resonance=${hasResonance}, finalUpgrade=${hasFinalUpgradedSurface}`,
    });
  } finally {
    await server.close();
    console.log('[S3 Test] Server gracefully closed.');
  }

  console.log('\n\x1b[1m\x1b[36m===================== Sprint 3 Smoke Test Checks ===================\x1b[0m');
  let failed = 0;
  for (const item of results) {
    const badge = item.passed ? '\x1b[1m\x1b[92m[PASS]\x1b[0m' : '\x1b[1m\x1b[91m[FAIL]\x1b[0m';
    console.log(`${badge} ${item.name} — ${item.detail}`);
    if (!item.passed) failed += 1;
  }
  console.log('\x1b[1m\x1b[36m====================================================================\x1b[0m');

  if (failed > 0) {
    console.error(`\x1b[1m\x1b[91m${failed} Sprint 3 smoke test assertion(s) failed!\x1b[0m`);
    process.exitCode = 1;
  } else {
    console.log(`\x1b[1m\x1b[92mAll ${results.length}/${results.length} Sprint 3 smoke test assertions passed!\x1b[0m`);
  }
}

void main();
