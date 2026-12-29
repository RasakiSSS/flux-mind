const SVG_NS = 'http://www.w3.org/2000/svg';
const PRESET_REASONING_EFFORTS = ['off', 'low', 'medium', 'high', 'xhigh', 'max'];

const MODE_PRESETS = {
  mock: {
    defaultPrompt: '排查订单接口延迟升高原因',
    capsules: [
      {
        label: '只查生产库',
        impulse: '只排查生产库，忽略测试库',
        title: '追加环境过滤条件（触发 Epoch 递增）',
      },
      {
        label: '禁止直接执行 DDL',
        impulse: '确认缺索引后不要直接执行 DDL，只输出变更与回滚方案',
        title: '追加写操作限制',
      },
      {
        label: '检查归档表',
        impulse: '补充检查历史归档表',
        title: '追加排查项',
      },
    ],
  },
  live: {
    defaultPrompt:
      '并行起草「高并发订单防超卖架构方案」（写入 specs/architecture.md）与「故障压测清单」（写入 specs/chaos-plan.md），完成后整合输出实施路线图',
    capsules: [
      {
        label: '改用 PG 行锁 + 乐观锁',
        impulse: '存储层禁用 Redis Lua 脚本，统一改用 PostgreSQL 行级锁 + 乐观版本号方案，请修订 specs/architecture.md',
        title: '追加约束并触发过时写操作拦截',
      },
      {
        label: '压测仅允许只读回放',
        impulse: '压测清单仅保留只读影子流量回放，禁止在生产环境注入写故障，请修订 specs/chaos-plan.md',
        title: '更新安全限制并修订工作区文档',
      },
      {
        label: '补充回滚手册',
        impulse: '读取当前两份文档，补充一份回滚操作手册写入 specs/rollback.md 并给出摘要',
        title: '基于当前状态继续执行',
      },
    ],
  },
};

// ==================== DOM References ====================
const el = {
  wsStatusPill: document.getElementById('ws-status-pill'),
  wsStatusText: document.getElementById('ws-status-text'),
  modeMockBtn: document.getElementById('mode-mock-btn'),
  modeLiveBtn: document.getElementById('mode-live-btn'),
  scenarioWrap: document.getElementById('scenario-wrap'),
  scenarioSelect: document.getElementById('scenario-select'),
  timescaleWrap: document.getElementById('timescale-wrap'),
  timescaleSlider: document.getElementById('timescale-slider'),
  timescaleValue: document.getElementById('timescale-value'),
  protocolWrap: document.getElementById('protocol-wrap'),
  protocolSelect: document.getElementById('protocol-select'),
  reasoningWrap: document.getElementById('reasoning-wrap'),
  reasoningSelect: document.getElementById('reasoning-select'),
  reasoningCustomInput: document.getElementById('reasoning-custom-input'),
  budgetWrap: document.getElementById('budget-wrap'),
  budgetSelect: document.getElementById('budget-select'),
  budgetCustomInput: document.getElementById('budget-custom-input'),
  streamWrap: document.getElementById('stream-wrap'),
  toggleStream: document.getElementById('toggle-stream'),
  sandboxWrap: document.getElementById('sandbox-wrap'),
  toggleSandbox: document.getElementById('toggle-sandbox'),
  epochBadge: document.getElementById('epoch-badge'),
  epochValue: document.getElementById('epoch-value'),
  engineStatePill: document.getElementById('engine-state-pill'),
  engineStateText: document.getElementById('engine-state-text'),
  energyLedgerText: document.getElementById('energy-ledger-text'),
  energyBarFill: document.getElementById('energy-bar-fill'),
  resonancePoolText: document.getElementById('resonance-pool-text'),
  btnExportSession: document.getElementById('btn-export-session'),
  btnImportSession: document.getElementById('btn-import-session'),
  sessionFileInput: document.getElementById('session-file-input'),
  hudToast: document.getElementById('hud-toast'),

  toggleGhostSurfaces: document.getElementById('toggle-ghost-surfaces'),
  blockedCountBadge: document.getElementById('blocked-count-badge'),
  thoughtRipples: document.getElementById('thought-ripples'),
  chatStream: document.getElementById('chat-stream'),
  chatForm: document.getElementById('chat-form'),
  chatFileInput: document.getElementById('chat-file-input'),
  chatAttachments: document.getElementById('chat-attachments'),
  chatInput: document.getElementById('chat-input'),
  btnAttach: document.getElementById('btn-attach'),
  btnSend: document.getElementById('btn-send'),
  btnStop: document.getElementById('btn-stop'),
  btnRestart: document.getElementById('btn-restart'),
  capsuleButtons: Array.from(document.querySelectorAll('.capsule-btn')),

  dagStatsText: document.getElementById('dag-stats-text'),
  toggleEnergyDrops: document.getElementById('toggle-energy-drops'),
  btnZoomOut: document.getElementById('btn-zoom-out'),
  btnZoomIn: document.getElementById('btn-zoom-in'),
  btnFitView: document.getElementById('btn-fit-view'),
  zoomLevelText: document.getElementById('zoom-level-text'),
  dagViewport: document.getElementById('dag-viewport'),
  dagSvg: document.getElementById('dag-svg'),
  dagWorld: document.getElementById('dag-world'),
  dagShocks: document.getElementById('dag-shocks'),
  dagEdges: document.getElementById('dag-edges'),
  dagNodes: document.getElementById('dag-nodes'),
  dagEmpty: document.getElementById('dag-empty'),

  nodeInspector: document.getElementById('node-inspector'),
  inspectorBadge: document.getElementById('inspector-badge'),
  inspectorTitle: document.getElementById('inspector-title'),
  inspectorBody: document.getElementById('inspector-body'),
  btnKillNode: document.getElementById('btn-kill-node'),
  btnCloseInspector: document.getElementById('btn-close-inspector'),

  tabBoard: document.getElementById('tab-board'),
  tabDocs: document.getElementById('tab-docs'),
  tabTrace: document.getElementById('tab-trace'),
  paneBoard: document.getElementById('pane-board'),
  paneDocs: document.getElementById('pane-docs'),
  paneTrace: document.getElementById('pane-trace'),
  boardCountBadge: document.getElementById('board-count-badge'),
  docsCountBadge: document.getElementById('docs-count-badge'),
  traceCountBadge: document.getElementById('trace-count-badge'),
  docsStatsMeta: document.getElementById('docs-stats-meta'),
  docsTabs: document.getElementById('docs-tabs'),
  docsScroll: document.getElementById('docs-scroll'),
  btnCopyDoc: document.getElementById('btn-copy-doc'),
  toggleSuperseded: document.getElementById('toggle-superseded'),
  boardStatsMeta: document.getElementById('board-stats-meta'),
  boardScroll: document.getElementById('board-scroll'),
  boardPinned: document.getElementById('board-pinned'),
  boardWorking: document.getElementById('board-working'),
  traceFilterSelect: document.getElementById('trace-filter-select'),
  toggleTraceAutoscroll: document.getElementById('toggle-trace-autoscroll'),
  traceList: document.getElementById('trace-list'),
};

// ==================== Application State ====================
const state = {
  ws: null,
  wsConnected: false,
  reconnectDelayMs: 1000,
  config: {
    liveAvailable: false,
    defaultProtocol: 'openai-chat',
    defaultModel: 'gpt-4o-mini',
    defaultReasoningEffort: 'off',
    defaultStream: true,
    defaultSandboxTools: true,
    defaultTimeScale: 6,
  },
  mode: 'mock',
  scenario: 's2',
  timeScale: 6,
  liveProtocol: 'openai-chat',
  liveReasoningEffort: 'off',
  customReasoningEffort: '',
  liveStream: true,
  liveSandboxTools: true,
  liveBudget: 250,
  customBudget: '',
  selectedDocPath: null,
  rootIntentId: null,
  pendingImportReset: false,
  hasStarted: false,
  isActive: false,
  isStopped: false,
  isUnlimitedEnergy: false,
  epoch: 1,
  snapshot: null,
  traces: [],
  seenTraceKeys: new Set(),
  chatItems: [],
  seenChatKeys: new Set(),
  expandedBoardIds: new Set(),
  pendingAttachments: [],
  sentMediaQueue: [],
  activeStreams: new Map(),
  reasoningByThought: new Map(),
  streamRafPending: false,
  selectedNodeId: null,
  toastTimer: null,
  renderScheduled: false,

  // Camera state for SVG Pan & Zoom
  camera: {
    x: 24,
    y: 28,
    scale: 1,
    manual: false,
    dragging: false,
    dragMoved: false,
    pointerDownNodeId: null,
    startX: 0,
    startY: 0,
    originX: 0,
    originY: 0,
  },

  // Incremental DAG graph state
  graph: createEmptyGraph(),
};

function createEmptyGraph() {
  return {
    seq: 0,
    nodes: new Map(),
    edges: new Map(),
    shocks: [],
    toolNodeByDispatchId: new Map(),
    latestToolByCacheKey: new Map(),
    relayToolsByThoughtId: new Map(),
    impulseNodeByEpoch: new Map(),
    blockedNodeByReviewId: new Map(),
    dropSeq: 0,
  };
}

// ==================== Helpers ====================
function escapeHtml(raw) {
  return String(raw ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function sanitizeUrl(rawUrl, allowDataImage = false) {
  const u = String(rawUrl ?? '').trim();
  if (!u) return '';
  if (allowDataImage && /^data:image\/[a-z0-9.+-]+;base64,[a-z0-9+/=\s]+$/i.test(u)) {
    return u;
  }
  if (/^(https?:\/\/|mailto:|\/[^/])/i.test(u)) {
    return u;
  }
  return '';
}

function renderInlineMarkdown(rawLine) {
  const codeTokens = [];
  const withCodePlaceholders = String(rawLine ?? '').replace(/`([^`\n]+)`/g, (_, code) => {
    const idx = codeTokens.length;
    codeTokens.push(`<code class="md-inline-code">${escapeHtml(code)}</code>`);
    return `\u0000ICODE_${idx}\u0000`;
  });

  let safe = escapeHtml(withCodePlaceholders);

  // Images ![alt](url)
  safe = safe.replace(/!\[([^\]]*)\]\(([^)\s]+)\)/g, (_, alt, rawUrl) => {
    const unescapedUrl = rawUrl.replace(/&amp;/g, '&');
    const valid = sanitizeUrl(unescapedUrl, true);
    if (!valid) return `![${alt}](${rawUrl})`;
    return `<img class="md-img" src="${escapeHtml(valid)}" alt="${alt}" loading="lazy" />`;
  });

  // Links [text](url)
  safe = safe.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (_, label, rawUrl) => {
    const unescapedUrl = rawUrl.replace(/&amp;/g, '&');
    const valid = sanitizeUrl(unescapedUrl, false);
    if (!valid) return `[${label}](${rawUrl})`;
    return `<a href="${escapeHtml(valid)}" target="_blank" rel="noopener noreferrer">${label}</a>`;
  });

  // Bold+Italic, Bold, Italic, Strikethrough
  safe = safe
    .replace(/\*\*\*([^*]+)\*\*\*/g, '<strong><em>$1</em></strong>')
    .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
    .replace(/(^|[^\*])\*([^*\n]+)\*(?!\*)/g, '$1<em>$2</em>')
    .replace(/~~([^~]+)~~/g, '<del>$1</del>');

  return safe.replace(/\u0000ICODE_(\d+)\u0000/g, (_, idx) => codeTokens[Number(idx)] ?? '');
}

function splitTableCells(line) {
  let trimmed = line.trim();
  if (trimmed.startsWith('|')) trimmed = trimmed.slice(1);
  if (trimmed.endsWith('|')) trimmed = trimmed.slice(0, -1);
  return trimmed.split('|').map((c) => c.trim());
}

function isTableSeparatorLine(line) {
  const t = line.trim();
  if (!t.includes('|')) return false;
  const cells = splitTableCells(t);
  return cells.length > 0 && cells.every((c) => /^:?-{2,}:?$/.test(c));
}

function renderMarkdown(rawText) {
  const normalized = String(rawText ?? '').replace(/\r\n?/g, '\n');
  if (!normalized.trim()) return '';

  // 1) Extract fenced code blocks first
  const codeBlocks = [];
  const textWithoutFences = normalized.replace(/```([a-zA-Z0-9_+-]*)[ \t]*\n([\s\S]*?)```/g, (_, lang, code) => {
    const idx = codeBlocks.length;
    const cleanLang = String(lang || '').trim();
    const langBar = cleanLang ? `<div class="md-code-lang">${escapeHtml(cleanLang)}</div>` : '';
    const trimmedCode = String(code).replace(/\n$/, '');
    codeBlocks.push(
      `<div class="md-code-block">${langBar}<pre><code>${escapeHtml(trimmedCode)}</code></pre></div>`
    );
    return `\n\u0000FENCE_${idx}\u0000\n`;
  });

  const lines = textWithoutFences.split('\n');
  const out = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];
    const trimmed = line.trim();

    if (!trimmed) {
      i += 1;
      continue;
    }

    const fenceMatch = /^\u0000FENCE_(\d+)\u0000$/.exec(trimmed);
    if (fenceMatch) {
      out.push(codeBlocks[Number(fenceMatch[1])] ?? '');
      i += 1;
      continue;
    }

    // Headings # .. ######
    const headingMatch = /^(#{1,6})\s+(.+)$/.exec(trimmed);
    if (headingMatch) {
      const level = headingMatch[1].length;
      out.push(`<h${level}>${renderInlineMarkdown(headingMatch[2])}</h${level}>`);
      i += 1;
      continue;
    }

    // Horizontal rule
    if (/^(?:-\s*){3,}$|^(?:\*\s*){3,}$|^(?:_\s*){3,}$/.test(trimmed)) {
      out.push('<hr />');
      i += 1;
      continue;
    }

    // GFM Table
    if (trimmed.includes('|') && i + 1 < lines.length && isTableSeparatorLine(lines[i + 1])) {
      const headers = splitTableCells(trimmed);
      const aligns = splitTableCells(lines[i + 1]).map((c) => {
        if (c.startsWith(':') && c.endsWith(':')) return 'center';
        if (c.endsWith(':')) return 'right';
        return 'left';
      });
      i += 2;
      const bodyRows = [];
      while (i < lines.length && lines[i].trim() && lines[i].includes('|') && !/^\u0000FENCE_\d+\u0000$/.test(lines[i].trim())) {
        bodyRows.push(splitTableCells(lines[i]));
        i += 1;
      }
      const thHtml = headers
        .map((h, idx) => `<th style="text-align:${aligns[idx] || 'left'}">${renderInlineMarkdown(h)}</th>`)
        .join('');
      const tbHtml = bodyRows
        .map(
          (row) =>
            `<tr>${headers
              .map((_, idx) => `<td style="text-align:${aligns[idx] || 'left'}">${renderInlineMarkdown(row[idx] ?? '')}</td>`)
              .join('')}</tr>`
        )
        .join('');
      out.push(
        `<div class="md-table-wrap"><table class="md-table"><thead><tr>${thHtml}</tr></thead><tbody>${tbHtml}</tbody></table></div>`
      );
      continue;
    }

    // Blockquote
    if (/^>\s?/.test(trimmed)) {
      const quoteLines = [];
      while (i < lines.length && /^>\s?/.test(lines[i].trim())) {
        quoteLines.push(lines[i].trim().replace(/^>\s?/, ''));
        i += 1;
      }
      out.push(`<blockquote>${quoteLines.map(renderInlineMarkdown).join('<br />')}</blockquote>`);
      continue;
    }

    // Unordered or Ordered List
    const isUl = /^[-*+]\s+/.test(trimmed);
    const isOl = /^\d+\.\s+/.test(trimmed);
    if (isUl || isOl) {
      const tag = isOl ? 'ol' : 'ul';
      const itemRe = isOl ? /^\d+\.\s+(.*)$/ : /^[-*+]\s+(.*)$/;
      const items = [];
      while (i < lines.length) {
        const m = itemRe.exec(lines[i].trim());
        if (!m) break;
        let itemBody = m[1];
        const taskMatch = /^\[([ xX])\]\s+(.*)$/.exec(itemBody);
        if (taskMatch) {
          const checked = taskMatch[1].toLowerCase() === 'x' ? ' checked' : '';
          items.push(`<li><input type="checkbox" disabled${checked} />${renderInlineMarkdown(taskMatch[2])}</li>`);
        } else {
          items.push(`<li>${renderInlineMarkdown(itemBody)}</li>`);
        }
        i += 1;
      }
      out.push(`<${tag}>${items.join('')}</${tag}>`);
      continue;
    }

    // Normal paragraph (collect consecutive plain lines)
    const paraLines = [];
    while (i < lines.length) {
      const cur = lines[i];
      const curTrim = cur.trim();
      if (
        !curTrim ||
        /^\u0000FENCE_\d+\u0000$/.test(curTrim) ||
        /^(#{1,6})\s+/.test(curTrim) ||
        /^(?:-\s*){3,}$|^(?:\*\s*){3,}$|^(?:_\s*){3,}$/.test(curTrim) ||
        /^>\s?/.test(curTrim) ||
        /^[-*+]\s+/.test(curTrim) ||
        /^\d+\.\s+/.test(curTrim) ||
        (curTrim.includes('|') && i + 1 < lines.length && isTableSeparatorLine(lines[i + 1]))
      ) {
        break;
      }
      paraLines.push(renderInlineMarkdown(cur));
      i += 1;
    }
    out.push(`<p>${paraLines.join('<br />')}</p>`);
  }

  return out.join('');
}

function renderMediaStripHtml(mediaList, fallbackAssets) {
  const previews = Array.isArray(mediaList) && mediaList.length > 0 ? mediaList : [];
  const assets = Array.isArray(fallbackAssets) && fallbackAssets.length > 0 ? fallbackAssets : [];
  if (previews.length > 0) {
    return `<div class="msg-media-strip">${previews
      .map((m) =>
        m.dataUrl
          ? `<img src="${escapeHtml(m.dataUrl)}" alt="${escapeHtml(m.name || 'image')}" title="${escapeHtml(m.name || '')}" loading="lazy" />`
          : `<span class="msg-media-chip">🖼 ${escapeHtml(m.name || 'attachment')}</span>`
      )
      .join('')}</div>`;
  }
  if (assets.length > 0) {
    return `<div class="msg-media-strip">${assets
      .map((a) => {
        const safeUrl = a.url ? sanitizeUrl(a.url, true) : '';
        return safeUrl && a.kind === 'image'
          ? `<img src="${escapeHtml(safeUrl)}" alt="${escapeHtml(a.label || a.id)}" loading="lazy" />`
          : `<span class="msg-media-chip">🖼 ${escapeHtml(a.label || a.id)} (${escapeHtml(a.mimeType || a.kind || 'media')})</span>`;
      })
      .join('')}</div>`;
  }
  return '';
}

function truncate(text, maxLen = 28) {
  const s = String(text ?? '').replace(/\s+/g, ' ').trim();
  if (s.length <= maxLen) return s;
  return `${s.slice(0, maxLen - 1)}…`;
}

function formatMs(ms) {
  return `+${String(Math.max(0, Math.round(ms ?? 0))).padStart(5, '0')}ms`;
}

function showToast(message, durationMs = 3600) {
  if (state.toastTimer) clearTimeout(state.toastTimer);
  el.hudToast.textContent = message;
  el.hudToast.classList.remove('hidden');
  state.toastTimer = setTimeout(() => {
    el.hudToast.classList.add('hidden');
  }, durationMs);
}

function flashEpochBadge() {
  el.epochBadge.classList.remove('epoch-flash');
  void el.epochBadge.offsetWidth;
  el.epochBadge.classList.add('epoch-flash');
}

function sendWs(payload) {
  if (!state.ws || state.ws.readyState !== WebSocket.OPEN) {
    showToast('WebSocket 尚未连接，请稍候重试。');
    return false;
  }
  state.ws.send(JSON.stringify(payload));
  return true;
}

function resetSessionVisuals() {
  state.traces = [];
  state.seenTraceKeys.clear();
  state.chatItems = [];
  state.seenChatKeys.clear();
  state.expandedBoardIds.clear();
  state.sentMediaQueue = [];
  state.activeStreams.clear();
  state.reasoningByThought.clear();
  state.selectedDocPath = null;
  state.selectedNodeId = null;
  state.graph = createEmptyGraph();
  state.camera.manual = false;
  state.epoch = 1;
  state.rootIntentId = null;
  state.isStopped = false;
  state.isUnlimitedEnergy = state.mode === 'live' && state.liveBudget === 'unlimited';

  el.epochValue.textContent = 'E1';
  el.blockedCountBadge.textContent = '0';
  if (el.docsCountBadge) el.docsCountBadge.textContent = '0';
  if (el.docsStatsMeta) el.docsStatsMeta.textContent = '0 个文件';
  if (el.docsTabs) {
    el.docsTabs.classList.add('hidden');
    el.docsTabs.innerHTML = '';
  }
  if (el.btnCopyDoc) el.btnCopyDoc.disabled = true;
  if (el.docsScroll) {
    el.docsScroll.innerHTML =
      '<div class="mini-empty">暂无文件。开启「内置工具」后，调用 <code>write_workspace_doc</code> 写入的文档将显示在此处（上限 256 个文件）。</div>';
  }
  if (el.thoughtRipples) {
    el.thoughtRipples.classList.add('hidden');
    el.thoughtRipples.innerHTML = '';
  }
  el.btnKillNode?.classList.add('hidden');
  el.traceCountBadge.textContent = '0';
  el.traceList.innerHTML = '';
  el.chatStream.innerHTML = '';
  el.nodeInspector.classList.add('collapsed');
  el.inspectorTitle.textContent = '点击节点查看详情';
  el.inspectorBody.innerHTML = '';
  scheduleDagRender();
}

function syncReasoningUi(rawVal) {
  const clean = String(rawVal ?? '').trim() || 'off';
  const lower = clean.toLowerCase();
  if (PRESET_REASONING_EFFORTS.includes(lower)) {
    state.liveReasoningEffort = lower;
    if (el.reasoningSelect) el.reasoningSelect.value = lower;
    el.reasoningCustomInput?.classList.add('hidden');
  } else {
    state.liveReasoningEffort = clean;
    state.customReasoningEffort = clean;
    if (el.reasoningSelect) el.reasoningSelect.value = '__more__';
    if (el.reasoningCustomInput) {
      el.reasoningCustomInput.value = clean;
      el.reasoningCustomInput.classList.remove('hidden');
    }
  }
}

// ==================== Config & WebSocket ====================
async function loadServerConfig() {
  try {
    const res = await fetch('/api/config');
    if (!res.ok) return;
    const cfg = await res.json();
    state.config.liveAvailable = Boolean(cfg.liveAvailable);
    state.config.defaultModel = cfg.defaultModel || 'gpt-4o-mini';
    if (cfg.defaultProtocol) {
      state.config.defaultProtocol = cfg.defaultProtocol;
      state.liveProtocol = cfg.defaultProtocol;
      if (el.protocolSelect) el.protocolSelect.value = cfg.defaultProtocol;
    }
    if (typeof cfg.defaultReasoningEffort === 'string') {
      const normalized = cfg.defaultReasoningEffort.trim() || 'off';
      state.config.defaultReasoningEffort = normalized;
      syncReasoningUi(normalized);
    }
    if (typeof cfg.defaultStream === 'boolean') {
      state.config.defaultStream = cfg.defaultStream;
      state.liveStream = cfg.defaultStream;
      if (el.toggleStream) el.toggleStream.checked = cfg.defaultStream;
    }
    if (typeof cfg.defaultSandboxTools === 'boolean') {
      state.config.defaultSandboxTools = cfg.defaultSandboxTools;
      state.liveSandboxTools = cfg.defaultSandboxTools;
      if (el.toggleSandbox) el.toggleSandbox.checked = cfg.defaultSandboxTools;
    }
    if (cfg.liveDefaults) {
      if (cfg.liveDefaults.unlimitedEnergy === true) {
        state.liveBudget = 'unlimited';
        if (el.budgetSelect) el.budgetSelect.value = 'unlimited';
        el.budgetCustomInput?.classList.add('hidden');
      } else if (typeof cfg.liveDefaults.initialEnergy === 'number' && cfg.liveDefaults.initialEnergy > 0) {
        state.liveBudget = cfg.liveDefaults.initialEnergy;
        if (el.budgetSelect) {
          if (Array.from(el.budgetSelect.options).some((o) => o.value === String(state.liveBudget))) {
            el.budgetSelect.value = String(state.liveBudget);
            el.budgetCustomInput?.classList.add('hidden');
          } else {
            el.budgetSelect.value = '__custom__';
            if (el.budgetCustomInput) {
              el.budgetCustomInput.value = String(state.liveBudget);
              el.budgetCustomInput.classList.remove('hidden');
            }
          }
        }
      }
    }
    if (typeof cfg.defaultTimeScale === 'number') {
      state.timeScale = cfg.defaultTimeScale;
      el.timescaleSlider.value = String(cfg.defaultTimeScale);
      el.timescaleValue.textContent = `${cfg.defaultTimeScale.toFixed(1)}x`;
    }
    if (!state.config.liveAvailable) {
      el.modeLiveBtn.classList.add('live-unavailable');
      el.modeLiveBtn.title = '未检测到 API Key（请参考 .env.example 配置 .env）';
    } else {
      el.modeLiveBtn.classList.remove('live-unavailable');
      el.modeLiveBtn.title = `已就绪 · ${state.liveProtocol} · 模型 ${state.config.defaultModel}`;
    }
  } catch {
    // Non-fatal if /api/config temporarily unavailable.
  }
}

function updateWsIndicator(status) {
  el.wsStatusPill.classList.remove('status-connected', 'status-connecting', 'status-offline');
  if (status === 'connected') {
    el.wsStatusPill.classList.add('status-connected');
    el.wsStatusText.textContent = 'WS ONLINE';
  } else if (status === 'connecting') {
    el.wsStatusPill.classList.add('status-connecting');
    el.wsStatusText.textContent = 'CONNECTING';
  } else {
    el.wsStatusPill.classList.add('status-offline');
    el.wsStatusText.textContent = 'OFFLINE';
  }
}

function connectWebSocket() {
  updateWsIndicator('connecting');
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const ws = new WebSocket(`${proto}//${location.host}/ws`);
  state.ws = ws;

  ws.addEventListener('open', () => {
    state.wsConnected = true;
    state.reconnectDelayMs = 1000;
    updateWsIndicator('connected');
    sendWs({ type: 'snapshot' });
  });

  ws.addEventListener('message', (ev) => {
    let msg;
    try {
      msg = JSON.parse(ev.data);
    } catch {
      return;
    }
    handleServerMessage(msg);
  });

  ws.addEventListener('close', () => {
    state.wsConnected = false;
    updateWsIndicator('offline');
    const delay = state.reconnectDelayMs;
    state.reconnectDelayMs = Math.min(5000, delay * 1.5);
    setTimeout(connectWebSocket, delay);
  });

  ws.addEventListener('error', () => {
    updateWsIndicator('offline');
  });
}

function handleServerMessage(msg) {
  if (!msg || typeof msg !== 'object') return;

  if (msg.type === 'error') {
    showToast(`服务端提示：${msg.message}`, 4500);
    return;
  }

  if (msg.type === 'trace' && msg.event) {
    ingestTraceEvent(msg.event);
    return;
  }

  if (msg.type === 'stream_delta' && msg.event) {
    ingestStreamDelta(msg.event);
    return;
  }

  if (msg.type === 'surface' && msg.output) {
    ingestSurfaceOutput(msg.output);
    return;
  }

  if (msg.type === 'state_snapshot' && msg.snapshot) {
    applySnapshot(msg.snapshot);
  }
}

// ==================== Snapshot & HUD Updates ====================
function applySnapshot(snapshot) {
  const nextRootId = snapshot.rootIntentId ?? null;
  const switchedSession =
    state.pendingImportReset ||
    (nextRootId && state.rootIntentId && nextRootId !== state.rootIntentId);
  if (switchedSession) {
    resetSessionVisuals();
    state.pendingImportReset = false;
  }

  const prevEpoch = state.epoch;
  state.snapshot = snapshot;
  state.rootIntentId = nextRootId;
  state.epoch = snapshot.epoch ?? 1;
  state.hasStarted = Boolean(nextRootId);
  state.isActive = state.hasStarted && !snapshot.isQuiescent;
  state.isStopped = Boolean(snapshot.isStopped) && !state.isActive;

  el.epochValue.textContent = `E${state.epoch}`;
  if (state.epoch > prevEpoch) {
    flashEpochBadge();
  }

  // Engine status pill
  el.engineStatePill.classList.remove('engine-active', 'engine-quiescent', 'engine-stopped');
  if (!snapshot.isQuiescent && state.hasStarted) {
    el.engineStatePill.classList.add('engine-active');
    const activeT = (snapshot.activeThoughts?.length ?? 0) + (snapshot.queuedThoughts?.length ?? 0);
    const inFlight = snapshot.inFlightTools?.length ?? 0;
    el.engineStateText.textContent = `RUNNING (${activeT} 节点 · ${inFlight} 工具)`;
  } else if (state.isStopped) {
    el.engineStatePill.classList.add('engine-stopped');
    el.engineStateText.textContent = 'STOPPED';
  } else {
    el.engineStatePill.classList.add('engine-quiescent');
    el.engineStateText.textContent = 'IDLE';
  }

  // Energy ledger bar
  const ledger = snapshot.energyLedger;
  if (ledger) {
    state.isUnlimitedEnergy = Boolean(ledger.unlimitedEnergy);
    const energyHud = el.energyLedgerText.closest('.energy-hud');
    if (ledger.unlimitedEnergy) {
      energyHud?.classList.remove('uncapped');
      el.energyLedgerText.textContent = '不限';
      el.energyBarFill.style.width = '100%';
      el.energyBarFill.classList.remove('warn', 'capped');
      el.energyBarFill.classList.add('unlimited');
      if (energyHud) {
        energyHud.title = '无限预算模式（仅受最大深度限制）';
      }
      el.resonancePoolText.textContent = '∞';
    } else if (ledger.maxSessionEnergy === null || ledger.maxSessionEnergy === undefined) {
      const used = ledger.totalEnergyInjected ?? 0;
      energyHud?.classList.add('uncapped');
      el.energyLedgerText.textContent = `累计 ${used}`;
      el.energyBarFill.style.width = '0%';
      el.energyBarFill.classList.remove('warn', 'capped', 'unlimited');
      if (energyHud) {
        energyHud.title = `累计分配预算 ${used}（每次提问按所选深度独立生效，无会话总上限；C_think=${ledger.cThink ?? 10}, E_min=${ledger.eMin ?? 10}）`;
      }
      el.resonancePoolText.textContent = String(ledger.resonanceEnergyPool ?? 0);
    } else {
      energyHud?.classList.remove('uncapped');
      const used = ledger.totalEnergyInjected ?? 0;
      const max = Math.max(1, ledger.maxSessionEnergy);
      const pct = Math.min(100, Math.round((used / max) * 100));
      el.energyLedgerText.textContent = `${used} / ${max}`;
      el.energyBarFill.style.width = `${pct}%`;
      el.energyBarFill.classList.remove('warn', 'capped', 'unlimited');
      if (used >= max) {
        el.energyBarFill.classList.add('capped');
      } else if (pct >= 75) {
        el.energyBarFill.classList.add('warn');
      }
      if (energyHud) {
        energyHud.title = `已分配预算 ${used} / 会话上限 ${max} (C_think=${ledger.cThink ?? 10}, E_min=${ledger.eMin ?? 10})`;
      }
      el.resonancePoolText.textContent = String(ledger.resonanceEnergyPool ?? 0);
    }
  }

  // Dynamic input dock button state (input NEVER disabled!)
  updateSendButtonAppearance();

  // Backfill traces/surfaces on initial connect or reload if local state is empty
  if (state.traces.length === 0 && Array.isArray(snapshot.recentTraces) && snapshot.recentTraces.length > 0) {
    for (const ev of snapshot.recentTraces) {
      ingestTraceEvent(ev, true);
    }
    scheduleDagRender();
  }
  if (snapshot.surfaces) {
    el.blockedCountBadge.textContent = String(snapshot.surfaces.blockedCount ?? 0);
    if (Array.isArray(snapshot.surfaces.passed)) {
      for (const out of snapshot.surfaces.passed) {
        ingestSurfaceOutput(out, true);
      }
    }
    if (Array.isArray(snapshot.surfaces.blocked)) {
      for (const rec of snapshot.surfaces.blocked) {
        ingestBlockedRecord(rec, true);
      }
    }
    renderChatStream();
  }

  reconcileGraphWithSnapshot(snapshot);
  renderThoughtRipples();
  if (state.selectedNodeId) renderInspector(state.selectedNodeId);

  // Render Blackboard & Virtual Workspace Canvas
  renderBlackboard();
  renderWorkspaceDocs();
}

function reconcileGraphWithSnapshot(snapshot) {
  if (!snapshot || !state.graph.nodes.size) return;
  const liveActiveIds = new Set((snapshot.activeThoughts || []).map((p) => p.id));
  const liveQueuedIds = new Set((snapshot.queuedThoughts || []).map((p) => p.id));
  const liveToolDispatches = new Set((snapshot.inFlightTools || []).map((t) => t.dispatchId));
  const snapTs = Number(snapshot.timestamp ?? 0);
  let changed = false;

  for (const node of state.graph.nodes.values()) {
    const lastTraceTs = node.traces?.length ? Number(node.traces[node.traces.length - 1].timestamp ?? 0) : 0;
    const isCoveredBySnapshot = Boolean(snapshot.isQuiescent) || (snapTs > 0 && lastTraceTs > 0 && snapTs > lastTraceTs);
    if (!isCoveredBySnapshot) continue;

    if (node.kind === 'tool' && node.status === 'running') {
      if (!node.dispatchId || !liveToolDispatches.has(node.dispatchId)) {
        node.status = snapshot.isStopped ? 'stopped' : 'done';
        changed = true;
      }
    } else if (node.kind === 'thought' && (node.status === 'running' || node.status === 'queued')) {
      if (!liveActiveIds.has(node.id) && !liveQueuedIds.has(node.id)) {
        node.status = snapshot.isStopped ? 'stopped' : 'dead';
        changed = true;
      }
    }
  }

  if (changed) {
    scheduleDagRender();
  }
}

function updateSendButtonAppearance() {
  if (el.btnStop) {
    el.btnStop.disabled = !state.isActive;
  }
  if (el.btnExportSession) {
    el.btnExportSession.disabled = !state.hasStarted;
  }
  if (state.isActive) {
    el.btnSend.textContent = '追加指令';
    el.btnSend.classList.add('impulse-mode');
    el.chatInput.classList.add('impulse-ready');
  } else if (state.hasStarted) {
    el.btnSend.textContent = '发送';
    el.btnSend.classList.remove('impulse-mode');
    el.chatInput.classList.remove('impulse-ready');
  } else {
    el.btnSend.textContent = '运行';
    el.btnSend.classList.remove('impulse-mode');
    el.chatInput.classList.remove('impulse-ready');
  }
}

// ==================== Chat Stream Management ====================
function addChatItem(key, item, deferRender = false) {
  if (state.seenChatKeys.has(key)) return;
  state.seenChatKeys.add(key);
  state.chatItems.push(item);
  if (!deferRender) {
    renderChatStream();
  }
}

function isChatNearBottom() {
  const gap = el.chatStream.scrollHeight - el.chatStream.scrollTop - el.chatStream.clientHeight;
  return gap < 96;
}

function ensureChatGroups() {
  let historyGroup = el.chatStream.querySelector('.chat-history-group');
  let liveGroup = el.chatStream.querySelector('.chat-live-group');
  if (!historyGroup || !liveGroup) {
    el.chatStream.innerHTML =
      '<div class="chat-history-group"></div><div class="chat-live-group"></div>';
    historyGroup = el.chatStream.querySelector('.chat-history-group');
    liveGroup = el.chatStream.querySelector('.chat-live-group');
  }
  return { historyGroup, liveGroup };
}

function scheduleLiveStreamsRender() {
  if (state.streamRafPending) return;
  state.streamRafPending = true;
  requestAnimationFrame(() => {
    state.streamRafPending = false;
    renderLiveStreamsOnly();
  });
}

function ingestStreamDelta(ev) {
  const id = String(ev.thoughtId ?? '');
  if (!id) return;
  if (ev.kind === 'done') {
    if (state.activeStreams.delete(id)) {
      scheduleLiveStreamsRender();
    }
    return;
  }

  let slot = state.activeStreams.get(id);
  const step = Number(ev.step ?? 1);
  if (!slot || slot.step !== step) {
    slot = {
      thoughtId: id,
      parentId: ev.parentId ?? null,
      role: ev.role || '',
      epoch: Number(ev.epoch ?? state.epoch),
      step,
      text: '',
      surfacePreview: '',
      reasoning: '',
    };
    state.activeStreams.set(id, slot);
  }

  const delta = String(ev.delta ?? '');
  if (!delta) return;

  if (ev.kind === 'reasoning') {
    slot.reasoning += delta;
    const prevR = state.reasoningByThought.get(id) || '';
    state.reasoningByThought.set(id, prevR + delta);
    const node = state.graph.nodes.get(id);
    if (node) {
      node.reasoningText = (node.reasoningText || '') + delta;
      if (state.selectedNodeId === id) {
        updateInspectorReasoningInPlace(id, node.reasoningText);
      }
    }
  } else if (ev.kind === 'text') {
    slot.text += delta;
  } else if (ev.kind === 'surface_preview') {
    slot.surfacePreview = slot.surfacePreview + delta;
  }

  // Only render a live bubble in the dialogue pane when user-facing reply text is streaming.
  if (slot.surfacePreview.length > 0 || slot.text.length > 0) {
    scheduleLiveStreamsRender();
  }
}

function updateInspectorReasoningInPlace(nodeId, reasoningText) {
  if (!el.inspectorBody || el.nodeInspector.classList.contains('collapsed')) return;
  const bodyEl = el.inspectorBody.querySelector(`[data-inspector-reasoning="${CSS.escape(nodeId)}"]`);
  const summaryEl = el.inspectorBody.querySelector(`[data-inspector-reasoning-sum="${CSS.escape(nodeId)}"]`);
  if (bodyEl && summaryEl) {
    summaryEl.textContent = `思考过程 (${reasoningText.length} 字)`;
    bodyEl.textContent = reasoningText;
  } else {
    renderInspector(nodeId);
  }
}

function killThoughtById(thoughtId) {
  const cleanId = String(thoughtId ?? '').trim();
  if (!cleanId || !state.hasStarted) return;
  if (sendWs({ type: 'kill_thought', thoughtId: cleanId, reason: 'studio_manual_kill' })) {
    showToast(`已发送终止请求：${cleanId}`, 2200);
  }
}

function getKillTargetForNode(node) {
  if (!node) return null;
  if (node.kind === 'thought' && (node.status === 'running' || node.status === 'queued')) {
    return node.id;
  }
  if (node.kind === 'tool' && node.status === 'running') {
    return node.relayThoughtId || node.originThoughtId || null;
  }
  return null;
}

function renderThoughtRipples() {
  if (!el.thoughtRipples) return;
  const chips = [];
  const seenIds = new Set();

  for (const node of state.graph.nodes.values()) {
    if (node.kind === 'thought' && (node.status === 'running' || node.status === 'queued')) {
      seenIds.add(node.id);
      const eTag = state.isUnlimitedEnergy ? '∞' : (node.energy ?? node.initialEnergy ?? 0);
      const queuedCls = node.status === 'queued' ? ' ripple-queued' : '';
      const statusHint = node.status === 'queued' ? '排队中' : '运行中';
      chips.push(`
        <div class="ripple-chip${queuedCls}" data-select-node="${escapeHtml(node.id)}" title="${escapeHtml(node.id)} (${statusHint} · E=${eTag}): ${escapeHtml(node.focusPrompt || node.subtitle || '')}">
          <span class="ripple-dot"></span>
          <span class="ripple-text"><strong>${escapeHtml(node.id)}</strong> · E=${eTag} · ${escapeHtml(truncate(node.focusPrompt || node.subtitle || statusHint, 16))}</span>
          <button class="ripple-kill-btn" type="button" data-kill-thought="${escapeHtml(node.id)}" title="终止节点 ${escapeHtml(node.id)}">终止</button>
        </div>
      `);
    } else if (node.kind === 'tool' && node.status === 'running') {
      const killId = node.relayThoughtId || node.originThoughtId || '';
      const killBtn = killId && !seenIds.has(`tool_${node.id}`)
        ? `<button class="ripple-kill-btn" type="button" data-kill-thought="${escapeHtml(killId)}" title="取消 ${escapeHtml(node.toolName)} 后续接力">终止</button>`
        : '';
      seenIds.add(`tool_${node.id}`);
      chips.push(`
        <div class="ripple-chip ripple-tool" data-select-node="${escapeHtml(node.id)}" title="工具执行中 (${escapeHtml(node.toolName)})">
          <span class="ripple-dot"></span>
          <span class="ripple-text">${escapeHtml(node.toolName)}</span>
          ${killBtn}
        </div>
      `);
    }
  }

  if (chips.length === 0) {
    el.thoughtRipples.classList.add('hidden');
    el.thoughtRipples.innerHTML = '';
    return;
  }

  el.thoughtRipples.classList.remove('hidden');
  el.thoughtRipples.innerHTML = `<span class="ripples-label">运行中</span>${chips.join('')}`;
}

// Reconcile live streaming cards in place so DOM nodes, scroll positions, and <details> states never jump or replay entry animations.
function syncLiveStreamDom(liveGroup) {
  const visibleSlots = [];
  const activeIds = new Set();

  for (const slot of state.activeStreams.values()) {
    const bodyText = slot.surfacePreview || slot.text;
    if (!bodyText) continue;
    visibleSlots.push({ slot, bodyText });
    activeIds.add(slot.thoughtId);
  }

  for (const child of Array.from(liveGroup.querySelectorAll('[data-stream-id]'))) {
    const sid = child.getAttribute('data-stream-id') || '';
    if (!activeIds.has(sid)) {
      child.remove();
    }
  }

  for (const { slot, bodyText } of visibleSlots) {
    let card = liveGroup.querySelector(`[data-stream-id="${CSS.escape(slot.thoughtId)}"]`);
    if (!card) {
      card = document.createElement('div');
      card.className = 'msg-card stream-live';
      card.setAttribute('data-stream-id', slot.thoughtId);
      card.innerHTML = `
        <div class="msg-meta">
          <span class="pill-tag cyan">输出中</span>
          <span class="stream-meta-label"></span>
          <button class="stream-kill-btn" type="button" data-kill-thought="${escapeHtml(slot.thoughtId)}" title="终止该节点">终止</button>
        </div>
        <details class="msg-reasoning hidden">
          <summary class="stream-reasoning-summary"></summary>
          <div class="msg-reasoning-body stream-reasoning-body"></div>
        </details>
        <div class="msg-body md-body stream-body-target"></div>
      `;
      liveGroup.appendChild(card);
    }

    const metaLabel = card.querySelector('.stream-meta-label');
    if (metaLabel) {
      const nextMeta = `${slot.thoughtId}${slot.role ? ` · ${slot.role}` : ''} · E${slot.epoch}`;
      if (metaLabel.textContent !== nextMeta) metaLabel.textContent = nextMeta;
    }

    const reasoningWrap = card.querySelector('details.msg-reasoning');
    const reasoningSum = card.querySelector('.stream-reasoning-summary');
    const reasoningBody = card.querySelector('.stream-reasoning-body');
    if (reasoningWrap && reasoningSum && reasoningBody) {
      if (slot.reasoning) {
        reasoningWrap.classList.remove('hidden');
        reasoningSum.textContent = `思考过程 (${slot.reasoning.length} 字)`;
        if (reasoningWrap.open) {
          reasoningBody.textContent = slot.reasoning;
        }
      } else {
        reasoningWrap.classList.add('hidden');
      }
    }

    const bodyTarget = card.querySelector('.stream-body-target');
    if (bodyTarget) {
      bodyTarget.innerHTML = `${renderMarkdown(bodyText)}<span class="stream-cursor"></span>`;
    }
  }
}

function renderLiveStreamsOnly() {
  if (state.chatItems.length === 0 && state.activeStreams.size === 0) return;
  const stickToBottom = isChatNearBottom();
  const { liveGroup } = ensureChatGroups();
  syncLiveStreamDom(liveGroup);
  if (stickToBottom) {
    el.chatStream.scrollTop = el.chatStream.scrollHeight;
  }
}

function ingestSurfaceOutput(output, deferRender = false) {
  if (output.thoughtId) {
    state.activeStreams.delete(output.thoughtId);
    if (!output.reasoning && state.reasoningByThought.has(output.thoughtId)) {
      output.reasoning = state.reasoningByThought.get(output.thoughtId);
    }
    state.reasoningByThought.delete(output.thoughtId);
  }
  addChatItem(
    `surf_pass_${output.id}`,
    {
      kind: 'surface_pass',
      timestamp: output.timestamp,
      output,
    },
    deferRender
  );
}

function ingestBlockedRecord(record, deferRender = false) {
  if (record.thoughtId) {
    state.activeStreams.delete(record.thoughtId);
  }
  const key = `surf_block_${record.thoughtId}_${record.timestamp}_${record.reason}`;
  addChatItem(
    key,
    {
      kind: 'surface_blocked',
      timestamp: record.timestamp,
      record,
    },
    deferRender
  );
  const count = state.chatItems.filter((i) => i.kind === 'surface_blocked').length;
  el.blockedCountBadge.textContent = String(count);
}

function renderChatStream() {
  const showGhosts = el.toggleGhostSurfaces.checked;
  const visible = state.chatItems.filter((item) => showGhosts || item.kind !== 'surface_blocked');

  if (visible.length === 0 && state.activeStreams.size === 0) {
    if (!state.hasStarted) {
      el.chatStream.innerHTML = `
        <div class="empty-hint">
          <div class="empty-title">就绪</div>
          <p>
            输入任务后点击 <strong>运行</strong>。执行期间可随时发送新指令更新约束，或终止单个运行中的节点。
          </p>
        </div>
      `;
    }
    return;
  }

  const html = visible
    .map((item) => {
      if (item.kind === 'user_intent') {
        return `
          <div class="msg-card user-intent">
            <div class="msg-meta">
              <span class="pill-tag cyan">输入</span>
              <span>E${item.epoch}</span>
              <span>${formatMs(item.elapsedMs)}</span>
            </div>
            ${renderMediaStripHtml(item.localMedia, item.assets)}
            <div class="msg-body md-body">${renderMarkdown(item.text)}</div>
          </div>
        `;
      }

      if (item.kind === 'user_impulse') {
        return `
          <div class="msg-card user-impulse">
            <div class="msg-meta">
              <span class="pill-tag amber">追加指令</span>
              <span>E${item.previousEpoch} → E${item.epoch}</span>
              <span>${formatMs(item.elapsedMs)}</span>
            </div>
            ${renderMediaStripHtml(item.localMedia, item.assets)}
            <div class="msg-body md-body">${renderMarkdown(item.text)}</div>
          </div>
        `;
      }

      if (item.kind === 'surface_pass') {
        const out = item.output;
        const urgency = out.urgency || 'milestone';
        const urgencyTag =
          urgency === 'final'
            ? `<span class="pill-tag emerald">结果</span>`
            : urgency === 'stream_chunk'
              ? `<span class="pill-tag cyan">片段</span>`
              : `<span class="pill-tag blue">进展</span>`;
        const upgradeBadge =
          out.upgradedFrom || out.supersedesPrevious
            ? `<span class="pill-tag amber">更新${out.upgradedFrom ? ` (${escapeHtml(out.upgradedFrom)})` : ''}</span>`
            : '';
        const breakoutFoot = out.breakoutReason
          ? `<div class="msg-footnote">更新依据: ${escapeHtml(out.breakoutReason)}</div>`
          : '';
        const reasoningDrawer = out.reasoning
          ? `<details class="msg-reasoning">
               <summary>思考过程 (${out.reasoning.length} 字)</summary>
               <div class="msg-reasoning-body">${escapeHtml(out.reasoning)}</div>
             </details>`
          : '';
        return `
          <div class="msg-card surface-pass urgency-${escapeHtml(urgency)}">
            <div class="msg-meta">
              ${urgencyTag}
              ${upgradeBadge}
              <span>${escapeHtml(out.id)} · ${escapeHtml(out.thoughtId)} · E${out.epoch}</span>
            </div>
            ${reasoningDrawer}
            ${renderMediaStripHtml(null, out.assets)}
            <div class="msg-body md-body">${renderMarkdown(out.message)}</div>
            ${breakoutFoot}
          </div>
        `;
      }

      if (item.kind === 'surface_blocked') {
        const rec = item.record;
        const reasonLabel =
          rec.reason === 'stale_epoch'
            ? `过期输出 (E${rec.baseEpoch} < E${rec.currentEpoch})`
            : rec.reason === 'debounced_merged'
              ? '并发输出合并'
              : rec.reason === 'duplicate_window'
                ? '重复输出过滤'
                : rec.reason;
        return `
          <div class="msg-card surface-blocked">
            <div class="msg-meta">
              <span class="pill-tag red">已拦截</span>
              <span>${escapeHtml(rec.thoughtId)} · ${escapeHtml(reasonLabel)}</span>
            </div>
            <div class="msg-body">${escapeHtml(rec.message)}</div>
            <div class="msg-footnote">${escapeHtml(rec.detail)}</div>
          </div>
        `;
      }

      if (item.kind === 'callout') {
        return `
          <div class="msg-card system-callout ${item.variant || ''}">
            <div class="msg-meta">
              <span class="pill-tag ${item.badgeColor || 'purple'}">${escapeHtml(item.badge)}</span>
              <span>E${item.epoch}</span>
              <span>${formatMs(item.elapsedMs)}</span>
            </div>
            <div>${escapeHtml(item.text)}</div>
          </div>
        `;
      }

      return '';
    })
    .join('');

  const stickToBottom = isChatNearBottom();
  const { historyGroup, liveGroup } = ensureChatGroups();
  historyGroup.innerHTML = html;
  syncLiveStreamDom(liveGroup);
  if (stickToBottom) {
    el.chatStream.scrollTop = el.chatStream.scrollHeight;
  }
}

// ==================== Trace Ingestion & Incremental DAG ====================
function ingestTraceEvent(event, deferRender = false) {
  const d = event.data || {};
  const discriminator = [
    d.dispatchId ?? '',
    d.entryId ?? '',
    d.childId ?? '',
    d.surfaceId ?? '',
    d.ruleId ?? '',
    d.target ?? '',
    d.supersededBy ?? '',
  ].join('|');
  const dedupKey = `${event.timestamp}_${event.elapsedMs}_${event.type}_${event.thoughtId ?? ''}_${discriminator}_${event.summary}`;
  if (state.seenTraceKeys.has(dedupKey)) return;
  state.seenTraceKeys.add(dedupKey);
  state.traces.push(event);
  el.traceCountBadge.textContent = String(state.traces.length);

  // Sync HUD epoch immediately on EPOCH_BUMP
  if (event.type === 'EPOCH_BUMP') {
    state.epoch = event.epoch;
    el.epochValue.textContent = `E${event.epoch}`;
    flashEpochBadge();
    const localMedia = state.sentMediaQueue.length > 0 ? state.sentMediaQueue.shift() : null;
    addChatItem(
      `impulse_E${event.epoch}_${event.elapsedMs}`,
      {
        kind: 'user_impulse',
        epoch: event.epoch,
        previousEpoch: event.data?.previousEpoch ?? Math.max(1, event.epoch - 1),
        elapsedMs: event.elapsedMs,
        text: String(event.data?.userText ?? event.summary),
        localMedia,
        assets: Array.isArray(event.data?.assets) ? event.data.assets : [],
      },
      deferRender
    );
  } else if (event.type === 'BOARD_WRITE' && event.data?.entryType === 'root_intent') {
    const raw = event.summary.match(/"(.+)"/)?.[1] ?? event.summary;
    const localMedia = state.sentMediaQueue.length > 0 ? state.sentMediaQueue.shift() : null;
    addChatItem(
      `root_${event.data?.entryId ?? event.elapsedMs}`,
      {
        kind: 'user_intent',
        epoch: event.epoch,
        elapsedMs: event.elapsedMs,
        text: raw,
        localMedia,
        assets: Array.isArray(event.data?.assets) ? event.data.assets : [],
      },
      deferRender
    );
  } else if (event.type === 'SURFACE_BLOCKED') {
    ingestBlockedRecord(
      {
        thoughtId: event.thoughtId ?? '?',
        baseEpoch: Number(event.data?.baseEpoch ?? event.epoch),
        currentEpoch: Number(event.data?.currentEpoch ?? event.epoch),
        message: String(event.data?.message ?? event.summary),
        urgency: String(event.data?.urgency ?? 'milestone'),
        reason: String(event.data?.reason ?? 'stale_epoch'),
        detail: String(event.data?.detail ?? event.summary),
        timestamp: event.timestamp,
      },
      deferRender
    );
  } else if (event.type === 'THOUGHT_KILL') {
    const killedId = String(event.thoughtId ?? event.data?.thoughtId ?? '?');
    state.activeStreams.delete(killedId);
    scheduleLiveStreamsRender();
    addChatItem(
      `kill_${event.elapsedMs}_${killedId}`,
      {
        kind: 'callout',
        variant: 'guard',
        badge: '节点已终止',
        badgeColor: 'red',
        epoch: event.epoch,
        elapsedMs: event.elapsedMs,
        text: `已终止节点 ${killedId} (${event.data?.status ?? 'cancelled'})。`,
      },
      deferRender
    );
  } else if (event.type === 'RESONANCE_FIRE') {
    addChatItem(
      `res_${event.elapsedMs}_${event.thoughtId}`,
      {
        kind: 'callout',
        badge: '规则触发',
        badgeColor: 'purple',
        epoch: event.epoch,
        elapsedMs: event.elapsedMs,
        text: `规则「${event.data?.ruleName ?? event.data?.ruleId ?? 'Resonance'}」命中，启动节点 ${event.thoughtId} (E=${state.isUnlimitedEnergy ? '∞' : event.energy})。`,
      },
      deferRender
    );
  } else if (event.type === 'TOOL_BLOCKED_STALE_WRITE') {
    addChatItem(
      `stale_write_${event.elapsedMs}_${event.thoughtId}`,
      {
        kind: 'callout',
        variant: 'guard',
        badge: '写操作拦截',
        badgeColor: 'red',
        epoch: event.epoch,
        elapsedMs: event.elapsedMs,
        text: `节点 ${event.thoughtId} (E${event.data?.parentBaseEpoch}) 的写工具 ${event.data?.toolName} 因 Epoch 变更已拦截，转由节点 ${event.data?.reviewThoughtId} (E${event.data?.currentEpoch}) 重新评估。`,
      },
      deferRender
    );
  } else if (event.type === 'THOUGHT_ERROR') {
    addChatItem(
      `thought_err_${event.elapsedMs}_${event.thoughtId}`,
      {
        kind: 'callout',
        variant: 'guard',
        badge: '节点错误',
        badgeColor: 'red',
        epoch: event.epoch,
        elapsedMs: event.elapsedMs,
        text: `节点 ${event.thoughtId} 执行失败：${event.data?.error ?? event.summary}`,
      },
      deferRender
    );
  } else if (event.type === 'IMPULSE_DEDUP') {
    addChatItem(
      `impulse_dedup_${event.elapsedMs}`,
      {
        kind: 'callout',
        variant: 'info',
        badge: '重复指令跳过',
        badgeColor: 'amber',
        epoch: event.epoch,
        elapsedMs: event.elapsedMs,
        text: `指令“${truncate(event.data?.userText ?? '', 48)}”与当前有效指令重复，已忽略。`,
      },
      deferRender
    );
  } else if (event.type === 'ENGINE_STOPPED') {
    state.isActive = false;
    state.isStopped = true;
    state.activeStreams.clear();
    scheduleLiveStreamsRender();
    updateSendButtonAppearance();
    addChatItem(
      `engine_stop_${event.elapsedMs}_E${event.epoch}`,
      {
        kind: 'callout',
        variant: 'guard',
        badge: '已停止',
        badgeColor: 'amber',
        epoch: event.epoch,
        elapsedMs: event.elapsedMs,
        text: `已停止运行中节点 ${event.data?.abortedThoughts ?? 0} 个、排队节点 ${event.data?.droppedQueued ?? 0} 个、在途工具 ${event.data?.cancelledTools ?? 0} 个。黑板与工作区状态已保留。`,
      },
      deferRender
    );
  }

  applyTraceToGraph(event);
  appendTraceRow(event);

  if (state.selectedNodeId) {
    renderInspector(state.selectedNodeId);
  }

  if (!deferRender) {
    renderThoughtRipples();
    scheduleDagRender();
  }
}

function getMaxGraphCol() {
  let maxCol = 0;
  for (const node of state.graph.nodes.values()) {
    if (node.col > maxCol) maxCol = node.col;
  }
  return maxCol;
}

function ensureNode(id, defaults) {
  const existing = state.graph.nodes.get(id);
  if (existing) {
    Object.assign(existing, defaults);
    return existing;
  }
  state.graph.seq += 1;
  const created = {
    id,
    order: state.graph.seq,
    col: 0,
    x: 0,
    y: 0,
    traces: [],
    ...defaults,
  };
  state.graph.nodes.set(id, created);
  return created;
}

function addEdge(from, to, kind, label = '', meta = {}) {
  if (!from || !to || from === to) return;
  const key = `${from}->${to}::${kind}::${label}`;
  if (state.graph.edges.has(key)) return;
  state.graph.edges.set(key, { id: key, from, to, kind, label, ...meta });
}

function attachTraceToNode(nodeId, event) {
  const node = state.graph.nodes.get(nodeId);
  if (node) {
    node.traces.push(event);
  }
}

function applyTraceToGraph(event) {
  const g = state.graph;
  const d = event.data || {};

  if (event.type === 'EPOCH_BUMP') {
    const newEpoch = Number(d.newEpoch ?? event.epoch);
    const shockCol = Math.max(1, getMaxGraphCol());
    const impulseId = `impulse_E${newEpoch}`;
    const node = ensureNode(impulseId, {
      kind: 'impulse',
      label: `EPOCH E${newEpoch}`,
      subtitle: truncate(d.userText ?? event.summary, 24),
      fullText: String(d.userText ?? event.summary),
      epoch: newEpoch,
      col: shockCol,
      energy: d.requestedEnergy ?? event.energy ?? 0,
    });
    node.traces.push(event);
    g.impulseNodeByEpoch.set(newEpoch, impulseId);
    g.shocks.push({
      id: `shock_E${newEpoch}`,
      epoch: newEpoch,
      col: shockCol,
      label: `EPOCH E${newEpoch} · ${truncate(d.userText ?? '', 22)}`,
    });
    return;
  }

  if (event.type === 'THOUGHT_SPAWN') {
    const childId = String(d.childId ?? event.thoughtId ?? '');
    if (!childId) return;
    const existing = g.nodes.get(childId);
    const parentId = d.parentId ? String(d.parentId) : null;
    const baseEpoch = Number(d.baseEpoch ?? event.epoch);
    const energy = Number(d.allocatedEnergy ?? event.energy ?? 0);
    const focusPrompt = String(d.focusPrompt ?? existing?.focusPrompt ?? '');
    const upgraded = Boolean(d.inheritedFromStaleParent);
    const relayTools = g.relayToolsByThoughtId.get(childId);

    const eStr = state.isUnlimitedEnergy ? '∞' : energy;
    let col = existing?.col ?? 0;
    const reviewSource = g.blockedNodeByReviewId.get(childId);
    if (reviewSource && g.nodes.has(reviewSource)) {
      col = Math.max(col, g.nodes.get(reviewSource).col + 1);
      addEdge(reviewSource, childId, 'blocked', `复核 E=${eStr}`);
    } else if (relayTools && relayTools.size > 0) {
      for (const tNodeId of relayTools) {
        const tNode = g.nodes.get(tNodeId);
        if (tNode) col = Math.max(col, tNode.col + 1);
      }
    } else if (!parentId && baseEpoch > 1 && g.impulseNodeByEpoch.has(baseEpoch)) {
      const impId = g.impulseNodeByEpoch.get(baseEpoch);
      const impNode = g.nodes.get(impId);
      col = Math.max(col, (impNode?.col ?? 1) + 1);
      addEdge(impId, childId, 'impulse', `E=${eStr}`);
    } else if (parentId && g.nodes.has(parentId)) {
      col = Math.max(col, g.nodes.get(parentId).col + 1);
      const priTag = d.priority && d.priority !== 'normal' ? ` · ${String(d.priority).toUpperCase()}` : '';
      const edgeLabel = `E=${eStr}${priTag}${upgraded ? ` · ↻E${baseEpoch}` : ''}`;
      addEdge(parentId, childId, 'spawn', edgeLabel, { upgraded });
    }

    const role = d.role ? String(d.role) : existing?.role || '';
    const priority = d.priority ? String(d.priority) : existing?.priority || '';
    const node = ensureNode(childId, {
      kind: 'thought',
      status: existing?.status === 'running' || existing?.status === 'dead' ? existing.status : 'queued',
      label: role ? `${childId} · ${truncate(role, 10)}` : childId,
      role,
      priority,
      subtitle: truncate(focusPrompt || existing?.subtitle || '', 24),
      focusPrompt,
      parentId,
      baseEpoch,
      observedEpoch: baseEpoch,
      epoch: event.epoch,
      energy,
      initialEnergy: energy,
      upgraded,
      isResonance: Boolean(existing?.isResonance),
      col,
    });
    node.traces.push(event);
    return;
  }

  if (event.type === 'RESONANCE_FIRE') {
    const thoughtId = String(d.thoughtId ?? event.thoughtId ?? '');
    if (!thoughtId) return;
    const anchorId = `res_anchor_${event.elapsedMs}_${thoughtId}`;
    const anchorCol = Math.max(2, getMaxGraphCol());
    const anchor = ensureNode(anchorId, {
      kind: 'resonance_anchor',
      label: '规则触发',
      subtitle: truncate(d.ruleName ?? d.ruleId ?? 'RESONANCE_FIRE', 22),
      fullText: `${d.ruleName ?? ''} (triggered by ${d.triggerEntryId ?? ''})`,
      epoch: event.epoch,
      energy: Number(d.energy ?? event.energy ?? 0),
      col: anchorCol,
    });
    anchor.traces.push(event);

    const thought = ensureNode(thoughtId, {
      kind: 'thought',
      status: 'queued',
      label: thoughtId,
      subtitle: '聚合节点',
      focusPrompt: String(event.summary ?? ''),
      parentId: anchorId,
      baseEpoch: event.epoch,
      epoch: event.epoch,
      energy: Number(d.energy ?? event.energy ?? 0),
      initialEnergy: Number(d.energy ?? event.energy ?? 0),
      isResonance: true,
      col: anchorCol + 1,
    });
    thought.traces.push(event);

    const resEnergyStr = state.isUnlimitedEnergy ? '∞' : (d.energy ?? event.energy ?? '');
    addEdge(anchorId, thoughtId, 'resonance', `触发 E=${resEnergyStr}`);
    return;
  }

  if (event.type === 'THOUGHT_START') {
    const id = String(event.thoughtId ?? '');
    if (!id) return;
    const existing = g.nodes.get(id);
    const parentId = event.parentId ? String(event.parentId) : null;
    const role = String(d.role ?? existing?.role ?? '');
    const col = existing
      ? existing.col
      : parentId && g.nodes.has(parentId)
        ? g.nodes.get(parentId).col + 1
        : 0;
    const node = ensureNode(id, {
      kind: 'thought',
      status: 'running',
      label: role ? `${id} · ${truncate(role, 10)}` : existing?.label ?? id,
      role,
      step: Number(d.step ?? existing?.step ?? 1),
      maxSteps: Number(d.maxSteps ?? existing?.maxSteps ?? 12),
      subtitle: truncate(d.focusPrompt ?? existing?.focusPrompt ?? '', 24),
      focusPrompt: String(d.focusPrompt ?? existing?.focusPrompt ?? ''),
      parentId: existing?.parentId ?? parentId,
      baseEpoch: Number(d.baseEpoch ?? existing?.baseEpoch ?? event.epoch),
      observedEpoch: Number(d.observedEpoch ?? d.baseEpoch ?? existing?.observedEpoch ?? event.epoch),
      epoch: event.epoch,
      energy: Number(event.energy ?? existing?.energy ?? 0),
      initialEnergy: Number(event.energy ?? existing?.initialEnergy ?? 0),
      isResonance: existing?.isResonance ?? String(parentId ?? '').startsWith('resonance:'),
      startedAt: existing?.startedAt ?? event.timestamp,
      col,
    });
    node.traces.push(event);
    return;
  }

  if (event.type === 'THOUGHT_KILL') {
    const id = String(event.thoughtId ?? d.thoughtId ?? '');
    if (!id) return;
    if (state.activeStreams.delete(id)) {
      scheduleLiveStreamsRender();
    }
    const node = g.nodes.get(id);
    if (node) {
      node.status = 'stopped';
      node.wasStopped = true;
      node.wasKilled = true;
      node.traces.push(event);
    }
    for (const other of g.nodes.values()) {
      if (other.kind === 'tool' && other.status === 'running' && (other.originThoughtId === id || other.relayThoughtId === id)) {
        other.status = 'stopped';
        other.traces.push(event);
      }
    }
    return;
  }

  if (event.type === 'THOUGHT_DIE') {
    const id = String(event.thoughtId ?? '');
    if (!id) return;
    if (state.activeStreams.delete(id)) {
      scheduleLiveStreamsRender();
    }
    const node = g.nodes.get(id);
    if (node) {
      node.status = 'dead';
      node.wasStopped = Boolean(d.stopped) || Boolean(node.wasStopped);
      node.hasError = Boolean(d.error) || Boolean(node.hasError);
      node.durationMs = Number(d.durationMs ?? (node.startedAt ? Math.max(0, event.timestamp - node.startedAt) : 0));
      node.scratchpadClearedMessages = Number(d.scratchpadClearedMessages ?? 1);
      node.initialEnergy = Number(d.initialEnergy ?? node.initialEnergy ?? 0);
      node.thinkCost = Number(d.thinkCost ?? 10);
      node.remainingEnergy = Number(d.remainingEnergy ?? 0);
      node.allocatedEnergy = Number(d.allocatedEnergy ?? 0);
      node.dieEpoch = Number(d.currentEpoch ?? event.epoch);
      node.traces.push(event);
    }
    return;
  }

  if (event.type === 'THOUGHT_ERROR') {
    const id = String(event.thoughtId ?? '');
    const node = g.nodes.get(id);
    if (node) {
      node.hasError = true;
      node.errorMessage = String(d.error ?? event.summary);
      node.traces.push(event);
    }
    return;
  }

  if (event.type === 'THOUGHT_DEDUP') {
    const parentId = String(d.parentId ?? event.thoughtId ?? '');
    const matchedId = String(d.matchedThoughtId ?? '');
    if (parentId && matchedId && g.nodes.has(parentId) && g.nodes.has(matchedId)) {
      addEdge(parentId, matchedId, 'dedup', '去重');
    }
    attachTraceToNode(parentId, event);
    return;
  }

  if (event.type === 'THOUGHT_EVICTED_STALE') {
    const id = String(event.thoughtId ?? '');
    const node = g.nodes.get(id);
    if (node) {
      node.status = 'evicted';
      node.evictedLag = Number(d.epochLag ?? 0);
      node.traces.push(event);
    }
    return;
  }

  if (event.type === 'ENGINE_STOPPED') {
    for (const node of g.nodes.values()) {
      if (node.kind === 'tool' && node.status === 'running') {
        node.status = 'stopped';
        node.traces.push(event);
      } else if (node.kind === 'thought') {
        if (node.pendingJoinRemaining?.length) {
          node.pendingJoinRemaining = [];
        }
        if (node.status === 'queued') {
          node.status = 'stopped';
          node.wasStopped = true;
          node.traces.push(event);
        }
      }
    }
    return;
  }

  if (event.type === 'TOOL_DISPATCH') {
    const dispatchId = String(d.dispatchId ?? `disp_${event.elapsedMs}`);
    const originId = String(d.originThoughtId ?? event.thoughtId ?? '');
    const toolNodeId = `tool_${dispatchId}`;
    const origin = g.nodes.get(originId);
    const col = (origin?.col ?? 0) + 1;
    const toolName = String(d.toolName ?? 'tool');
    const canonicalArgs = String(d.canonicalArgs ?? JSON.stringify(d.args ?? {}));
    const cacheKey = `${toolName}::${canonicalArgs}`;

    const node = ensureNode(toolNodeId, {
      kind: 'tool',
      status: 'running',
      label: toolName,
      subtitle: truncate(canonicalArgs, 24),
      toolName,
      args: d.args ?? {},
      canonicalArgs,
      effect: d.effect ?? 'read',
      dispatchId,
      pendingEntryId: d.pendingEntryId,
      originThoughtId: originId,
      relayThoughtId: d.relayThoughtId ? String(d.relayThoughtId) : '',
      epoch: event.epoch,
      energy: Number(d.allocatedEnergy ?? event.energy ?? 0),
      dedupCount: 0,
      col,
    });
    node.traces.push(event);
    g.toolNodeByDispatchId.set(dispatchId, toolNodeId);
    g.latestToolByCacheKey.set(cacheKey, toolNodeId);

    const eDisp = state.isUnlimitedEnergy ? '∞' : (d.allocatedEnergy ?? event.energy ?? '');
    const edgeLabel = `E=${eDisp}${d.scaled ? '↓' : ''}`;
    addEdge(originId, toolNodeId, 'tool', edgeLabel, { flowing: true, toolNodeId });
    attachTraceToNode(originId, event);
    return;
  }

  if (event.type === 'TOOL_DEDUP') {
    const dispatchId = String(d.dispatchId ?? '');
    const originId = String(event.thoughtId ?? '');
    const leaderDispatchId = d.leaderDispatchId ? String(d.leaderDispatchId) : '';
    const cacheKey = String(d.cacheKey ?? '');

    let targetToolId = leaderDispatchId ? g.toolNodeByDispatchId.get(leaderDispatchId) : undefined;
    if (!targetToolId && cacheKey) {
      targetToolId = g.latestToolByCacheKey.get(cacheKey);
    }

    if (targetToolId && g.nodes.has(targetToolId)) {
      const target = g.nodes.get(targetToolId);
      target.dedupCount = (target.dedupCount ?? 0) + 1;
      target.traces.push(event);
      if (dispatchId) {
        g.toolNodeByDispatchId.set(dispatchId, targetToolId);
      }
      addEdge(originId, targetToolId, 'dedup', `单飞 E=${d.allocatedEnergy ?? event.energy ?? ''}`);
    }
    attachTraceToNode(originId, event);
    return;
  }

  if (event.type === 'TOOL_DONE') {
    const dispatchId = String(d.dispatchId ?? '');
    const originId = String(d.originThoughtId ?? event.thoughtId ?? '');
    const relayId = d.relayThoughtId ? String(d.relayThoughtId) : '';
    const toolNodeId = g.toolNodeByDispatchId.get(dispatchId);
    const toolNode = toolNodeId ? g.nodes.get(toolNodeId) : undefined;

    if (toolNode) {
      if (!d.dedupMode) {
        toolNode.status = d.ok === false ? 'error' : 'done';
        toolNode.durationMs = Number(d.durationMs ?? 0);
        toolNode.boardEntryId = d.boardEntryId;
        toolNode.supersededPendingId = d.supersededPendingId;
      }
      toolNode.traces.push(event);
    }

    if (relayId && relayId !== originId) {
      if (toolNodeId) {
        const set = g.relayToolsByThoughtId.get(relayId) || new Set();
        set.add(toolNodeId);
        g.relayToolsByThoughtId.set(relayId, set);
      }
      // Remove any redundant direct spawn chord originId -> relayId so the DAG cleanly shows origin -> tool -> relay
      for (const [edgeKey, edgeVal] of g.edges.entries()) {
        if (edgeVal.from === originId && edgeVal.to === relayId && edgeVal.kind === 'spawn') {
          g.edges.delete(edgeKey);
        }
      }
      const existingRelay = g.nodes.get(relayId);
      const relayCol = Math.max(existingRelay?.col ?? 0, (toolNode?.col ?? getMaxGraphCol()) + 1);
      const rEnergy = Number(d.relayEnergy ?? existingRelay?.energy ?? event.energy ?? 0);
      const relayNode = ensureNode(relayId, {
        kind: 'thought',
        status: existingRelay?.status ?? 'queued',
        label: existingRelay?.label ?? relayId,
        subtitle: existingRelay?.subtitle || `接力 ${d.toolName ?? ''}`,
        focusPrompt: existingRelay?.focusPrompt || '',
        parentId: originId,
        baseEpoch: Number(d.relayEpoch ?? existingRelay?.baseEpoch ?? event.epoch),
        epoch: event.epoch,
        energy: rEnergy,
        initialEnergy: rEnergy,
        isResonance: false,
        col: relayCol,
      });
      relayNode.traces.push(event);

      if (toolNodeId) {
        const rStr = state.isUnlimitedEnergy ? '∞' : (d.relayEnergy ?? rEnergy);
        addEdge(
          toolNodeId,
          relayId,
          d.dedupMode ? 'dedup' : 'tool',
          `${d.dedupMode ? '复用' : '接力'} E=${rStr}`
        );
      }
    } else if (originId) {
      attachTraceToNode(originId, event);
    }
    return;
  }

  if (event.type === 'TOOL_BLOCKED_STALE_WRITE') {
    const originId = String(d.originThoughtId ?? event.thoughtId ?? '');
    const origin = g.nodes.get(originId);
    const reviewId = String(d.reviewThoughtId ?? '');
    const staleEpoch = d.observedEpoch ?? d.parentBaseEpoch ?? '?';
    const blockedId = `blocked_write_${originId}_${event.elapsedMs}`;
    const col = (origin?.col ?? 1) + 1;

    const node = ensureNode(blockedId, {
      kind: 'tool_blocked',
      label: `🛡 ${d.toolName ?? 'write_tool'}`,
      subtitle: `写拦截 E${staleEpoch}<E${d.currentEpoch}`,
      toolName: String(d.toolName ?? ''),
      args: d.args ?? {},
      parentBaseEpoch: staleEpoch,
      currentEpoch: d.currentEpoch,
      energy: Number(d.allocatedEnergy ?? event.energy ?? 0),
      reviewThoughtId: reviewId,
      col,
    });
    node.traces.push(event);
    if (reviewId) {
      g.blockedNodeByReviewId.set(reviewId, blockedId);
    }
    addEdge(originId, blockedId, 'blocked', '🛡 写拦截');
    attachTraceToNode(originId, event);
    return;
  }

  if (event.type === 'ENERGY_DROP') {
    const originId = String(event.thoughtId ?? '');
    if (!originId || !g.nodes.has(originId)) return;
    g.dropSeq += 1;
    const dropId = `drop_${g.dropSeq}`;
    const origin = g.nodes.get(originId);

    const node = ensureNode(dropId, {
      kind: 'drop',
      label: '✕ E_DROP',
      subtitle: truncate(d.target ?? 'dropped', 18),
      target: String(d.target ?? ''),
      requestedEnergy: d.requestedEnergy,
      allocatedEnergy: d.allocatedEnergy,
      reason: d.reason,
      epoch: event.epoch,
      col: origin.col + 1,
    });
    node.traces.push(event);
    addEdge(originId, dropId, 'drop', `${d.allocatedEnergy ?? 0}<E_min`);
    attachTraceToNode(originId, event);
    return;
  }

  // Attach remaining lifecycle events to their originating thought for Node Inspector detail.
  if (event.thoughtId) {
    attachTraceToNode(String(event.thoughtId), event);
  }
}

// ==================== Layered DAG Layout & SVG Rendering ====================
const LAYOUT = {
  nodeW: 172,
  nodeH: 64,
  dropW: 126,
  dropH: 40,
  colStep: 274,
  rowStep: 92,
  padX: 36,
  padY: 46,
};

function cubicBezierPoint(p0, p1, p2, p3, t) {
  const u = 1 - t;
  const tt = t * t;
  const uu = u * u;
  const uuu = uu * u;
  const ttt = tt * t;
  return {
    x: uuu * p0.x + 3 * uu * t * p1.x + 3 * u * tt * p2.x + ttt * p3.x,
    y: uuu * p0.y + 3 * uu * t * p1.y + 3 * u * tt * p2.y + ttt * p3.y,
  };
}

function scheduleDagRender() {
  if (state.renderScheduled) return;
  state.renderScheduled = true;
  requestAnimationFrame(() => {
    state.renderScheduled = false;
    renderDag();
  });
}

function getVisibleNodesAndEdges() {
  const showDrops = el.toggleEnergyDrops.checked;
  const nodes = [];
  const nodeSet = new Set();

  for (const node of state.graph.nodes.values()) {
    if (!showDrops && node.kind === 'drop') continue;
    nodes.push(node);
    nodeSet.add(node.id);
  }

  const edges = [];
  for (const edge of state.graph.edges.values()) {
    if (nodeSet.has(edge.from) && nodeSet.has(edge.to)) {
      edges.push(edge);
    }
  }
  return { nodes, edges };
}

function computeDagLayout(nodes, edges) {
  // Build first-parent lookup to keep children near their parent vertically.
  const firstParent = new Map();
  for (const edge of edges) {
    if (!firstParent.has(edge.to)) {
      firstParent.set(edge.to, edge.from);
    }
  }

  const columns = new Map();
  for (const node of nodes) {
    const list = columns.get(node.col) || [];
    list.push(node);
    columns.set(node.col, list);
  }

  const sortedCols = Array.from(columns.keys()).sort((a, b) => a - b);
  let maxRowCount = 1;

  for (const col of sortedCols) {
    const colNodes = columns.get(col);
    colNodes.sort((a, b) => {
      const pA = firstParent.get(a.id);
      const pB = firstParent.get(b.id);
      const yA = pA && state.graph.nodes.has(pA) ? state.graph.nodes.get(pA).y : a.order * 10;
      const yB = pB && state.graph.nodes.has(pB) ? state.graph.nodes.get(pB).y : b.order * 10;
      if (yA !== yB) return yA - yB;
      return a.order - b.order;
    });

    if (colNodes.length > maxRowCount) maxRowCount = colNodes.length;

    const totalH = (colNodes.length - 1) * LAYOUT.rowStep;
    const startY = LAYOUT.padY + Math.max(0, (maxRowCount - colNodes.length) * (LAYOUT.rowStep * 0.35));

    colNodes.forEach((node, idx) => {
      node.w = node.kind === 'drop' ? LAYOUT.dropW : LAYOUT.nodeW;
      node.h = node.kind === 'drop' ? LAYOUT.dropH : LAYOUT.nodeH;
      node.x = LAYOUT.padX + col * LAYOUT.colStep;
      node.y = startY + idx * LAYOUT.rowStep;
      if (totalH === 0 && col === 0) {
        node.y = LAYOUT.padY + 90;
      }
    });
  }

  let minX = Infinity;
  let minY = Infinity;
  let maxX = -Infinity;
  let maxY = -Infinity;
  for (const node of nodes) {
    minX = Math.min(minX, node.x);
    minY = Math.min(minY, node.y);
    maxX = Math.max(maxX, node.x + node.w);
    maxY = Math.max(maxY, node.y + node.h);
  }

  return { minX, minY, maxX, maxY };
}

function svgEl(tag, attrs = {}) {
  const node = document.createElementNS(SVG_NS, tag);
  for (const [k, v] of Object.entries(attrs)) {
    node.setAttribute(k, String(v));
  }
  return node;
}

function renderDag() {
  const { nodes, edges } = getVisibleNodesAndEdges();
  el.dagStatsText.textContent = `${nodes.length} 节点 · ${edges.length} 边`;

  if (nodes.length === 0) {
    el.dagEmpty.classList.remove('hidden');
    el.dagShocks.innerHTML = '';
    el.dagEdges.innerHTML = '';
    el.dagNodes.innerHTML = '';
    return;
  }

  el.dagEmpty.classList.add('hidden');
  const bounds = computeDagLayout(nodes, edges);

  // 1) Render Epoch Shockwave vertical dividers
  el.dagShocks.innerHTML = '';
  const shockTop = Math.max(8, bounds.minY - 34);
  const shockBottom = bounds.maxY + 42;
  for (const shock of state.graph.shocks) {
    const sx = LAYOUT.padX + shock.col * LAYOUT.colStep - 28;
    const gShock = svgEl('g');
    gShock.appendChild(
      svgEl('line', {
        x1: sx,
        y1: shockTop,
        x2: sx,
        y2: shockBottom,
        class: 'shock-line',
      })
    );
    const pillW = Math.min(250, Math.max(118, shock.label.length * 8.5 + 16));
    gShock.appendChild(
      svgEl('rect', {
        x: sx - pillW / 2,
        y: shockTop - 22,
        width: pillW,
        height: 20,
        rx: 10,
        class: 'shock-pill-bg',
      })
    );
    const txt = svgEl('text', {
      x: sx,
      y: shockTop - 9,
      'text-anchor': 'middle',
      class: 'shock-pill-text',
    });
    txt.textContent = shock.label;
    gShock.appendChild(txt);
    el.dagShocks.appendChild(gShock);
  }

  // 2) Render Edges with curved Beziers & collision-free mid-curve labels (t = 0.52 ~ 0.58)
  el.dagEdges.innerHTML = '';

  const outgoingGroups = new Map();
  for (const edge of edges) {
    const list = outgoingGroups.get(edge.from) || [];
    list.push(edge);
    outgoingGroups.set(edge.from, list);
  }
  for (const list of outgoingGroups.values()) {
    list.sort((a, b) => {
      const yA = state.graph.nodes.get(a.to)?.y ?? 0;
      const yB = state.graph.nodes.get(b.to)?.y ?? 0;
      return yA - yB;
    });
  }

  const placedLabelBoxes = [];

  for (const edge of edges) {
    const src = state.graph.nodes.get(edge.from);
    const dst = state.graph.nodes.get(edge.to);
    if (!src || !dst) continue;

    const x1 = src.x + src.w;
    const y1 = src.y + src.h / 2;
    const x2 = dst.x;
    const y2 = dst.y + dst.h / 2;

    let p0;
    let p1;
    let p2;
    let p3;
    let pathD;

    if (x2 >= x1) {
      const dx = Math.max(52, Math.abs(x2 - x1) * 0.46);
      p0 = { x: x1, y: y1 };
      p1 = { x: x1 + dx, y: y1 };
      p2 = { x: x2 - dx, y: y2 };
      p3 = { x: x2, y: y2 };
      pathD = `M ${p0.x} ${p0.y} C ${p1.x} ${p1.y}, ${p2.x} ${p2.y}, ${p3.x} ${p3.y}`;
    } else {
      p0 = { x: src.x + src.w / 2, y: src.y + src.h };
      p1 = { x: src.x + src.w / 2, y: y1 + 60 };
      p2 = { x: dst.x + dst.w / 2, y: y2 - 60 };
      p3 = { x: dst.x + dst.w / 2, y: dst.y };
      pathD = `M ${p0.x} ${p0.y} C ${p1.x} ${p1.y}, ${p2.x} ${p2.y}, ${p3.x} ${p3.y}`;
    }

    const isToolRunning =
      edge.kind === 'tool' &&
      ((dst.kind === 'tool' && dst.status === 'running') ||
        (src.kind === 'tool' && dst.status === 'running'));
    const isTargetRunning = dst.kind === 'thought' && dst.status === 'running';

    const classes = ['dag-edge', `edge-${edge.kind}`];
    if (isToolRunning || isTargetRunning) {
      classes.push('edge-flowing');
    }

    const markerMap = {
      spawn: 'url(#arrow-cyan)',
      fork: 'url(#arrow-purple)',
      tool: 'url(#arrow-amber)',
      dedup: 'url(#arrow-blue)',
      blocked: 'url(#arrow-red)',
      resonance: 'url(#arrow-purple)',
      impulse: 'url(#arrow-gold)',
      drop: 'url(#arrow-red)',
    };

    const gEdge = svgEl('g');
    gEdge.appendChild(
      svgEl('path', {
        d: pathD,
        class: classes.join(' '),
        'marker-end': markerMap[edge.kind] || 'url(#arrow-cyan)',
      })
    );

    if (edge.label) {
      const siblings = outgoingGroups.get(edge.from) || [edge];
      const sibIndex = Math.max(0, siblings.indexOf(edge));
      const sibCount = siblings.length;
      const t = sibCount > 1 ? 0.52 + ((sibIndex % 3) * 0.03) : 0.55;
      const pt = cubicBezierPoint(p0, p1, p2, p3, t);

      const lw = Math.max(42, edge.label.length * 6.5 + 14);
      const lh = 17;
      let mx = pt.x;
      let my = pt.y + (sibCount > 1 ? (sibIndex - (sibCount - 1) / 2) * 7 : -10);

      // Keep label strictly clear of source right border and destination left border.
      if (x2 >= x1) {
        const minCenterX = x1 + lw / 2 + 12;
        const maxCenterX = x2 - lw / 2 - 12;
        if (minCenterX <= maxCenterX) {
          mx = Math.min(maxCenterX, Math.max(minCenterX, mx));
        }
      }

      // Avoid vertical overlaps with already-placed sibling/nearby edge labels.
      for (let attempt = 0; attempt < 5; attempt += 1) {
        const collision = placedLabelBoxes.some(
          (box) => Math.abs(mx - box.mx) < (lw + box.lw) / 2 + 4 && Math.abs(my - box.my) < lh + 3
        );
        if (!collision) break;
        my += sibIndex % 2 === 0 ? -18 : 18;
      }

      placedLabelBoxes.push({ mx, my, lw, lh });

      gEdge.appendChild(
        svgEl('rect', {
          x: mx - lw / 2,
          y: my - lh / 2,
          width: lw,
          height: lh,
          rx: 5,
          class: 'edge-label-bg',
        })
      );
      const lbl = svgEl('text', {
        x: mx,
        y: my + 3,
        'text-anchor': 'middle',
        class: 'edge-label-text',
      });
      lbl.textContent = edge.label;
      gEdge.appendChild(lbl);
    }

    el.dagEdges.appendChild(gEdge);
  }

  // 3) Render Nodes
  el.dagNodes.innerHTML = '';
  for (const node of nodes) {
    el.dagNodes.appendChild(buildNodeSvg(node));
  }

  if (!state.camera.manual) {
    fitDagToViewport(bounds);
  } else {
    applyCameraTransform();
  }
}

function buildNodeSvg(node) {
  const classes = ['dag-node'];
  if (state.selectedNodeId === node.id) classes.push('selected');

  if (node.kind === 'thought') {
    if (node.status === 'evicted') {
      classes.push('thought-evicted');
    } else if (node.status === 'stopped' || node.wasStopped) {
      classes.push('thought-dead', 'thought-stopped');
    } else {
      classes.push(node.status === 'dead' ? 'thought-dead' : 'thought-running');
    }
    if (node.isResonance) classes.push('thought-resonance');
    if (node.hasError) classes.push('thought-error');
  } else if (node.kind === 'tool') {
    classes.push(
      node.status === 'running'
        ? 'tool-running'
        : node.status === 'stopped'
          ? 'tool-stopped'
          : 'tool-done'
    );
  } else if (node.kind === 'tool_blocked') {
    classes.push('tool-blocked');
  } else if (node.kind === 'impulse') {
    classes.push('impulse-node');
  } else if (node.kind === 'resonance_anchor') {
    classes.push('thought-resonance');
  } else if (node.kind === 'drop') {
    classes.push('drop-node');
  }

  const g = svgEl('g', {
    class: classes.join(' '),
    transform: `translate(${node.x}, ${node.y})`,
    'data-node-id': node.id,
  });

  // Pulse halo for active running fibers
  if (node.kind === 'thought' && node.status === 'running') {
    g.appendChild(
      svgEl('rect', {
        x: -3,
        y: -3,
        width: node.w + 6,
        height: node.h + 6,
        rx: 12,
        class: 'pulse-ring',
      })
    );
  }

  g.appendChild(
    svgEl('rect', {
      x: 0,
      y: 0,
      width: node.w,
      height: node.h,
      rx: node.kind === 'tool' ? 18 : 9,
      class: 'node-rect',
    })
  );

  // Drop stub compact rendering
  if (node.kind === 'drop') {
    const t1 = svgEl('text', { x: 10, y: 17, class: 'node-title' });
    t1.setAttribute('fill', '#fb7185');
    t1.textContent = node.label;
    g.appendChild(t1);

    const t2 = svgEl('text', { x: 10, y: 31, class: 'node-sub' });
    t2.textContent = node.subtitle;
    g.appendChild(t2);
  } else {
    // Primary title
    const title = svgEl('text', { x: 11, y: 20, class: 'node-title' });
    title.textContent =
      node.kind === 'thought' && node.isResonance ? `✦ ${node.label}` : node.label;
    g.appendChild(title);

    // Top-right badge (Epoch / Energy / Spinner)
    if (node.kind === 'thought') {
      const eBadge = state.isUnlimitedEnergy ? '∞' : (node.initialEnergy ?? node.energy ?? 0);
      const ep = node.observedEpoch ?? node.baseEpoch ?? node.epoch ?? 1;
      const metaText = `E=${eBadge} · E${ep}`;
      const meta = svgEl('text', {
        x: node.w - 10,
        y: 19,
        'text-anchor': 'end',
        class: 'node-meta',
      });
      meta.textContent = metaText;
      g.appendChild(meta);
    } else if (node.kind === 'tool' && node.status === 'running') {
      g.appendChild(
        svgEl('path', {
          d: `M ${node.w - 22} 15 A 6 6 0 1 1 ${node.w - 16} 21`,
          class: 'spinner-arc',
        })
      );
    } else if (node.kind === 'tool' && node.status === 'done') {
      const meta = svgEl('text', {
        x: node.w - 10,
        y: 19,
        'text-anchor': 'end',
        class: 'node-meta',
      });
      meta.setAttribute('fill', '#4ade80');
      meta.textContent = `${node.durationMs ?? 0}ms`;
      g.appendChild(meta);
    }

    // Subtitle
    const sub = svgEl('text', { x: 11, y: 37, class: 'node-sub' });
    sub.textContent = truncate(node.subtitle, 22);
    g.appendChild(sub);

    // Bottom status strip
    const foot = svgEl('text', { x: 11, y: 54, class: 'node-meta' });
    if (node.kind === 'thought') {
      if (node.status === 'evicted') {
        foot.setAttribute('fill', '#a78bfa');
        foot.textContent = `已过期跳过 (-${node.evictedLag ?? 2}E)`;
      } else if (node.wasKilled) {
        foot.setAttribute('fill', '#fda4af');
        foot.textContent = '已终止';
      } else if (node.status === 'stopped' || node.wasStopped) {
        foot.setAttribute('fill', '#fbbf24');
        foot.textContent = '已停止';
      } else if (node.hasError) {
        foot.setAttribute('fill', '#fb7185');
        foot.textContent = `执行错误 (${node.durationMs ?? 0}ms)`;
      } else if (node.status === 'dead') {
        foot.setAttribute('fill', '#94a3b8');
        foot.textContent = `已完成 (${node.durationMs ?? 0}ms)`;
      } else if (node.status === 'queued') {
        foot.setAttribute('fill', '#93c5fd');
        foot.textContent = '排队中';
      } else {
        foot.setAttribute('fill', node.isResonance ? '#d8b4fe' : '#22d3ee');
        foot.textContent = '运行中';
      }
    } else if (node.kind === 'tool') {
      if (node.status === 'stopped') {
        foot.setAttribute('fill', '#fbbf24');
        foot.textContent = `${node.effect} 已取消`;
      } else {
        foot.setAttribute('fill', node.status === 'running' ? '#fbbf24' : '#86efac');
        foot.textContent =
          node.status === 'running'
            ? `${node.effect} 执行中`
            : `${node.effect} 完成 (${node.boardEntryId ?? ''})`;
      }
    } else if (node.kind === 'tool_blocked') {
      foot.setAttribute('fill', '#fb7185');
      foot.textContent = node.reviewThoughtId
        ? `已拦截 → ${node.reviewThoughtId}`
        : `写拦截 (E${node.currentEpoch ?? ''})`;
    } else if (node.kind === 'impulse') {
      foot.setAttribute('fill', '#fde68a');
      foot.textContent = state.isUnlimitedEnergy
        ? '追加指令 (E=∞)'
        : `追加指令 (+E=${node.energy ?? 0})`;
    } else if (node.kind === 'resonance_anchor') {
      foot.setAttribute('fill', '#e9d5ff');
      foot.textContent = '条件满足触发';
    }
    g.appendChild(foot);

    // Corner badge for Single-Flight Dedup on Tool nodes
    if (node.kind === 'tool' && (node.dedupCount ?? 0) > 0) {
      const badgeW = 68;
      g.appendChild(
        svgEl('rect', {
          x: node.w - badgeW + 4,
          y: -11,
          width: badgeW,
          height: 17,
          class: 'node-badge-bg',
          fill: '#1d4ed8',
          stroke: '#60a5fa',
          'stroke-width': '1',
        })
      );
      const bt = svgEl('text', {
        x: node.w - badgeW / 2 + 4,
        y: 1,
        'text-anchor': 'middle',
        class: 'node-badge-text',
        fill: '#eff6ff',
      });
      bt.textContent = `合并 ×${node.dedupCount}`;
      g.appendChild(bt);
    }

    // Corner badge for Write-Blocked shield
    if (node.kind === 'tool_blocked') {
      const badgeW = 60;
      g.appendChild(
        svgEl('rect', {
          x: node.w - badgeW + 4,
          y: -11,
          width: badgeW,
          height: 17,
          class: 'node-badge-bg',
          fill: '#9f1239',
          stroke: '#fb7185',
          'stroke-width': '1',
        })
      );
      const bt = svgEl('text', {
        x: node.w - badgeW / 2 + 4,
        y: 1,
        'text-anchor': 'middle',
        class: 'node-badge-text',
        fill: '#fff1f2',
      });
      bt.textContent = '写拦截';
      g.appendChild(bt);
    }
  }

  return g;
}

// ==================== Camera Pan, Zoom & Fit ====================
function applyCameraTransform() {
  const { x, y, scale } = state.camera;
  el.dagWorld.setAttribute('transform', `translate(${x.toFixed(1)}, ${y.toFixed(1)}) scale(${scale.toFixed(3)})`);
  el.zoomLevelText.textContent = `${Math.round(scale * 100)}%`;
}

function fitDagToViewport(precomputedBounds) {
  const { nodes, edges } = getVisibleNodesAndEdges();
  if (nodes.length === 0) return;

  const bounds = precomputedBounds || computeDagLayout(nodes, edges);
  const rect = el.dagViewport.getBoundingClientRect();
  if (rect.width <= 0 || rect.height <= 0) return;

  const contentW = Math.max(200, bounds.maxX - bounds.minX + 80);
  const contentH = Math.max(160, bounds.maxY - bounds.minY + 90);
  const scale = Math.min(1.15, Math.max(0.42, Math.min(rect.width / contentW, rect.height / contentH)));

  state.camera.scale = scale;
  state.camera.x = (rect.width - contentW * scale) / 2 - (bounds.minX - 40) * scale;
  state.camera.y = (rect.height - contentH * scale) / 2 - (bounds.minY - 45) * scale;
  applyCameraTransform();
}

function setupCameraControls() {
  el.dagViewport.addEventListener('pointerdown', (ev) => {
    if (ev.button !== 0) return;
    const hitNode = ev.target instanceof Element ? ev.target.closest('[data-node-id]') : null;
    state.camera.pointerDownNodeId = hitNode ? hitNode.getAttribute('data-node-id') : null;
    state.camera.dragging = true;
    state.camera.dragMoved = false;
    state.camera.startX = ev.clientX;
    state.camera.startY = ev.clientY;
    state.camera.originX = state.camera.x;
    state.camera.originY = state.camera.y;
  });

  window.addEventListener('pointermove', (ev) => {
    if (!state.camera.dragging) return;
    const dx = ev.clientX - state.camera.startX;
    const dy = ev.clientY - state.camera.startY;
    if (Math.abs(dx) > 5 || Math.abs(dy) > 5) {
      state.camera.dragMoved = true;
      state.camera.manual = true;
    }
    if (state.camera.dragMoved) {
      state.camera.x = state.camera.originX + dx;
      state.camera.y = state.camera.originY + dy;
      applyCameraTransform();
    }
  });

  window.addEventListener('pointerup', () => {
    const clickedNodeId = !state.camera.dragMoved ? state.camera.pointerDownNodeId : null;
    state.camera.dragging = false;
    state.camera.pointerDownNodeId = null;
    if (clickedNodeId && state.graph.nodes.has(clickedNodeId)) {
      selectNode(clickedNodeId);
    }
  });

  el.dagViewport.addEventListener(
    'wheel',
    (ev) => {
      ev.preventDefault();
      state.camera.manual = true;
      const rect = el.dagViewport.getBoundingClientRect();
      const mx = ev.clientX - rect.left;
      const my = ev.clientY - rect.top;
      const factor = ev.deltaY < 0 ? 1.12 : 0.89;
      const nextScale = Math.min(2.2, Math.max(0.32, state.camera.scale * factor));
      const ratio = nextScale / state.camera.scale;

      state.camera.x = mx - (mx - state.camera.x) * ratio;
      state.camera.y = my - (my - state.camera.y) * ratio;
      state.camera.scale = nextScale;
      applyCameraTransform();
    },
    { passive: false }
  );

  el.btnZoomIn.addEventListener('click', () => {
    state.camera.manual = true;
    state.camera.scale = Math.min(2.2, state.camera.scale * 1.18);
    applyCameraTransform();
  });

  el.btnZoomOut.addEventListener('click', () => {
    state.camera.manual = true;
    state.camera.scale = Math.max(0.32, state.camera.scale * 0.84);
    applyCameraTransform();
  });

  el.btnFitView.addEventListener('click', () => {
    state.camera.manual = false;
    fitDagToViewport();
  });
}

// ==================== Node Inspector ====================
function selectNode(nodeId) {
  state.selectedNodeId = nodeId;
  renderInspector(nodeId);
  scheduleDagRender();
}

function renderInspector(nodeId) {
  const node = state.graph.nodes.get(nodeId);
  if (!node) return;

  el.nodeInspector.classList.remove('collapsed');
  el.inspectorBadge.textContent = node.kind.toUpperCase();
  el.inspectorTitle.textContent = `${node.label}${node.subtitle ? ` · ${node.subtitle}` : ''}`;

  const killTargetId = getKillTargetForNode(node);
  if (el.btnKillNode) {
    if (killTargetId) {
      el.btnKillNode.classList.remove('hidden');
      el.btnKillNode.setAttribute('data-kill-thought', killTargetId);
      el.btnKillNode.textContent = node.kind === 'tool' ? `取消接力 (${killTargetId})` : `终止 ${killTargetId}`;
    } else {
      el.btnKillNode.classList.add('hidden');
      el.btnKillNode.removeAttribute('data-kill-thought');
    }
  }

  let leftHtml = '';
  if (node.kind === 'thought') {
    const statusLabel = node.wasKilled
      ? '已终止'
      : node.status === 'stopped' || node.wasStopped
        ? '已停止'
        : node.status === 'dead'
          ? `已完成 (${node.durationMs ?? 0}ms)`
          : node.status === 'queued'
            ? '排队中'
            : '运行中';
    const energyFlow = state.isUnlimitedEnergy
      ? '不限'
      : node.status === 'dead'
        ? `输入 ${node.initialEnergy ?? 0} - 消耗 ${node.thinkCost ?? 10} = 剩余 ${node.remainingEnergy ?? 0} (已分配 ${node.allocatedEnergy ?? 0})`
        : `${node.energy ?? 0}`;
    leftHtml = `
      <div class="inspector-kv">
        <span>状态: <strong>${statusLabel}</strong></span>
        ${node.role ? `<span>角色: <strong>${escapeHtml(node.role)}</strong></span>` : ''}
        ${node.priority ? `<span>优先级: <strong>${escapeHtml(node.priority)}</strong></span>` : ''}
        <span>Epoch: <strong>E${node.observedEpoch ?? node.baseEpoch ?? 1}</strong></span>
        <span>父节点: <strong>${escapeHtml(node.parentId ?? 'root')}</strong></span>
      </div>
      <div class="inspector-kv">
        <span>能量: <strong>${escapeHtml(energyFlow)}</strong></span>
      </div>
      ${
        node.reasoningText
          ? `<details class="msg-reasoning"><summary data-inspector-reasoning-sum="${escapeHtml(node.id)}">思考过程 (${node.reasoningText.length} 字)</summary><div class="msg-reasoning-body" data-inspector-reasoning="${escapeHtml(node.id)}">${escapeHtml(node.reasoningText)}</div></details>`
          : ''
      }
      <div class="inspector-prompt">${escapeHtml(node.focusPrompt || '(空)')}</div>
    `;
  } else if (node.kind === 'tool' || node.kind === 'tool_blocked') {
    leftHtml = `
      <div class="inspector-kv">
        <span>工具: <strong>${escapeHtml(node.toolName)}</strong></span>
        <span>类型: <strong>${escapeHtml(node.effect ?? 'write')}</strong></span>
        ${node.dedupCount ? `<span>合并次数: <strong>×${node.dedupCount}</strong></span>` : ''}
        ${node.durationMs !== undefined ? `<span>耗时: <strong>${node.durationMs}ms</strong></span>` : ''}
      </div>
      <pre class="inspector-json">${escapeHtml(JSON.stringify(node.args ?? {}, null, 2))}</pre>
    `;
  } else {
    leftHtml = `
      <div class="inspector-kv">
        <span>Epoch: <strong>E${node.epoch ?? 1}</strong></span>
        ${node.energy !== undefined ? `<span>能量: <strong>${node.energy}</strong></span>` : ''}
      </div>
      <div class="inspector-prompt">${escapeHtml(node.fullText || node.target || node.subtitle || '')}</div>
    `;
  }

  const rawTraces = (node.traces || []).map((t) => ({
    elapsedMs: t.elapsedMs,
    type: t.type,
    epoch: t.epoch,
    summary: t.summary,
    data: t.data,
  }));

  el.inspectorBody.innerHTML = `
    <div class="inspector-block">${leftHtml}</div>
    <div class="inspector-block">
      <div class="inspector-kv"><span>关联事件 (${rawTraces.length})</span></div>
      <pre class="inspector-json">${escapeHtml(JSON.stringify(rawTraces, null, 2))}</pre>
    </div>
  `;
}

// ==================== Right Panel: Blackboard + Memory Surgery ====================
function computeDynamicSalience(entry, isSuperseded, halfLifeMs, now) {
  if (entry.type === 'root_intent') return 1.0;
  if (!isSuperseded && entry.type === 'user_impulse') return 1.0;
  if (!isSuperseded && entry.type === 'steering_summary') return Math.max(0.95, entry.salience ?? 0.98);
  if (!isSuperseded && entry.type === 'plan_anchor') return Math.max(0.96, entry.salience ?? 0.97);
  if (!isSuperseded && entry.type === 'pending_tool') return entry.salience ?? 0.9;

  const base = typeof entry.salience === 'number' ? entry.salience : 0.75;
  const elapsed = Math.max(0, now - (entry.timestamp ?? now));
  const decayed = base * Math.pow(0.5, elapsed / Math.max(1000, halfLifeMs));
  return Math.max(0.05, decayed);
}

function renderBlackboard() {
  const bb = state.snapshot?.blackboard;
  if (!bb) return;

  const showSuperseded = el.toggleSuperseded.checked;
  const supersededSet = new Set(bb.supersededIds || []);
  const allEntries = Array.isArray(bb.allEntries) && bb.allEntries.length > 0
    ? bb.allEntries
    : bb.activeEntries || [];
  const halfLifeMs = bb.halfLifeMs || 30_000;
  const now = Date.now();

  const activeCount = allEntries.filter((e) => !supersededSet.has(e.id)).length;
  const supersededCount = supersededSet.size;
  el.boardCountBadge.textContent = String(activeCount);
  el.boardStatsMeta.textContent = `有效 ${activeCount} · 已废止 ${supersededCount}`;

  const pinnedEntries = [];
  const workingEntries = [];

  for (const entry of allEntries) {
    const isSup = supersededSet.has(entry.id);
    if (!showSuperseded && isSup) continue;
    const isPinnedType =
      entry.type === 'root_intent' ||
      entry.type === 'user_impulse' ||
      entry.type === 'steering_summary' ||
      entry.type === 'plan_anchor';
    if (isPinnedType && !isSup) {
      pinnedEntries.push(entry);
    } else {
      workingEntries.push(entry);
    }
  }

  // Sort working entries newest first so fresh tool results & pending tools jump to top
  workingEntries.sort((a, b) => {
    const aPending = a.type === 'pending_tool' && !supersededSet.has(a.id) ? 1 : 0;
    const bPending = b.type === 'pending_tool' && !supersededSet.has(b.id) ? 1 : 0;
    if (bPending !== aPending) return bPending - aPending;
    return (b.timestamp ?? 0) - (a.timestamp ?? 0);
  });

  const buildCard = (entry) => {
    const isSup = supersededSet.has(entry.id);
    const effSal = computeDynamicSalience(entry, isSup, halfLifeMs, now);
    const salPct = Math.round(effSal * 100);

    const typeColorMap = {
      root_intent: 'cyan',
      user_impulse: 'amber',
      steering_summary: 'amber',
      plan_anchor: 'purple',
      pending_tool: 'amber',
      surface_log: 'cyan',
      system_error: 'red',
      tool_result: 'blue',
      fact: 'emerald',
      hypothesis: 'purple',
      decision: 'cyan',
      conclusion: 'emerald',
    };
    const pillColor = typeColorMap[entry.type] || 'blue';
    const tagsHtml = (entry.tags || [])
      .slice(0, 5)
      .map((t) => `<span class="bb-tag">#${escapeHtml(t)}</span>`)
      .join('');
    const canSupersede = !isSup && entry.type !== 'root_intent';

    const rawContent = String(entry.content ?? '');
    const lineCount = rawContent.split(/\r?\n/).length;
    const isLong = rawContent.length > 280 || lineCount > 6;
    const isExpanded = state.expandedBoardIds.has(entry.id);
    const expandBtnHtml = isLong
      ? `<button class="bb-expand-btn" type="button" data-expand-id="${escapeHtml(entry.id)}">${isExpanded ? '收起' : `展开全文 (${lineCount} 行 · ${rawContent.length} 字符)`}</button>`
      : '';

    return `
      <div
        class="bb-card type-${escapeHtml(entry.type)} ${isSup ? 'superseded' : ''}"
        data-bb-id="${escapeHtml(entry.id)}"
        data-bb-type="${escapeHtml(entry.type)}"
        data-bb-ts="${entry.timestamp ?? now}"
        data-bb-base-sal="${entry.salience ?? 0.75}"
        data-bb-sup="${isSup ? '1' : '0'}"
      >
        <div class="bb-top">
          <div class="bb-top-left">
            <span class="bb-id">${escapeHtml(entry.id)}</span>
            <span class="pill-tag ${pillColor}">${escapeHtml(entry.type)}</span>
            <span>E${entry.epoch}</span>
            ${isSup ? '<span class="pill-tag red">已废止</span>' : ''}
            ${entry.type === 'pending_tool' && !isSup ? '<span class="pill-tag amber">执行中</span>' : ''}
            ${entry.type === 'plan_anchor' && !isSup ? '<span class="pill-tag purple">计划</span>' : ''}
            ${entry.type === 'surface_log' && !isSup ? '<span class="pill-tag cyan">已输出</span>' : ''}
            ${entry.type === 'system_error' && !isSup ? '<span class="pill-tag red">错误</span>' : ''}
            ${Array.isArray(entry.assets) && entry.assets.length > 0 ? `<span class="pill-tag purple" title="多模态附件引用">附件 ×${entry.assets.length}</span>` : ''}
          </div>
          ${
            canSupersede
              ? `<button class="bb-supersede-btn" type="button" data-supersede-id="${escapeHtml(entry.id)}" title="标记为已废止">废止</button>`
              : ''
          }
        </div>
        <div class="bb-content ${isLong && !isExpanded ? 'clamped' : ''}">${escapeHtml(rawContent)}</div>
        ${expandBtnHtml}
        <div class="bb-footer">
          <div class="bb-tags">${tagsHtml}</div>
          <div class="salience-wrap" title="墙钟半衰期动态显著性 (halfLife=${Math.round(halfLifeMs / 1000)}s)">
            <div class="salience-track">
              <div class="salience-fill" style="width: ${salPct}%"></div>
            </div>
            <span class="salience-val">${salPct}%</span>
          </div>
        </div>
      </div>
    `;
  };

  el.boardPinned.innerHTML =
    pinnedEntries.length > 0
      ? pinnedEntries.map(buildCard).join('')
      : '<div class="mini-empty">暂无条目</div>';

  el.boardWorking.innerHTML =
    workingEntries.length > 0
      ? workingEntries.map(buildCard).join('')
      : '<div class="mini-empty">暂无条目</div>';
}

function renderWorkspaceDocs() {
  if (!el.docsScroll || !el.docsCountBadge) return;
  const rawDocs = Array.isArray(state.snapshot?.workspaceDocs) ? state.snapshot.workspaceDocs : [];
  const docs = [...rawDocs].sort((a, b) => (b.updatedAt ?? 0) - (a.updatedAt ?? 0));
  el.docsCountBadge.textContent = String(docs.length);

  if (docs.length === 0) {
    state.selectedDocPath = null;
    if (el.docsStatsMeta) el.docsStatsMeta.textContent = '0 个文件';
    if (el.docsTabs) {
      el.docsTabs.classList.add('hidden');
      el.docsTabs.innerHTML = '';
    }
    if (el.btnCopyDoc) el.btnCopyDoc.disabled = true;
    el.docsScroll.innerHTML =
      '<div class="mini-empty">暂无文件。开启「内置工具」后，调用 <code>write_workspace_doc</code> 写入的文档将显示在此处（上限 256 个文件）。</div>';
    return;
  }

  const totalChars = docs.reduce((sum, d) => sum + (Number(d.chars) || String(d.content ?? '').length), 0);
  if (el.docsStatsMeta) {
    el.docsStatsMeta.textContent = `${docs.length} 个文件 · ${totalChars.toLocaleString()} 字符`;
  }

  if (!state.selectedDocPath || !docs.some((d) => d.path === state.selectedDocPath)) {
    state.selectedDocPath = docs[0].path;
  }
  const activeDoc = docs.find((d) => d.path === state.selectedDocPath) || docs[0];
  if (el.btnCopyDoc) el.btnCopyDoc.disabled = !activeDoc;

  if (el.docsTabs) {
    el.docsTabs.classList.remove('hidden');
    el.docsTabs.innerHTML = docs
      .map((doc) => {
        const isCurrent = doc.path === activeDoc.path;
        return `<button class="doc-file-pill ${isCurrent ? 'active' : ''}" type="button" data-doc-path="${escapeHtml(doc.path)}" title="${escapeHtml(doc.title || doc.path)} (v${doc.version ?? 1} · ${doc.chars ?? 0} 字符)">
          <span>📄 ${escapeHtml(doc.path)}</span>
          <span class="pill-tag ${isCurrent ? 'emerald' : 'blue'}">v${doc.version ?? 1}</span>
        </button>`;
      })
      .join('');
  }

  const bodyHtml = renderMarkdown(activeDoc.content || '');
  el.docsScroll.innerHTML = `
    <article class="doc-viewer-card">
      <header class="doc-viewer-header">
        <span class="doc-viewer-path">📄 ${escapeHtml(activeDoc.path)}</span>
        <div class="doc-viewer-meta">
          <span class="pill-tag emerald">v${activeDoc.version ?? 1}</span>
          <span>${(activeDoc.chars ?? String(activeDoc.content ?? '').length).toLocaleString()} 字符</span>
          ${activeDoc.title && activeDoc.title !== activeDoc.path ? `<span>· ${escapeHtml(activeDoc.title)}</span>` : ''}
        </div>
      </header>
      <div class="msg-body md-body doc-viewer-body">${bodyHtml || '<span class="sub-meta">(空文档)</span>'}</div>
    </article>
  `;
}

function tickBlackboardSalienceBars() {
  const halfLifeMs = state.snapshot?.blackboard?.halfLifeMs || 30_000;
  const now = Date.now();
  const cards = document.querySelectorAll('.bb-card[data-bb-ts]');
  for (const card of cards) {
    const type = card.getAttribute('data-bb-type') || 'fact';
    const isSup = card.getAttribute('data-bb-sup') === '1';
    const ts = Number(card.getAttribute('data-bb-ts') || now);
    const baseSal = Number(card.getAttribute('data-bb-base-sal') || 0.75);
    const eff = computeDynamicSalience({ type, timestamp: ts, salience: baseSal }, isSup, halfLifeMs, now);
    const pct = Math.round(eff * 100);
    const fill = card.querySelector('.salience-fill');
    const val = card.querySelector('.salience-val');
    if (fill) fill.style.width = `${pct}%`;
    if (val) val.textContent = `${pct}%`;
  }
}

// ==================== Right Panel: Trace Stream ====================
function matchesTraceFilter(event, filterValue) {
  if (filterValue === 'ALL') return true;
  if (filterValue === 'THOUGHT') {
    return event.type.startsWith('THOUGHT_');
  }
  if (filterValue === 'TOOL') return event.type.startsWith('TOOL_');
  if (filterValue === 'BOARD') return event.type.startsWith('BOARD_');
  if (filterValue === 'EPOCH_RESONANCE') {
    return (
      event.type === 'EPOCH_BUMP' ||
      event.type === 'IMPULSE_DEDUP' ||
      event.type === 'RESONANCE_FIRE' ||
      event.type === 'THOUGHT_KILL' ||
      event.type === 'ENGINE_STOPPED'
    );
  }
  if (filterValue === 'SURFACE') return event.type.startsWith('SURFACE_');
  if (filterValue === 'ENERGY') {
    return event.type === 'ENERGY_DROP' || event.type === 'SESSION_BUDGET_CAPPED';
  }
  return true;
}

function buildTraceRowElement(event) {
  const row = document.createElement('div');
  row.className = `trace-row ev-${event.type}`;
  row.innerHTML = `
    <span class="trace-time">${formatMs(event.elapsedMs)}</span>
    <span class="trace-epoch">E${event.epoch}</span>
    <span class="trace-type" title="${escapeHtml(event.type)}">${escapeHtml(event.type)}</span>
    <span class="trace-summary">${escapeHtml(event.summary)}</span>
  `;
  row.addEventListener('click', () => {
    if (event.thoughtId && state.graph.nodes.has(event.thoughtId)) {
      selectNode(event.thoughtId);
    }
  });
  return row;
}

function appendTraceRow(event) {
  if (!matchesTraceFilter(event, el.traceFilterSelect.value)) return;
  el.traceList.appendChild(buildTraceRowElement(event));
  if (el.toggleTraceAutoscroll.checked) {
    el.traceList.scrollTop = el.traceList.scrollHeight;
  }
}

function rerenderTraceList() {
  const filter = el.traceFilterSelect.value;
  el.traceList.innerHTML = '';
  const frag = document.createDocumentFragment();
  for (const ev of state.traces) {
    if (matchesTraceFilter(ev, filter)) {
      frag.appendChild(buildTraceRowElement(ev));
    }
  }
  el.traceList.appendChild(frag);
  if (el.toggleTraceAutoscroll.checked) {
    el.traceList.scrollTop = el.traceList.scrollHeight;
  }
}

// ==================== Multimodal Attachment Dock & Actions ====================
function formatBytes(bytes) {
  const b = Number(bytes || 0);
  if (b < 1024) return `${b} B`;
  if (b < 1024 * 1024) return `${(b / 1024).toFixed(1)} KB`;
  return `${(b / (1024 * 1024)).toFixed(2)} MB`;
}

function renderPendingAttachments() {
  if (!el.chatAttachments) return;
  if (state.pendingAttachments.length === 0) {
    el.chatAttachments.classList.add('hidden');
    el.chatAttachments.innerHTML = '';
    return;
  }
  el.chatAttachments.classList.remove('hidden');
  el.chatAttachments.innerHTML = state.pendingAttachments
    .map(
      (att, idx) => `
        <div class="att-thumb" title="${escapeHtml(att.name)} (${formatBytes(att.size)})">
          <img src="${escapeHtml(att.dataUrl)}" alt="${escapeHtml(att.name)}" />
          <div class="att-meta">
            <span class="att-name">${escapeHtml(att.name)}</span>
            <span class="att-size">${formatBytes(att.size)}</span>
          </div>
          <button class="att-remove-btn" type="button" data-remove-att="${idx}" title="移除此图片">✕</button>
        </div>
      `
    )
    .join('');
}

function ingestImageFiles(fileList) {
  const files = Array.from(fileList || []).filter((f) => f && f.type && f.type.startsWith('image/'));
  if (files.length === 0) return;
  for (const file of files) {
    if (state.pendingAttachments.length >= 6) {
      showToast('单轮最多附带 6 张图片。', 2600);
      break;
    }
    if (file.size > 5 * 1024 * 1024) {
      showToast(`图片 ${file.name} 超过 5MB 上限，已跳过。`, 3200);
      continue;
    }
    const reader = new FileReader();
    reader.onload = () => {
      const dataUrl = typeof reader.result === 'string' ? reader.result : '';
      if (!dataUrl || state.pendingAttachments.length >= 6) return;
      state.pendingAttachments.push({
        name: file.name || `image_${state.pendingAttachments.length + 1}.png`,
        mimeType: file.type || 'image/png',
        size: file.size,
        dataUrl,
      });
      renderPendingAttachments();
    };
    reader.readAsDataURL(file);
  }
}

function consumePendingAttachments() {
  if (state.pendingAttachments.length === 0) return { parts: undefined, previews: null };
  const taken = state.pendingAttachments.splice(0, state.pendingAttachments.length);
  renderPendingAttachments();
  const parts = taken.map((att) => ({
    type: 'image_url',
    image_url: { url: att.dataUrl },
    label: att.name,
    mimeType: att.mimeType,
  }));
  return { parts, previews: taken };
}

function startNewSession(promptText) {
  const prompt = (promptText || '').trim();
  const { parts, previews } = consumePendingAttachments();
  if (!prompt && !parts) {
    showToast('请输入任务内容或添加图片。');
    return;
  }

  resetSessionVisuals();
  if (previews) state.sentMediaQueue.push(previews);
  state.hasStarted = true;
  state.isActive = true;
  updateSendButtonAppearance();

  const isUnlimited = state.mode === 'live' && state.liveBudget === 'unlimited';
  sendWs({
    type: 'start',
    prompt,
    ...(parts ? { parts } : {}),
    mode: state.mode,
    scenario: state.scenario,
    ...(state.mode === 'live'
      ? {
          protocol: state.liveProtocol,
          reasoningEffort: state.liveReasoningEffort || 'off',
          stream: state.liveStream,
          sandboxTools: state.liveSandboxTools,
        }
      : {}),
    unlimitedEnergy: isUnlimited,
    ...(isUnlimited
      ? {}
      : { energy: state.mode === 'live' && typeof state.liveBudget === 'number' ? state.liveBudget : 120 }),
    timeScale: state.timeScale,
  });
}

function stopCurrentSession() {
  if (!state.hasStarted || !state.isActive) return;
  if (sendWs({ type: 'stop', reason: 'studio_manual_stop' })) {
    if (el.btnStop) el.btnStop.disabled = true;
    showToast('已停止运行（黑板与工作区状态已保留）。', 2400);
  }
}

function sendImpulse(text) {
  const clean = (text || '').trim();
  if (!state.hasStarted) {
    startNewSession(clean);
    return;
  }
  const { parts, previews } = consumePendingAttachments();
  if (!clean && !parts) return;
  if (previews) state.sentMediaQueue.push(previews);
  const payload = {
    type: 'impulse',
    text: clean,
    ...(parts ? { parts } : {}),
  };
  // Each Live follow-up or mid-run impulse uses the selected per-turn depth budget.
  if (state.mode === 'live' && !state.isUnlimitedEnergy && typeof state.liveBudget === 'number' && state.liveBudget >= 20) {
    payload.energy = state.liveBudget;
  }
  sendWs(payload);
}

function applyModePresets(mode) {
  const preset = MODE_PRESETS[mode] || MODE_PRESETS.mock;
  const currentVal = el.chatInput.value.trim();
  const isKnownDefault =
    !currentVal ||
    currentVal === MODE_PRESETS.mock.defaultPrompt ||
    currentVal === MODE_PRESETS.live.defaultPrompt;
  if (isKnownDefault) {
    el.chatInput.value = preset.defaultPrompt;
  }

  el.capsuleButtons.forEach((btn, idx) => {
    const item = preset.capsules[idx];
    if (!item) return;
    btn.textContent = item.label;
    btn.setAttribute('data-impulse', item.impulse);
    btn.title = item.title;
  });
}

function bindUiEvents() {
  // Mode toggle
  const setLiveHudControlsVisible = (visible) => {
    const disp = visible ? 'inline-flex' : 'none';
    if (el.protocolWrap) el.protocolWrap.style.display = disp;
    if (el.reasoningWrap) el.reasoningWrap.style.display = disp;
    if (el.budgetWrap) el.budgetWrap.style.display = disp;
    if (el.streamWrap) el.streamWrap.style.display = disp;
    if (el.sandboxWrap) el.sandboxWrap.style.display = disp;
  };

  el.modeMockBtn.addEventListener('click', () => {
    state.mode = 'mock';
    el.modeMockBtn.classList.add('active');
    el.modeLiveBtn.classList.remove('active');
    el.scenarioWrap.style.display = 'inline-flex';
    el.timescaleWrap.style.display = 'inline-flex';
    setLiveHudControlsVisible(false);
    applyModePresets('mock');
  });

  el.modeLiveBtn.addEventListener('click', () => {
    if (!state.config.liveAvailable) {
      showToast(
        '服务端未配置 API Key（请参考 .env.example 配置 .env 后重启 npm run server），当前保留 Mock 模式。',
        4500
      );
      return;
    }
    state.mode = 'live';
    el.modeLiveBtn.classList.add('active');
    el.modeMockBtn.classList.remove('active');
    el.scenarioWrap.style.display = 'none';
    el.timescaleWrap.style.display = 'none';
    setLiveHudControlsVisible(true);
    applyModePresets('live');
    const budgetLabel = state.liveBudget === 'unlimited' ? '深度:不限' : `深度:${state.liveBudget}`;
    const effortLabel = ` · 思考:${state.liveReasoningEffort || 'off'}`;
    showToast(
      `已切换至 Live 模式（${state.liveProtocol} · ${state.config.defaultModel}${effortLabel} · ${budgetLabel}）`,
      2800
    );
  });

  el.protocolSelect?.addEventListener('change', () => {
    state.liveProtocol = el.protocolSelect.value || 'openai-chat';
    showToast(`Live 接口协议已设为 ${state.liveProtocol}（将在「新一轮」启动会话时生效）`, 2400);
  });

  el.reasoningSelect?.addEventListener('change', () => {
    const val = el.reasoningSelect.value || 'off';
    if (val === '__more__') {
      el.reasoningCustomInput?.classList.remove('hidden');
      if (state.customReasoningEffort && el.reasoningCustomInput) {
        el.reasoningCustomInput.value = state.customReasoningEffort;
        state.liveReasoningEffort = state.customReasoningEffort;
      } else {
        state.liveReasoningEffort = 'off';
      }
      el.reasoningCustomInput?.focus();
      showToast('请输入自定义思考档位或 Token 预算（如 minimal / ultra / 24576），将在「新一轮」生效', 2800);
      return;
    }
    el.reasoningCustomInput?.classList.add('hidden');
    state.liveReasoningEffort = val;
    showToast(`Live 推理思考档位已设为 ${val}（将在「新一轮」启动会话时生效）`, 2400);
  });

  const applyCustomReasoningInput = (notify = false) => {
    const raw = (el.reasoningCustomInput?.value || '').trim();
    if (!raw) {
      state.customReasoningEffort = '';
      state.liveReasoningEffort = 'off';
      if (notify) showToast('自定义思考档位为空，已回退为 off', 2200);
      return;
    }
    if (!/^[a-zA-Z0-9._-]{1,64}$/.test(raw)) {
      if (notify) showToast('自定义思考档位仅允许字母、数字、点、下划线与连字符（1~64 字符）', 2800);
      return;
    }
    state.customReasoningEffort = raw;
    state.liveReasoningEffort = raw;
    if (notify) showToast(`自定义推理思考档位已设为 ${raw}（直通透传，不做暗箱降级）`, 2400);
  };

  el.reasoningCustomInput?.addEventListener('input', () => applyCustomReasoningInput(false));
  el.reasoningCustomInput?.addEventListener('change', () => applyCustomReasoningInput(true));

  el.toggleStream?.addEventListener('change', () => {
    state.liveStream = Boolean(el.toggleStream.checked);
    showToast(`SSE 实时流式传输已${state.liveStream ? '开启' : '关闭'}（将在「新一轮」启动会话时生效）`, 2200);
  });

  el.toggleSandbox?.addEventListener('change', () => {
    state.liveSandboxTools = Boolean(el.toggleSandbox.checked);
    showToast(
      `内置工具已${state.liveSandboxTools ? '启用（内存工作区 + 网页摘要）' : '停用'}（新会话生效）`,
      2200
    );
  });

  el.budgetSelect?.addEventListener('change', () => {
    const raw = el.budgetSelect.value;
    if (raw === '__custom__') {
      el.budgetCustomInput?.classList.remove('hidden');
      const existing = Number(state.customBudget || (typeof state.liveBudget === 'number' ? state.liveBudget : 250));
      if (el.budgetCustomInput) {
        el.budgetCustomInput.value = String(Number.isFinite(existing) && existing >= 20 ? existing : 250);
        el.budgetCustomInput.focus();
      }
      showToast('请输入自定义单次深度预算（≥ 20），下次发送立即生效', 2400);
      return;
    }
    el.budgetCustomInput?.classList.add('hidden');
    if (raw === 'unlimited') {
      state.liveBudget = 'unlimited';
      showToast('深度预算已设为不限（新会话生效）', 2200);
      return;
    }
    const val = Number(raw);
    state.liveBudget = Number.isFinite(val) && val >= 20 ? val : 250;
    showToast(`单次深度预算已设为 ${state.liveBudget}（下次发送生效）`, 2200);
  });

  const applyCustomBudgetInput = (notify = false) => {
    const val = Math.floor(Number(el.budgetCustomInput?.value));
    if (!Number.isFinite(val) || val < 20) {
      if (notify) showToast('自定义深度预算需为 ≥ 20 的整数', 2400);
      return;
    }
    state.customBudget = String(val);
    state.liveBudget = val;
    if (notify) showToast(`单次深度预算已设为 ${val}（下次发送生效）`, 2200);
  };

  el.budgetCustomInput?.addEventListener('input', () => applyCustomBudgetInput(false));
  el.budgetCustomInput?.addEventListener('change', () => applyCustomBudgetInput(true));

  el.scenarioSelect.addEventListener('change', () => {
    state.scenario = el.scenarioSelect.value === 's1' ? 's1' : 's2';
  });

  el.timescaleSlider.addEventListener('input', () => {
    state.timeScale = Number(el.timescaleSlider.value);
    el.timescaleValue.textContent = `${state.timeScale.toFixed(1)}x`;
  });

  // Chat submit (NEVER disabled)
  el.chatForm.addEventListener('submit', (ev) => {
    ev.preventDefault();
    const text = el.chatInput.value.trim();
    if (!text && state.pendingAttachments.length === 0) return;
    if (!state.hasStarted) {
      startNewSession(text);
    } else {
      sendImpulse(text);
    }
    el.chatInput.value = '';
    el.chatInput.focus();
  });

  // Multimodal image attach / paste / drag-drop
  el.btnAttach?.addEventListener('click', () => {
    el.chatFileInput?.click();
  });

  el.chatFileInput?.addEventListener('change', () => {
    if (el.chatFileInput.files?.length) {
      ingestImageFiles(el.chatFileInput.files);
      el.chatFileInput.value = '';
    }
  });

  el.chatAttachments?.addEventListener('click', (ev) => {
    const target = ev.target;
    if (!(target instanceof HTMLElement)) return;
    const btn = target.closest('[data-remove-att]');
    if (!btn) return;
    const idx = Number(btn.getAttribute('data-remove-att'));
    if (Number.isInteger(idx) && idx >= 0 && idx < state.pendingAttachments.length) {
      state.pendingAttachments.splice(idx, 1);
      renderPendingAttachments();
    }
  });

  el.chatInput.addEventListener('paste', (ev) => {
    const items = Array.from(ev.clipboardData?.items || []);
    const imgFiles = items
      .filter((it) => it.kind === 'file' && it.type.startsWith('image/'))
      .map((it) => it.getAsFile())
      .filter(Boolean);
    if (imgFiles.length > 0) {
      ingestImageFiles(imgFiles);
    }
  });

  el.chatInput.addEventListener('dragover', (ev) => {
    ev.preventDefault();
    el.chatInput.classList.add('drag-over');
  });

  el.chatInput.addEventListener('dragleave', () => {
    el.chatInput.classList.remove('drag-over');
  });

  el.chatInput.addEventListener('drop', (ev) => {
    ev.preventDefault();
    el.chatInput.classList.remove('drag-over');
    if (ev.dataTransfer?.files?.length) {
      ingestImageFiles(ev.dataTransfer.files);
    }
  });

  el.chatInput.addEventListener('keydown', (ev) => {
    if (ev.key === 'Enter' && !ev.shiftKey) {
      ev.preventDefault();
      el.chatForm.requestSubmit();
    }
  });

  el.btnRestart.addEventListener('click', () => {
    const fallbackPrompt = (MODE_PRESETS[state.mode] || MODE_PRESETS.mock).defaultPrompt;
    const prompt = el.chatInput.value.trim() || fallbackPrompt;
    startNewSession(prompt);
    el.chatInput.value = '';
    el.chatInput.focus();
  });

  el.btnStop?.addEventListener('click', stopCurrentSession);

  // Quick impulse capsules
  for (const btn of el.capsuleButtons) {
    btn.addEventListener('click', () => {
      const text = btn.getAttribute('data-impulse') || '';
      if (!state.hasStarted) {
        const fallbackPrompt = (MODE_PRESETS[state.mode] || MODE_PRESETS.mock).defaultPrompt;
        startNewSession(fallbackPrompt);
        showToast('已启动会话，运行期间再次点击可追加约束。', 2600);
        return;
      }
      sendImpulse(text);
    });
  }

  // Toggles & Filters
  el.toggleGhostSurfaces.addEventListener('change', renderChatStream);
  el.toggleEnergyDrops.addEventListener('change', scheduleDagRender);
  el.toggleSuperseded.addEventListener('change', renderBlackboard);
  el.traceFilterSelect.addEventListener('change', rerenderTraceList);

  el.btnCloseInspector.addEventListener('click', () => {
    el.nodeInspector.classList.add('collapsed');
    el.btnKillNode?.classList.add('hidden');
    state.selectedNodeId = null;
    scheduleDagRender();
  });

  el.btnKillNode?.addEventListener('click', () => {
    const targetId = el.btnKillNode.getAttribute('data-kill-thought');
    if (targetId) killThoughtById(targetId);
  });

  el.thoughtRipples?.addEventListener('click', (ev) => {
    const target = ev.target;
    if (!(target instanceof HTMLElement)) return;
    const killBtn = target.closest('[data-kill-thought]');
    if (killBtn) {
      ev.stopPropagation();
      const tid = killBtn.getAttribute('data-kill-thought');
      if (tid) killThoughtById(tid);
      return;
    }
    const chip = target.closest('[data-select-node]');
    if (chip) {
      const nid = chip.getAttribute('data-select-node');
      if (nid && state.graph.nodes.has(nid)) selectNode(nid);
    }
  });

  el.chatStream?.addEventListener('click', (ev) => {
    const target = ev.target;
    if (!(target instanceof HTMLElement)) return;
    const killBtn = target.closest('[data-kill-thought]');
    if (killBtn) {
      ev.stopPropagation();
      const tid = killBtn.getAttribute('data-kill-thought');
      if (tid) killThoughtById(tid);
    }
  });

  // Right column tabs
  const activateTab = (tab) => {
    const isBoard = tab === 'board';
    const isDocs = tab === 'docs';
    const isTrace = tab === 'trace';
    el.tabBoard.classList.toggle('active', isBoard);
    el.tabDocs?.classList.toggle('active', isDocs);
    el.tabTrace.classList.toggle('active', isTrace);
    el.tabBoard.setAttribute('aria-selected', String(isBoard));
    el.tabDocs?.setAttribute('aria-selected', String(isDocs));
    el.tabTrace.setAttribute('aria-selected', String(isTrace));
    el.paneBoard.classList.toggle('active', isBoard);
    el.paneDocs?.classList.toggle('active', isDocs);
    el.paneTrace.classList.toggle('active', isTrace);
  };
  el.tabBoard.addEventListener('click', () => activateTab('board'));
  el.tabDocs?.addEventListener('click', () => activateTab('docs'));
  el.tabTrace.addEventListener('click', () => activateTab('trace'));

  el.docsTabs?.addEventListener('click', (ev) => {
    const target = ev.target;
    if (!(target instanceof HTMLElement)) return;
    const pill = target.closest('[data-doc-path]');
    if (!pill) return;
    const docPath = pill.getAttribute('data-doc-path');
    if (docPath) {
      state.selectedDocPath = docPath;
      renderWorkspaceDocs();
    }
  });

  el.btnCopyDoc?.addEventListener('click', async () => {
    const docs = Array.isArray(state.snapshot?.workspaceDocs) ? state.snapshot.workspaceDocs : [];
    const doc = docs.find((d) => d.path === state.selectedDocPath) || docs[0];
    if (!doc) return;
    try {
      await navigator.clipboard.writeText(String(doc.content ?? ''));
      showToast(`已复制 ${doc.path} (${doc.chars ?? 0} 字符)`, 2200);
    } catch {
      showToast('复制失败，请手动复制文本。', 2400);
    }
  });

  // Event delegation for Blackboard Memory Surgery (`× 废止`) & Long Content Expand/Collapse
  el.boardScroll.addEventListener('click', (ev) => {
    const target = ev.target;
    if (!(target instanceof HTMLElement)) return;

    const expandBtn = target.closest('.bb-expand-btn');
    if (expandBtn) {
      const id = expandBtn.getAttribute('data-expand-id');
      if (!id) return;
      if (state.expandedBoardIds.has(id)) {
        state.expandedBoardIds.delete(id);
      } else {
        state.expandedBoardIds.add(id);
      }
      renderBlackboard();
      return;
    }

    const btn = target.closest('.bb-supersede-btn');
    if (!btn) return;
    const entryId = btn.getAttribute('data-supersede-id');
    if (!entryId) return;
    sendWs({
      type: 'supersede_entry',
      entryId,
      reason: 'manual_supersede',
    });
  });

  el.btnExportSession?.addEventListener('click', async () => {
    try {
      const res = await fetch('/api/session/export');
      if (!res.ok) {
        let msg = res.statusText || '导出失败';
        try {
          const err = await res.json();
          if (err?.error) msg = err.error;
        } catch {
          // Non-JSON error body.
        }
        showToast(`导出失败：${msg}`, 3200);
        return;
      }
      const blob = await res.blob();
      const cd = res.headers.get('content-disposition') || '';
      const match = cd.match(/filename="?([^";]+)"?/i);
      const filename = match?.[1] || `flux-mind-session-${Date.now()}.zip`;
      const url = URL.createObjectURL(blob);
      const a = document.createElement('a');
      a.href = url;
      a.download = filename;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      showToast(`已导出 ${filename}`, 2400);
    } catch (err) {
      showToast(`导出失败：${err instanceof Error ? err.message : String(err)}`, 3200);
    }
  });

  el.btnImportSession?.addEventListener('click', () => {
    if (!el.sessionFileInput) return;
    el.sessionFileInput.value = '';
    el.sessionFileInput.click();
  });

  el.sessionFileInput?.addEventListener('change', async () => {
    const file = el.sessionFileInput?.files?.[0];
    if (!file) return;
    try {
      const isJson = file.name.toLowerCase().endsWith('.json') || file.type === 'application/json';
      const body = isJson ? await file.text() : await file.arrayBuffer();
      const res = await fetch('/api/session/import', {
        method: 'POST',
        headers: { 'Content-Type': isJson ? 'application/json' : 'application/zip' },
        body,
      });
      const data = await res.json().catch(() => ({}));
      if (!res.ok || !data?.ok) {
        showToast(`导入失败：${data?.error || res.statusText || '无效归档'}`, 3800);
        return;
      }
      if (data.mode === 'live' && state.config.liveAvailable) {
        state.mode = 'live';
        el.modeLiveBtn.classList.add('active');
        el.modeMockBtn.classList.remove('active');
        el.scenarioWrap.style.display = 'none';
        el.timescaleWrap.style.display = 'none';
        setLiveHudControlsVisible(true);
      } else if (data.mode === 'mock') {
        state.mode = 'mock';
        el.modeMockBtn.classList.add('active');
        el.modeLiveBtn.classList.remove('active');
        el.scenarioWrap.style.display = 'inline-flex';
        el.timescaleWrap.style.display = 'inline-flex';
        setLiveHudControlsVisible(false);
      }
      state.pendingImportReset = true;
      sendWs({ type: 'snapshot' });
      const c = data.counts || {};
      const fmtTag = data.format === 'allmind-session-archive' ? 'ALLMIND 归档' : '会话归档';
      showToast(
        `已导入${fmtTag}（${c.traces ?? 0} 事件 · ${c.entries ?? 0} 黑板 · ${c.docs ?? 0} 文档）`,
        3200
      );
    } catch (err) {
      state.pendingImportReset = false;
      showToast(`导入失败：${err instanceof Error ? err.message : String(err)}`, 3800);
    }
  });

  setupCameraControls();
}

// ==================== Boot ====================
bindUiEvents();
void loadServerConfig();
connectWebSocket();
setInterval(tickBlackboardSalienceBars, 500);
