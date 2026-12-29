import { deflateRawSync, inflateRawSync } from 'node:zlib';
import type {
  BlackboardEntry, SessionArchiveData, SessionArchiveMeta, SurfaceOutput, TraceEvent, WorkspaceDocInfo,
} from './types.js';

const crcTable = Uint32Array.from({ length: 256 }, (_, value) => {
  for (let i = 0; i < 8; i++) value = (value >>> 1) ^ (value & 1 ? 0xedb88320 : 0);
  return value;
});

function crc32(data: Buffer): number {
  let crc = 0xffffffff;
  for (const byte of data) crc = crcTable[(crc ^ byte) & 255]! ^ (crc >>> 8);
  return (crc ^ 0xffffffff) >>> 0;
}

function safeName(name: string): void {
  if (!name || /^[a-z]:|^\//i.test(name) || /[\\\0]/.test(name) || name.split('/').includes('..')) {
    throw new Error('Unsafe ZIP path: ' + name);
  }
}

export function createZipBuffer(entries: Array<{ name: string; data: Buffer | string }>): Buffer {
  const files: Buffer[] = [], directory: Buffer[] = [];
  const seen = new Set<string>();
  let offset = 0, size = 0;
  for (const entry of entries) {
    safeName(entry.name);
    if (seen.has(entry.name)) throw new Error('Duplicate ZIP path: ' + entry.name);
    seen.add(entry.name);
    const name = Buffer.from(entry.name);
    const data = typeof entry.data === 'string' ? Buffer.from(entry.data) : entry.data;
    const compressed = deflateRawSync(data);
    const local = Buffer.alloc(30);
    local.writeUInt32LE(0x04034b50);
    local.writeUInt16LE(20, 4);
    local.writeUInt16LE(0x0800, 6);
    local.writeUInt16LE(8, 8);
    local.writeUInt16LE(33, 12); // DOS date 1980-01-01
    local.writeUInt32LE(crc32(data), 14);
    local.writeUInt32LE(compressed.length, 18);
    local.writeUInt32LE(data.length, 22);
    local.writeUInt16LE(name.length, 26);
    const central = Buffer.alloc(46);
    central.writeUInt32LE(0x02014b50);
    central.writeUInt16LE(20, 4);
    local.copy(central, 6, 4);
    central.writeUInt32LE(offset, 42);
    files.push(local, name, compressed);
    directory.push(central, name);
    offset += local.length + name.length + compressed.length;
    size += central.length + name.length;
  }
  const end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50);
  end.writeUInt16LE(entries.length, 8);
  end.writeUInt16LE(entries.length, 10);
  end.writeUInt32LE(size, 12);
  end.writeUInt32LE(offset, 16);
  return Buffer.concat([...files, ...directory, end]);
}

export function readZipBuffer(input: Buffer | Uint8Array,
  { maxEntries = 512, maxTotalBytes = 32 * 1024 * 1024 }: { maxEntries?: number; maxTotalBytes?: number } = {},
): Map<string, Buffer> {
  const zip = Buffer.isBuffer(input) ? input : Buffer.from(input);
  const u16 = (p: number) => zip.readUInt16LE(p);
  const u32 = (p: number) => zip.readUInt32LE(p);
  let end = zip.length - 22;
  for (; end >= Math.max(0, zip.length - 65557); end--) {
    if (u32(end) === 0x06054b50 && end + 22 + u16(end + 20) === zip.length) break;
  }
  if (end < Math.max(0, zip.length - 65557)) throw new Error('Invalid ZIP: missing end record');
  const count = u16(end + 10), start = u32(end + 16);
  if (u32(end + 4) || u16(end + 8) !== count || start + u32(end + 12) !== end) {
    throw new Error('Invalid ZIP directory');
  }
  if (count > maxEntries) throw new Error('ZIP entry limit exceeded');
  const result = new Map<string, Buffer>();
  let p = start, total = 0;
  for (let i = 0; i < count; i++) {
    if (p + 46 > end || u32(p) !== 0x02014b50) throw new Error('Invalid ZIP central header');
    const flags = u16(p + 8), method = u16(p + 10), crc = u32(p + 16);
    const packed = u32(p + 20), size = u32(p + 24), local = u32(p + 42);
    const rawName = zip.subarray(p + 46, p + 46 + u16(p + 28));
    const name = rawName.toString();
    safeName(name);
    if (result.has(name)) throw new Error('Duplicate ZIP path: ' + name);
    if (flags & 1 || (method !== 0 && method !== 8)) throw new Error('Unsupported ZIP encryption or compression');
    total += size;
    if (total > maxTotalBytes) throw new Error('ZIP uncompressed size limit exceeded');
    p += 46 + rawName.length + u16(p + 30) + u16(p + 32);
    if (p > end || local + 30 > start || u32(local) !== 0x04034b50 ||
        u16(local + 6) !== flags || u16(local + 8) !== method ||
        !zip.subarray(local + 30, local + 30 + u16(local + 26)).equals(rawName)) {
      throw new Error('Invalid ZIP local header');
    }
    const offset = local + 30 + u16(local + 26) + u16(local + 28);
    if (offset + packed > start) throw new Error('Invalid ZIP data bounds');
    const bytes = zip.subarray(offset, offset + packed);
    let data: Buffer;
    try {
      data = method === 0 ? bytes : inflateRawSync(bytes, { maxOutputLength: Math.max(1, size) });
    } catch {
      throw new Error('Invalid ZIP deflate data or size limit exceeded: ' + name);
    }
    if (data.length !== size || crc32(data) !== crc) throw new Error('Invalid ZIP size or CRC: ' + name);
    result.set(name, data);
  }
  if (p !== end) throw new Error('Invalid ZIP directory size');
  return result;
}

function suffix(id: unknown): number {
  return Number(/(\d+)$/.exec(String(id))?.[1] ?? 0);
}

export function sessionCounters(a: SessionArchiveData): NonNullable<SessionArchiveData['counters']> {
  let { thoughtSeq = 0, dispatchSeq = 0, assetSeq = 0,
    monotonicSeq = a.blackboard.entries.length + a.traces.length } = a.counters ?? {};
  function scan(id: unknown) {
    if (typeof id !== 'string') return;
    if (/^T\d+$/.test(id)) thoughtSeq = Math.max(thoughtSeq, suffix(id));
    if (/^D\d+$/.test(id)) dispatchSeq = Math.max(dispatchSeq, suffix(id));
    if (/^asset_\d+$/.test(id)) assetSeq = Math.max(assetSeq, suffix(id));
  }
  for (const event of a.traces) {
    scan(event.thoughtId);
    scan(event.parentId);
    for (const [key, value] of Object.entries(event.data ?? {})) {
      if (/id$/i.test(key)) scan(value);
      if (key === 'assets' && Array.isArray(value)) for (const asset of value) scan(asset?.id);
    }
  }
  for (const entry of a.blackboard.entries) {
    scan(entry.createdBy);
    entry.assets?.forEach(asset => scan(asset.id));
  }
  for (const output of a.surfaces.passed) {
    scan(output.thoughtId);
    output.assets?.forEach(asset => scan(asset.id));
  }
  for (const n of [thoughtSeq, dispatchSeq, assetSeq, monotonicSeq]) {
    if (!Number.isSafeInteger(n) || n < 0 || n >= Number.MAX_SAFE_INTEGER) throw new Error('Invalid session counter');
  }
  return { thoughtSeq, dispatchSeq, assetSeq, monotonicSeq };
}

const fluxFormat = 'flux-mind-session-archive';
const allmindFormat = 'allmind-session-archive';

function jsonl(rows: unknown[]): string {
  return rows.map(row => JSON.stringify(row) + '\n').join('');
}

function isUser(entry: BlackboardEntry): boolean {
  return entry.type === 'root_intent' || entry.type === 'user_impulse';
}

export function encodeSessionArchiveZip(a: SessionArchiveData): Buffer {
  const { session, exportedAt, blackboard, traces, energyLedger, surfaces } = a;
  const files: Array<{ name: string; data: string }> = [];
  const groups = new Map<string, TraceEvent[]>();
  for (const event of traces) {
    const id = event.type === 'THOUGHT_SPAWN' ? event.data?.childId ?? event.thoughtId : event.thoughtId;
    if (typeof id !== 'string' || !id) continue;
    if (!groups.has(id)) groups.set(id, []);
    groups.get(id)!.push(event);
  }
  const nodes = Array.from(groups, ([id, events], i) => {
    const file = 'nodes/' + String(i + 1).padStart(2, '0') + '-' + id.replace(/[^\w.-]/g, '_').slice(0, 120) + '.jsonl';
    const first = events[0]!, last = events.at(-1)!;
    const spawn = events.find(e => e.type === 'THOUGHT_SPAWN');
    const start = events.find(e => e.type === 'THOUGHT_START');
    const d = { ...spawn?.data, ...start?.data };
    const meta = {
      id, file, parentId: d.parentId ?? first.parentId ?? null, role: d.role ?? null,
      priority: d.priority ?? 'normal', provider: d.provider ?? null, constraints: d.constraints ?? {},
      relayDepth: d.relayDepth ?? 0, baseEpoch: d.baseEpoch ?? first.epoch, latestEpoch: last.epoch,
      status: events.some(e => e.type === 'THOUGHT_KILL') ? 'stopped' :
        events.some(e => e.type === 'THOUGHT_DIE') ? 'dead' : start ? 'running' : 'queued',
      energy: d.energy ?? d.allocatedEnergy ?? first.energy ?? 0, focusPrompt: d.focusPrompt ?? spawn?.summary ?? '',
    };
    files.push({ name: file, data: jsonl([{ type: 'node_meta', ...meta }, ...events]) });
    return meta;
  });
  const workspace = a.workspaceDocs.map(({ content, ...doc }) => {
    safeName(doc.path);
    const file = 'workspace/' + doc.path;
    files.push({ name: file, data: content });
    return { ...doc, file };
  });
  const manifest = { format: fluxFormat, formatVersion: 1, exportedAt, session, energyLedger,
    counters: sessionCounters(a), topology: { nodes }, workspace };
  const timeline = [
    ...blackboard.entries.filter(isUser).map(e => ({ type: 'user', timestamp: e.timestamp, epoch: e.epoch,
      entryId: e.id, entryType: e.type, content: e.content, assets: e.assets })),
    ...surfaces.passed.map((output, index) => ({ type: 'surface', timestamp: output.timestamp, index, output })),
    ...surfaces.blocked.map((record, index) => ({ type: 'surface_blocked', timestamp: record.timestamp, index, record })),
    ...(a.disallowedSurfaces ?? []).map((record, index) => ({ type: 'surface_blocked', timestamp: record.timestamp,
      index, record, disallowed: true })),
  ].sort((l, r) => l.timestamp - r.timestamp);
  const superseded = new Set(blackboard.supersededIds);
  return createZipBuffer([
    { name: 'manifest.json', data: JSON.stringify(manifest, null, 2) },
    { name: 'main.jsonl', data: jsonl([{ type: 'session_header', session, surfaceSeq: surfaces.seq }, ...timeline]) },
    { name: 'blackboard.jsonl', data: jsonl([
      { type: 'blackboard_state', state: blackboard },
      ...traces.filter(e => e.type.startsWith('BOARD_')).map(event => ({ type: 'board_event', event })),
      ...blackboard.entries.map(entry => ({ type: 'board_entry', entry, superseded: superseded.has(entry.id) })),
    ]) },
    { name: 'traces.jsonl', data: jsonl(traces) }, ...files,
  ]);
}

// Foreign archives may use flat rows or wrap the payload under its record name.
type Row = Record<string, any>;

function parseRow(text: string, file: string): Row {
  try {
    const value = JSON.parse(text);
    if (value && typeof value === 'object' && !Array.isArray(value)) return value;
  } catch { /* Include the archive location instead of raw user content. */ }
  throw new Error('Invalid JSON in ' + file);
}

function rows(files: Map<string, Buffer>, file: string): Row[] {
  const bytes = files.get(file);
  if (!bytes) throw new Error('Missing archive file: ' + file);
  const result: Row[] = [];
  for (const [i, line] of bytes.toString().split('\n').entries()) {
    if (line.trim()) result.push(parseRow(line, file + ':' + (i + 1)));
  }
  return result;
}

export function validateSessionFormat(a: { format?: unknown; formatVersion?: unknown }): void {
  if (a?.format !== fluxFormat && a?.format !== allmindFormat) throw new Error('Unsupported session archive format');
  if (a.formatVersion !== 1) throw new Error('Unsupported session archive version');
}

function readWorkspace(files: Map<string, Buffer>, index: Row, updatedAt: number): WorkspaceDocInfo[] {
  const docs: Row[] = Array.isArray(index) ? index : index?.docs ?? index?.documents ?? index?.files ?? [];
  const byFile = new Map(docs.map(doc => [doc.file ?? 'workspace/' + doc.path, doc]));
  for (const name of files.keys()) {
    if (name.startsWith('workspace/') && !name.endsWith('/') && !byFile.has(name)) byFile.set(name, {});
  }
  return Array.from(byFile, ([file, doc]) => {
    const path = doc.path ?? file.slice('workspace/'.length);
    safeName(path);
    const bytes = files.get(file);
    if (!file.startsWith('workspace/') || !bytes) throw new Error('Invalid workspace file: ' + file);
    const content = bytes.toString();
    return { path, content, chars: content.length, title: doc.title ?? path, version: doc.version ?? 1,
      updatedAt: doc.updatedAt ?? updatedAt, ...(doc.updatedBy !== undefined && { updatedBy: doc.updatedBy }) };
  });
}

export function decodeSessionArchiveZip(input: Buffer | Uint8Array): SessionArchiveData {
  const files = readZipBuffer(input);
  const manifest = files.get('manifest.json');
  if (!manifest) throw new Error('Missing manifest.json');
  const m = parseRow(manifest.toString(), 'manifest.json');
  validateSessionFormat(m);
  const foreign = m.format === allmindFormat;
  const main = rows(files, 'main.jsonl');
  const board = rows(files, 'blackboard.jsonl');
  const header = main.find(r => r.type === 'session_header');
  const meta: Partial<SessionArchiveMeta> = m.session ?? header?.session ?? {};
  const createdAt = meta.createdAt ?? (Date.parse(m.exportedAt) || Date.now());
  const session: SessionArchiveMeta = {
    id: 'session_' + createdAt, title: 'Untitled', createdAt, updatedAt: createdAt, epoch: 1, rootIntentId: null, ...meta,
  };
  const a: SessionArchiveData = {
    format: m.format, formatVersion: 1, exportedAt: m.exportedAt ?? new Date(createdAt).toISOString(), session,
    energyLedger: Object.assign({ unlimitedEnergy: false, cThink: 10, eMin: 10, maxSessionEnergy: null,
      remainingSessionBudget: null, totalEnergyInjected: 0, resonanceEnergyPool: 120, resonanceEnergyUsed: 0 }, m.energyLedger),
    workspaceDocs: readWorkspace(files, m.workspace, session.updatedAt),
    counters: m.counters, traces: [], disallowedSurfaces: [],
    surfaces: { seq: header?.surfaceSeq ?? 0, passed: [], blocked: [] },
    blackboard: { version: 1, epoch: Math.max(1, session.epoch), seq: 0, entries: [], supersededIds: [] },
  };
  if (foreign) {
    restoreAllmind(a, files, m, main, board);
  } else {
    a.blackboard = board.find(r => r.type === 'blackboard_state')?.state;
    if (!Array.isArray(a.blackboard?.entries)) throw new Error('Missing blackboard state');
    a.traces = rows(files, 'traces.jsonl') as TraceEvent[];
    for (const row of main.sort((l, r) => (l.index ?? 0) - (r.index ?? 0))) {
      if (row.type === 'surface') a.surfaces.passed.push(row.output ?? row.surface ?? row);
      if (row.type === 'surface_blocked') {
        (row.disallowed ? a.disallowedSurfaces! : a.surfaces.blocked).push(row.record ?? row);
      }
    }
  }
  for (const output of a.surfaces.passed) a.surfaces.seq = Math.max(a.surfaces.seq, suffix(output.id));
  a.counters = sessionCounters(a);
  return a;
}

function restoreAllmind(a: SessionArchiveData, files: Map<string, Buffer>, manifest: Row, main: Row[], board: Row[]) {
  const { blackboard: state, session, traces, surfaces } = a;
  const superseded = new Set<string>(manifest.blackboard?.supersededIds ?? manifest.supersededIds ?? []);
  const ids = new Set<string>();
  const users = new Set<string>();
  const time = (r: Row) => r.timestamp ?? r.ts ?? r.createdAt ?? r.startedAt ?? session.createdAt;
  function addEntry(e: Row, row: Row) {
    const id = e.id ?? e.entryId ?? 'bb_' + (state.seq + 1);
    const type = e.entryType ?? e.kind ?? e.type;
    const entry: BlackboardEntry = {
      ...e, id, type, epoch: e.epoch ?? 1, content: e.content ?? e.text ?? '', tags: e.tags ?? [],
      salience: e.salience ?? 1, createdBy: e.createdBy ?? 'user', timestamp: time(e),
    };
    state.seq = Math.max(state.seq, suffix(id), e.seq ?? 0, row.seq ?? 0);
    state.epoch = Math.max(state.epoch, entry.epoch);
    if (row.superseded || row.isSuperseded || e.superseded || e.isSuperseded || e.supersededBy) superseded.add(id);
    for (const prev of entry.supersedes ?? []) superseded.add(prev);
    if (ids.has(id)) return;
    ids.add(id);
    state.entries.push(entry);
    if (isUser(entry)) users.add(JSON.stringify([entry.epoch, entry.content]));
  }
  for (const row of board) {
    for (const id of row.supersededIds ?? []) superseded.add(id);
    if (row.type === 'board_entry') addEntry(row.entry ?? row.data ?? row, row);
    if (row.type === 'board_event' && row.event?.type === 'BOARD_SUPERSEDE' && row.event.data?.entryId) {
      superseded.add(row.event.data.entryId);
    }
  }
  const boardUsers = state.entries.filter(isUser);
  let userIndex = 0;
  for (const row of main) {
    if (row.type !== 'user') continue;
    userIndex++;
    const text = row.content ?? row.text ?? row.message ?? row.userText;
    const epoch = row.epoch ?? userIndex;
    if (!text || ids.has(row.entryId) || users.has(JSON.stringify([epoch, text]))) continue;
    const prompt = text.trim();
    if (prompt && boardUsers.some(entry =>
      (entry.epoch === epoch || Math.abs(entry.timestamp - time(row)) <= 2000) &&
      entry.content.trim().startsWith(prompt))) continue;
    addEntry({ id: row.entryId, type: row.entryType ?? (users.size ? 'user_impulse' : 'root_intent'),
      epoch, content: text, timestamp: time(row), assets: row.assets }, row);
  }
  state.supersededIds = [...superseded];
  state.seq = Math.max(state.seq, state.entries.length, manifest.blackboard?.seq ?? 0);
  state.epoch = Math.max(state.epoch, manifest.blackboard?.epoch ?? 1);
  if (!Number.isSafeInteger(state.seq) || state.seq >= Number.MAX_SAFE_INTEGER) throw new Error('Invalid board sequence');
  function emit(type: TraceEvent['type'], timestamp: number, epoch: number, summary: string,
    data: Row, thoughtId?: string, parentId?: string | null, energy?: number) {
    traces.push({ type, timestamp, elapsedMs: Math.max(0, timestamp - session.createdAt), epoch, summary,
      data, thoughtId, parentId, energy });
    state.epoch = Math.max(state.epoch, epoch);
  }
  for (const entry of state.entries.filter(isUser)) {
    const { id, type, content, epoch, timestamp, assets } = entry;
    if (type === 'root_intent') {
      session.rootIntentId ??= id;
      if (!manifest.session?.title) session.title = content.slice(0, 80);
      emit('BOARD_WRITE', timestamp, epoch, 'root_intent ' + id + ': "' + content + '"',
        { entryType: type, entryId: id, entryEpoch: epoch, assets });
    } else {
      emit('EPOCH_BUMP', timestamp, epoch, content, { previousEpoch: epoch - 1, newEpoch: epoch,
        userText: content, impulseEntryId: id, assets });
    }
  }

  const surfaceIds = new Set<string>();
  const nodeMessages = new Set<string>();
  function addSurface(row: Row, nodeId?: string, baseEpoch = 1) {
    const s = row.output ?? row.surface ?? row.data ?? row;
    const message = typeof s === 'string' ? s : s.message ?? s.content ?? s.text ?? row.message;
    const id = s.surfaceId ?? s.id ?? row.surfaceId;
    const thoughtId = s.thoughtId ?? row.thoughtId ?? nodeId ?? 'engine';
    const epoch = s.epoch ?? row.epoch ?? baseEpoch;
    if (!message || (id && surfaceIds.has(id))) return;
    if (nodeId) nodeMessages.add(message.trim());
    else if (nodeMessages.has(message.trim())) return;
    const timestamp = s.timestamp ?? time(row);
    const output: SurfaceOutput = {
      ...(typeof s === 'object' ? s : {}), id: id ?? 'surf_' + (surfaces.passed.length + 1),
      thoughtId, epoch, baseEpoch: s.baseEpoch ?? baseEpoch,
      timestamp, message, confidence: s.confidence ?? 1, tags: s.tags ?? [],
      urgency: s.urgency ?? 'final', supersedesPrevious: s.supersedesPrevious ?? false,
    };
    surfaceIds.add(output.id);
    surfaces.passed.push(output);
    emit('SURFACE_PASS', timestamp, epoch, message, { ...output, surfaceId: output.id }, thoughtId);
  }

  let dispatchSeq = 0;
  const nodes: Row[] = manifest.topology?.nodes ?? [];
  const index = new Map(nodes.map(node => [node.file, node]));
  const nodeFiles: { records: Row[]; meta: Row; id: string; energy: number }[] = [];
  const relayTargetByOrigin = new Map<string, { relayThoughtId: string; relayEnergy: number }>();
  for (const file of files.keys()) {
    if (!/^nodes\/[^/]+\.jsonl$/.test(file)) continue;
    const records = rows(files, file);
    const header = records.find(r => r.type === 'node_meta') ?? {};
    const meta = { ...index.get(file), ...header, ...(header.node ?? header.meta ?? header.data) };
    const id = meta.id ?? meta.thoughtId ?? meta.nodeId ?? file.replace(/^nodes\/\d+-|\.jsonl$/g, '');
    const energy = meta.energy ?? meta.initialEnergy ?? 0;
    nodeFiles.push({ records, meta, id, energy });
    if (meta.relayFromThoughtId) {
      relayTargetByOrigin.set(meta.relayFromThoughtId, { relayThoughtId: id, relayEnergy: energy });
    }
  }
  for (const { records, meta, id, energy } of nodeFiles) {
    const parent = meta.parentId ?? null, base = meta.baseEpoch ?? meta.epoch ?? 1;
    const focus = meta.focusPrompt ?? meta.focus ?? id;
    const step = records.find(r => r.type === 'step');
    const start = meta.startedAt ?? meta.createdAt ?? meta.timestamp ?? time(step ?? {});
    const data = { ...meta, id, parentId: parent, focusPrompt: focus, baseEpoch: base, energy };
    emit('THOUGHT_SPAWN', meta.spawnedAt ?? start, base, focus,
      { ...data, childId: id, allocatedEnergy: energy }, id, parent, energy);
    const steps = records.filter(r => r.type === 'step');
    if (!steps.length) steps.push({});
    for (const detail of steps) {
      emit('THOUGHT_START', detail.timestamp ?? detail.startedAt ?? start, detail.epoch ?? detail.observedEpoch ?? base,
        focus, { ...data, ...detail, provider: detail.provider ?? meta.provider }, id, parent, energy);
    }
    let last = start;
    for (const row of records) {
      const epoch = row.epoch ?? row.observedEpoch ?? base;
      last = Math.max(last, time(row));
      if (row.type === 'surface') addSurface(row, id, epoch);
      if (row.type !== 'tool') continue;
      const tool = { ...row, ...(typeof row.tool === 'object' ? row.tool : row.data) };
      if (tool.relayThoughtId == null) Object.assign(tool, relayTargetByOrigin.get(id));
      const name = tool.toolName ?? tool.name ?? tool.tool ?? 'tool';
      const dispatchId = tool.dispatchId ?? 'D' + (dispatchSeq + 1);
      dispatchSeq = Math.max(dispatchSeq, suffix(dispatchId));
      const args = tool.args ?? tool.arguments ?? {};
      const info = { ...tool, toolName: name, args, dispatchId, originThoughtId: id };
      const sent = tool.dispatchedAt ?? tool.startedAt ?? tool.timestamp ?? tool.ts ?? start;
      const done = tool.completedAt ?? tool.finishedAt ?? tool.endedAt ?? sent + (tool.durationMs ?? 0);
      last = Math.max(last, done);
      emit('TOOL_DISPATCH', sent, epoch, name, info, id, parent);
      emit('TOOL_DONE', done, epoch, name, { ...info, ok: tool.ok ?? !tool.error,
        output: tool.output ?? tool.result, durationMs: done - sent }, id, parent);
    }
    emit('THOUGHT_DIE', Math.max(last, meta.endedAt ?? 0), meta.latestEpoch ?? base, meta.status ?? 'dead',
      { initialEnergy: energy, remainingEnergy: meta.remainingEnergy ?? 0 }, id, parent, energy);
  }
  for (const row of main) {
    if (row.type === 'surface') addSurface(row);
    if (row.type === 'surface_blocked') surfaces.blocked.push(row.record ?? row);
  }
  session.epoch = state.epoch;
  traces.sort((l, r) => l.timestamp - r.timestamp);
  surfaces.passed.sort((l, r) => l.timestamp - r.timestamp);
}
