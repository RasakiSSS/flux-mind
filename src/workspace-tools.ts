import fs from 'node:fs';
import path from 'node:path';
import { ToolRegistry } from './tools.js';

const IGNORED_DIRS = new Set(['node_modules', '.git', 'dist', '.next', '.cache', '.turbo']);
const BINARY_EXTENSIONS = new Set([
  '.png',
  '.jpg',
  '.jpeg',
  '.gif',
  '.webp',
  '.ico',
  '.pdf',
  '.zip',
  '.tar',
  '.gz',
  '.exe',
  '.dll',
  '.so',
  '.dylib',
  '.woff',
  '.woff2',
  '.ttf',
  '.mp4',
  '.mp3',
]);

const MAX_READ_LINES = 120;
const MAX_LIST_ITEMS = 120;
const MAX_SEARCH_MATCHES = 30;
const MAX_READ_FILE_BYTES = 2 * 1024 * 1024;
const MAX_SEARCH_FILE_BYTES = 512 * 1024;

function normalizePathForCompare(p: string): string {
  const resolved = path.resolve(p);
  return process.platform === 'win32' ? resolved.toLowerCase() : resolved;
}

function isInsideRoot(rootAbs: string, candidateAbs: string): boolean {
  const normRoot = normalizePathForCompare(rootAbs);
  const normTarget = normalizePathForCompare(candidateAbs);
  const prefix = normRoot.endsWith(path.sep) ? normRoot : `${normRoot}${path.sep}`;
  return normTarget === normRoot || normTarget.startsWith(prefix);
}

function toPosixRelative(rootAbs: string, targetAbs: string): string {
  const rel = path.relative(rootAbs, targetAbs);
  return rel ? rel.split(path.sep).join('/') : '.';
}

function findNearestExistingAncestor(targetPath: string): string {
  let cursor = targetPath;
  while (!fs.existsSync(cursor)) {
    const parent = path.dirname(cursor);
    if (parent === cursor) break;
    cursor = parent;
  }
  return cursor;
}

/**
 * Resolves a user-supplied path strictly within `rootDir`, preventing traversal and symlink escape.
 */
export function resolveSandboxPath(rootDir: string, userPath: string): string {
  if (typeof userPath !== 'string' || userPath.includes('\0')) {
    throw new Error('[SANDBOX_DENIED] Invalid path argument.');
  }

  const trimmed = userPath.trim() || '.';
  const rootReal = fs.realpathSync(path.resolve(rootDir));
  const resolved = path.resolve(rootReal, trimmed);

  if (!isInsideRoot(rootReal, resolved)) {
    throw new Error(`[SANDBOX_DENIED] Path "${userPath}" escapes workspace sandbox.`);
  }

  // Symlink escape guard on existing target or nearest existing ancestor.
  const existing = fs.existsSync(resolved) ? resolved : findNearestExistingAncestor(resolved);
  const existingReal = fs.realpathSync(existing);
  if (!isInsideRoot(rootReal, existingReal)) {
    throw new Error(`[SANDBOX_DENIED] Symlink target for "${userPath}" escapes workspace sandbox.`);
  }

  return resolved;
}

export interface WorkspaceToolsOptions {
  rootDir?: string;
}

export function createWorkspaceTools(options: WorkspaceToolsOptions = {}): ToolRegistry {
  const rootDir = path.resolve(options.rootDir ?? process.cwd());
  const registry = new ToolRegistry();

  // 1) ws_list_files (read)
  registry.register({
    name: 'ws_list_files',
    description:
      '列出工作区沙箱内的目录与文件列表（自动忽略 node_modules 与 .git，支持 dir 与 maxDepth 限制）',
    effect: 'read',
    parametersSchema: {
      type: 'object',
      properties: {
        dir: { type: 'string', description: '相对工作区的目录路径，默认 "."' },
        maxDepth: { type: 'number', description: '最大遍历深度（1~5，默认 3）' },
      },
    },
    async execute(args) {
      const dirArg = typeof args.dir === 'string' && args.dir.trim() ? args.dir.trim() : '.';
      const rawDepth = Number(args.maxDepth);
      const maxDepth = Number.isFinite(rawDepth)
        ? Math.min(5, Math.max(1, Math.floor(rawDepth)))
        : 3;

      const targetDir = resolveSandboxPath(rootDir, dirArg);
      const stat = fs.statSync(targetDir);
      if (!stat.isDirectory()) {
        throw new Error(`"${dirArg}" is not a directory.`);
      }

      const rootReal = fs.realpathSync(rootDir);
      const items: string[] = [];
      let truncated = false;

      const walk = (dirPath: string, depth: number): void => {
        if (depth > maxDepth || truncated) return;
        const entries = fs.readdirSync(dirPath, { withFileTypes: true });
        entries.sort((a, b) => {
          if (a.isDirectory() !== b.isDirectory()) return a.isDirectory() ? -1 : 1;
          return a.name.localeCompare(b.name);
        });

        for (const entry of entries) {
          if (IGNORED_DIRS.has(entry.name)) continue;
          const full = path.join(dirPath, entry.name);
          if (!isInsideRoot(rootReal, full)) continue;

          const rel = toPosixRelative(rootReal, full);
          if (items.length >= MAX_LIST_ITEMS) {
            truncated = true;
            return;
          }
          items.push(entry.isDirectory() ? `${rel}/` : rel);

          if (entry.isDirectory() && depth < maxDepth) {
            walk(full, depth + 1);
          }
        }
      };

      walk(targetDir, 1);

      const header = `[ws_list_files dir="${toPosixRelative(rootReal, targetDir)}" depth<=${maxDepth} count=${items.length}${truncated ? ' truncated=true' : ''}]`;
      return items.length > 0 ? `${header}\n${items.join('\n')}` : `${header}\n(empty)`;
    },
  });

  // 2) ws_read_file (read)
  registry.register({
    name: 'ws_read_file',
    description:
      '按行号范围读取工作区沙箱内文件内容（单次最多返回 120 行，防止撑爆上下文）',
    effect: 'read',
    parametersSchema: {
      type: 'object',
      properties: {
        path: { type: 'string', description: '相对工作区的文件路径，例如 src/engine.ts' },
        startLine: { type: 'number', description: '起始行号（从 1 开始，默认 1）' },
        endLine: { type: 'number', description: '结束行号（单次最多返回 120 行）' },
      },
      required: ['path'],
    },
    async execute(args) {
      const fileArg = typeof args.path === 'string' ? args.path.trim() : '';
      if (!fileArg) {
        throw new Error('Missing required parameter "path".');
      }

      const targetFile = resolveSandboxPath(rootDir, fileArg);
      if (!fs.existsSync(targetFile)) {
        throw new Error(`File not found: "${fileArg}"`);
      }

      const stat = fs.statSync(targetFile);
      if (!stat.isFile()) {
        throw new Error(`"${fileArg}" is not a regular file.`);
      }
      if (stat.size > MAX_READ_FILE_BYTES) {
        throw new Error(`File "${fileArg}" exceeds size limit (${MAX_READ_FILE_BYTES} bytes).`);
      }

      const ext = path.extname(targetFile).toLowerCase();
      if (BINARY_EXTENSIONS.has(ext)) {
        throw new Error(`Refusing to read binary file "${fileArg}".`);
      }

      const raw = fs.readFileSync(targetFile, 'utf8');
      const lines = raw.split(/\r?\n/);
      const totalLines = lines.length;

      const rawStart = Number(args.startLine);
      const startLine = Number.isFinite(rawStart) && rawStart >= 1 ? Math.floor(rawStart) : 1;
      const rawEnd = Number(args.endLine);
      const requestedEnd =
        Number.isFinite(rawEnd) && rawEnd >= startLine
          ? Math.floor(rawEnd)
          : startLine + MAX_READ_LINES - 1;
      const effectiveEnd = Math.min(totalLines, startLine + MAX_READ_LINES - 1, requestedEnd);

      const rootReal = fs.realpathSync(rootDir);
      const rel = toPosixRelative(rootReal, targetFile);
      const sliceLines: string[] = [];
      for (let ln = startLine; ln <= effectiveEnd; ln += 1) {
        sliceLines.push(`${ln}: ${lines[ln - 1] ?? ''}`);
      }

      const clippedNote =
        requestedEnd > startLine + MAX_READ_LINES - 1
          ? ` (capped to ${MAX_READ_LINES} lines)`
          : '';
      return `[ws_read_file path="${rel}" lines=${startLine}-${effectiveEnd}/${totalLines}${clippedNote}]\n${sliceLines.join('\n')}`;
    },
  });

  // 3) ws_search_text (read)
  registry.register({
    name: 'ws_search_text',
    description:
      '在工作区源码中按关键词或正则表达式搜索匹配行（自动忽略 node_modules 与 .git，最多返回 30 条）',
    effect: 'read',
    parametersSchema: {
      type: 'object',
      properties: {
        query: { type: 'string', description: '搜索关键词或正则表达式' },
        dir: { type: 'string', description: '限定搜索子目录，默认 "."' },
        isRegex: { type: 'boolean', description: '是否作为正则匹配，默认 false' },
      },
      required: ['query'],
    },
    async execute(args) {
      const query = typeof args.query === 'string' ? args.query.trim() : '';
      if (!query) {
        throw new Error('Missing required parameter "query".');
      }
      const dirArg = typeof args.dir === 'string' && args.dir.trim() ? args.dir.trim() : '.';
      const isRegex = args.isRegex === true;
      const targetDir = resolveSandboxPath(rootDir, dirArg);
      const rootReal = fs.realpathSync(rootDir);

      let regex: RegExp | null = null;
      if (isRegex) {
        try {
          regex = new RegExp(query, 'i');
        } catch {
          regex = null;
        }
      }
      const lowerQuery = query.toLowerCase();

      const matches: string[] = [];
      let truncated = false;

      const scanFile = (filePath: string): void => {
        if (truncated) return;
        const baseName = path.basename(filePath);
        if (baseName === 'package-lock.json' || baseName.endsWith('.jsonl')) return;
        const ext = path.extname(filePath).toLowerCase();
        if (BINARY_EXTENSIONS.has(ext)) return;

        const stat = fs.statSync(filePath);
        if (!stat.isFile() || stat.size > MAX_SEARCH_FILE_BYTES) return;

        const text = fs.readFileSync(filePath, 'utf8');
        const lines = text.split(/\r?\n/);
        const rel = toPosixRelative(rootReal, filePath);

        for (let i = 0; i < lines.length; i += 1) {
          const line = lines[i] ?? '';
          const matched = regex ? regex.test(line) : line.toLowerCase().includes(lowerQuery);
          if (matched) {
            if (matches.length >= MAX_SEARCH_MATCHES) {
              truncated = true;
              return;
            }
            const snippet = line.trim().slice(0, 140);
            matches.push(`${rel}:${i + 1}: ${snippet}`);
          }
        }
      };

      const walk = (dirPath: string): void => {
        if (truncated) return;
        const stat = fs.statSync(dirPath);
        if (stat.isFile()) {
          scanFile(dirPath);
          return;
        }
        const entries = fs.readdirSync(dirPath, { withFileTypes: true });
        entries.sort((a, b) => a.name.localeCompare(b.name));
        for (const entry of entries) {
          if (IGNORED_DIRS.has(entry.name)) continue;
          const full = path.join(dirPath, entry.name);
          if (!isInsideRoot(rootReal, full)) continue;
          if (entry.isDirectory()) {
            walk(full);
          } else if (entry.isFile()) {
            scanFile(full);
          }
          if (truncated) return;
        }
      };

      walk(targetDir);

      const header = `[ws_search_text query="${query}" dir="${toPosixRelative(rootReal, targetDir)}" matches=${matches.length}${truncated ? ' truncated=true' : ''}]`;
      return matches.length > 0 ? `${header}\n${matches.join('\n')}` : `${header}\n(no matches)`;
    },
  });

  // 4) ws_write_report (write — strictly restricted to reports/*.md, guarded by Epoch stale-write guardrail!)
  registry.register({
    name: 'ws_write_report',
    description:
      '【写操作】将分析结论写入 reports/ 目录下的指定 Markdown 文件（仅允许 reports/*.md，受过时 Epoch 写护栏保护）',
    effect: 'write',
    parametersSchema: {
      type: 'object',
      properties: {
        filename: { type: 'string', description: '报告文件名，例如 analysis.md 或 reports/analysis.md' },
        content: { type: 'string', description: 'Markdown 报告正文内容' },
      },
      required: ['filename', 'content'],
    },
    async execute(args) {
      const rawName = typeof args.filename === 'string' ? args.filename.trim() : '';
      const content = typeof args.content === 'string' ? args.content : '';
      if (!rawName) {
        throw new Error('Missing required parameter "filename".');
      }
      if (!content.trim()) {
        throw new Error('Report "content" must not be empty.');
      }
      if (rawName.includes('\0') || rawName.includes('..') || path.isAbsolute(rawName)) {
        throw new Error(`[SANDBOX_DENIED] Invalid report filename "${rawName}".`);
      }

      const normalized = rawName.replace(/\\/g, '/').replace(/^reports\//i, '');
      if (!normalized.toLowerCase().endsWith('.md')) {
        throw new Error(`[SANDBOX_DENIED] Report filename must end with ".md": "${rawName}".`);
      }

      const rootReal = fs.realpathSync(rootDir);
      const reportsDir = path.resolve(rootReal, 'reports');
      const targetFile = path.resolve(reportsDir, normalized);

      if (!isInsideRoot(reportsDir, targetFile)) {
        throw new Error(`[SANDBOX_DENIED] Report path "${rawName}" escapes reports/ directory.`);
      }

      fs.mkdirSync(path.dirname(targetFile), { recursive: true });
      fs.writeFileSync(targetFile, content, 'utf8');
      const rel = toPosixRelative(rootReal, targetFile);
      return `[WRITE_APPLIED] Markdown report saved to ${rel} (${Buffer.byteLength(content, 'utf8')} bytes).`;
    },
  });

  return registry;
}
