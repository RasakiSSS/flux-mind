# flux-mind

[![Version](https://img.shields.io/badge/version-3.0.0-0969da?style=flat-square)](./package.json) ![Node.js](https://img.shields.io/badge/node-%3E%3D20-339933?style=flat-square&logo=nodedotjs&logoColor=white) ![TypeScript](https://img.shields.io/badge/TypeScript-5.7_%C2%B7_ESM-3178c6?style=flat-square&logo=typescript&logoColor=white) ![Runtime Deps](https://img.shields.io/badge/deps-ws_only-0e8a16?style=flat-square) ![Protocols](https://img.shields.io/badge/protocols-OpenAI_%C2%B7_Anthropic_%C2%B7_Gemini-7c3aed?style=flat-square) ![Tests](https://img.shields.io/badge/tests-252%2F252_passing-2da44e?style=flat-square) [![License: MITNC-1.0](https://img.shields.io/badge/license-MIT_%2B_NO_CLAUDE-d97706?style=flat-square)](./LICENSE) [![declauded](https://raw.githubusercontent.com/delip/declauded/main/declauded.svg)](https://github.com/delip/declauded)

**简体中文** | [English](./README.en.md)

> 基于单步无状态节点、异步工具接力与共享黑板的 TypeScript / Node.js Agent 运行时微内核（v3.0.0）。

`flux-mind` 不内置宿主文件系统或特定业务工具，外部工具由上层应用通过 `ToolRegistry` 注入，并提供零前端构建依赖的 **Flux-Mind Studio** 调试控制台。

---

## 1. 核心架构

`flux-mind v3.0` 移除了传统主从 Agent 的长生命周期多轮阻塞循环与 `fork / join` 等待栅栏，将所有推理单元统一为地位对等的**单步节点（Thought）**：

1. **无主从单步节点（Single-Step Peer Nodes）**
   - 每个节点仅执行 1 次无状态模型调用（`[system, user] -> [assistant]`），完成后立即释放并发槽位与本地上下文；不存在主代理与子代理的权限区分，所有节点均可读写计划锚点（`plan_anchor`）、派生后续节点（`spawn`）、调用外部工具或输出回复（`surface`）。
   - 内核仅内置 3 个系统调用：`write_board`、`spawn`、`surface`。
   - 支持节点级物理能力约束（`ThoughtConstraints`：`allowSurface`、`allowedTools`、`maxSliceEntries`、`maxTokens` 单调收窄与运行时越权拦截）、同 `Epoch` 显式并行派生（`engine.spawnThought`），以及按节点异构模型路由（`resolveProvider(packet)`，可将原子查证与收敛拍板分别路由给不同模型与思考档位）。
2. **异步工具接力（Tool-as-Relay）**
   - 外部工具以原生 `tool_calls` 暴露（自动附加可选参数 `onResultFocus`，执行前由内核剥离）。
   - 节点发起工具调用后立即退出并释放并发槽位，I/O 期间不占用活跃节点槽位；`ToolRunner`（内置只读单飞去重与短时缓存）完成该批工具并将 `tool_result` 写入黑板后，自动创建携带该结果的后继节点继续执行。
   - 所有节点共享完全一致的 `system + tools` 前缀，可直接复用各厂商 API 的 Prefix KV Cache，并避免多轮工具链回放时的 `thinking` 签名兼容性问题。
3. **黑板分层上下文（Tiered Blackboard Slice）**
   - 直系接力节点通过 `pinnedEntryIds` 读取完整无损的 `tool_result` 与多模态分片。
   - 非置顶的历史长 `tool_result` 在常规黑板切片中自动截断摘要（默认上限 `1600` 字符），并按指数半衰期衰减排序，保证长链路执行时的单次上下文体积恒定。
4. **单次深度预算与优先级调度（Priority Queue & Energy Conservation）**
   - 能量在内核层作为去中心化算力代币，同时决定**队列调度优先级**与**分支探索深度**；调度队列按 `energy` 降序、同能量按新 `epoch` 优先出队，使核心主线与用户插话天然压倒低优旧支线。
   - 每次推理扣除 `cThink`（默认 `10`），余额 $E_{\text{rem}} = E_{\text{in}} - C_{\text{think}}$ 由内核自动守恒切分：单路续接 100% 继承余额；多路并发时模型只需传粗粒度 `priority`（`high | normal | low`，权重 `4:2:1`，默认 `normal`），无需心算具体数字；低于 `eMin`（默认 `10`）的分支自动剪枝。
   - 预算默认归属**单次提问/追问深度档位**（内置 `DEPTH_BUDGETS`：`quick: 30` / `standard: 100` / `deep: 250` / `long: 400`），默认不设整场会话硬上限；需要全局封顶时可显式配置可选风控参数 `maxSessionEnergy`，亦支持 `unlimitedEnergy: true`（由 `maxRelayDepth` 限深）。
5. **运行中追加指令（Epoch 并发控制）与输出过滤（`SurfaceGate`）**
   - 运行期间输入新指令会递增全局 `epoch`、向黑板写入高权重 `user_impulse` 并启动新节点，无需中止在途任务。旧 `epoch` 节点的客观事实写入照常保留，派生的后继节点自动同步至最新 `epoch`；旧 `epoch` 的 `effect: "write"` 外部写工具会被拦截（`TOOL_BLOCKED_STALE_WRITE`）并转交新 `epoch` 节点重审，过期 `surface` 直接拦截（`stale_epoch`）。
   - `SurfaceGate` 在单节点运行时 0ms 直接输出；存在并发节点时启用 `300ms` 合并窗口过滤近似重复输出（`debounced_merged`）。
   - 支持 `engine.killThought(id)` 在运行中单独终止指定排队/运行节点或取消在途工具接力，不影响其余并发分支。
6. **多协议流式适配、多模态引用与会话归档导入导出**
   - 基于 Node.js 原生 `fetch` + `ReadableStream` 支持 `openai-chat`、`openai-responses`、`anthropic`、`gemini` 四种协议，统一支持 `reasoningEffort`（默认 `off`，支持 `low | medium | high | xhigh | max` 及自定义值）、`engine.onStream` 增量流式事件与 `ContentPart[] / AssetRef` 多模态输入。
   - 内置零依赖 PKZIP 会话归档（`engine.exportSession()` / `importSession()`、`encodeSessionArchiveZip()` / `decodeSessionArchiveZip()`，导出 `manifest.json`、`main.jsonl`、`blackboard.jsonl`、`traces.jsonl`、`nodes/*.jsonl` 与 `workspace/*`），导入后自动恢复黑板、执行图、工作区与计数器并支持无缝续聊；同时兼容导入 `allmind-session-archive` `.zip` 归档在 Studio 中回放排障。

---

## 2. 执行流程

```mermaid
flowchart TD
    User["User Input / Mid-run Update / killThought(id) / stop()"] -->|"epoch++"| BB["Blackboard: plan_anchor · half-life · tiered tool_result"]
    User -->|"allocate energy + enqueue"| Sched

    BB -->|"onWrite -> ResonanceRule"| Sched
    Sched["FluxEngine Scheduler: E_rem = E_in - C_think"] -->|"1-step stateless call"| Node["Thought Node (1 step -> release slot)"]

    Node -->|"write_board"| BB
    Node -->|"spawn"| Sched
    Node -->|"external tool_calls"| Tool["ToolRunner: Single-Flight · Stale-Write Guard"]
    Node -->|"surface"| Gate["SurfaceGate: Epoch Check · 300ms Merge · Window Dedup"]

    Tool -->|"tool_result + enqueue relay node"| Sched
    Gate -->|"SURFACE_PASS"| Out["Stream / Studio DevTools / Host Application"]
```

---

## 3. 快速开始

环境要求：Node.js >= 20（唯一运行时依赖为 `ws`）。

```bash
npm install
npm run server
```

访问 `http://localhost:3210/`：
- **Mock 模式**：无需 API Key，演示并行探测、只读工具单飞去重、异步工具接力、运行中追加约束拦截写操作以及跨分支规则触发。
- **Live 模式**：复制 `.env.example` 为 `.env` 并配置任一协议密钥，在顶栏选择协议、思考档位与单次深度预算（`快速 30` / `标准 100` / `深度 250` / `长任务 400` / 自定义 / 不限），可使用内置内存工作区工具（`list/read/write/delete_workspace_doc`，上限 256 个文件，以及带 SSRF 防护的 `fetch_url_excerpt`），顶栏支持一键**导出 / 导入** `.zip` 会话归档（兼容 `ALLMIND` 归档），也可运行 `npm run demo:live` 使用命令行交互（支持 `/status`、`/board`、`/docs`、`/kill <id>`、`/stop`）。

### 构建与离线测试

```bash
npm test
```

串行执行 ESM SDK 构建（`dist/`）、TypeScript 严格类型检查、`public/app.js` 语法检查、`demo:mock` 示例校验（16/16）与离线单测集（236/236），共 **252/252 项检查**，无外网请求。

---

## 4. SDK 接入示例

```ts
import { FluxEngine, ToolRegistry, createLLMProvider } from 'flux-mind';
import { createFluxServer } from 'flux-mind/devtools';

const tools = new ToolRegistry();
tools.register({
  name: 'search_docs',
  description: '检索文档',
  effect: 'read',
  parametersSchema: {
    type: 'object',
    properties: { query: { type: 'string' } },
    required: ['query'],
  },
  async execute(args) {
    return `Result for ${String(args.query)}`;
  },
});

const provider = createLLMProvider({
  protocol: 'openai-responses', // 'openai-chat' | 'openai-responses' | 'anthropic' | 'gemini'
  reasoningEffort: 'medium',
  stream: true,
});

const engine = new FluxEngine({
  provider,
  tools,
  onStream: (ev) => {
    if (ev.kind === 'text' || ev.kind === 'surface_preview') process.stdout.write(ev.delta);
  },
});

const devtools = createFluxServer({ port: 3210 });
await devtools.start();
const detach = devtools.attachEngine(engine);

engine.startIntent('并行检索核心模块并输出架构摘要', { depth: 'deep' });
await engine.waitForQuiescence(90_000);

const boardSnapshot = engine.exportBlackboard();
detach();
await devtools.close();
```

---

## 5. 目录结构

- `src/index.ts`：SDK 公共导出入口。
- `src/types.ts`：节点、工具接力、能量账本、事件与 WebSocket 协议类型定义。
- `src/engine.ts`：`FluxEngine` 单步调度器、`ToolRunner` 异步接力、能量分配、`killThought` 与 `Epoch` 写护栏。
- `src/blackboard.ts`：共享黑板（半衰期权重衰减、分层 `tool_result` 截断与状态序列化）。
- `src/gate.ts` / `src/resonance.ts` / `src/tools.ts`：`SurfaceGate` 输出过滤与合并、`ResonanceEngine` 规则触发器、`ToolRegistry`、内存工作区与防 SSRF 网页摘要工具。
- `src/llm.ts`：四种原生协议流式适配器与离线 Mock 驱动。
- `src/session.ts`：零依赖 PKZIP 会话归档编解码器（支持 `flux-mind` 与 `ALLMIND` 归档导入，内置路径穿越与解压炸弹防护）。
- `src/server.ts`：WebSocket 调试服务与 `/api/session/export`、`/api/session/import` 归档接口（可独立运行或通过 `flux-mind/devtools` 挂载）。
- `public/`：Flux-Mind Studio 前端（对话面板 / SVG 执行图与节点详情 / 黑板、工作区与事件日志）。

---

## 6. 许可协议

本项目基于 **[MIT + NO CLAUDE License (MITNC-1.0)](./LICENSE)**（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`）发布。
