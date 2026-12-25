# flux-mind

[![Version](https://img.shields.io/badge/version-2.2.0-0969da?style=flat-square)](./package.json) ![Node.js](https://img.shields.io/badge/node-%3E%3D20-339933?style=flat-square&logo=nodedotjs&logoColor=white) ![TypeScript](https://img.shields.io/badge/TypeScript-5.7_%C2%B7_ESM-3178c6?style=flat-square&logo=typescript&logoColor=white) ![Runtime Deps](https://img.shields.io/badge/deps-ws_only-0e8a16?style=flat-square) ![Protocols](https://img.shields.io/badge/protocols-OpenAI_%C2%B7_Anthropic_%C2%B7_Gemini-7c3aed?style=flat-square) ![Tests](https://img.shields.io/badge/tests-86%2F86_passing-2da44e?style=flat-square) [![License: MITNC-1.0](https://img.shields.io/badge/license-MIT_%2B_NO_CLAUDE-d97706?style=flat-square)](./LICENSE) [![declauded](https://raw.githubusercontent.com/delip/declauded/main/declauded.svg)](https://github.com/delip/declauded)

**简体中文** | [English](./README.en.md)

> 弹性生命周期（1~N 步即完即释 · 非阻塞父子同跑 · 冻结快照按需 `fork`）、四协议原生流式推理与认知层全双工可打断的 Agent 运行时微内核（TypeScript / Node.js，v2.2.0）

`flux-mind` 是一套纯粹的领域无关 Agent 认知运行时微内核（不内置任何文件系统或业务工具，外部工具生态全权交由上层 Agent 框架按需注入），附带零打包依赖的可挂载可视化调试台 **Flux-Mind Studio DevTools**。

---

## 1. 核心设计：把「一步即焚」与「多步循环」大一统为弹性 Fiber

传统 Agent 要么是**常驻死循环**（父 `await` 子阻塞输入、几万字废日志单调堆积导致上下文腐烂），要么是**极端一步一死**（打碎 Prefix KV Cache、丢失强因果推理细节）。

`flux-mind v2.2` 将每个执行单元统一抽象为基于大模型原生 `messages[] + tool_calls` 的**弹性生命周期 Fiber**：

1. **1~N 步弹性生死 + 私有草稿局部 GC**
   - **1 步即死（快探针 / 轻量问答 / 路由）**：单轮直接回复或调用 `die`，1 步完成即刻释放销毁，零常驻开销。
   - **N 步深推（攻坚工蜂）**：在私有 `messages[]` 草稿本中连续运行多步原生 `tool_calls`（全程 100% 保持历史前缀不变，满血命中 Prefix KV Cache）；一旦子目标闭环调用 `die`（或达到 `maxSteps` 寿限），**私有草稿当场清空 GC**，只把提纯后的高价值结论留在公共黑板。
2. **非阻塞即时 `spawn`（父不释放，父子真并行）**
   - `spawn` 是 0ms 立即返回的异步系统调用：父 Fiber 派出子 Fiber 后**无需销毁释放**，可继续并行推进自身主线任务，与子 Fiber 在并发池中肩并肩同跑。
   - **主干发言权与总蓝图控制面隔离**：仅主干 `coordinator`（及瞬时 `steering` / 终局兜底）持有对外 `surface` 发言权与全局 `plan_anchor` 锚定权；后台子 Worker 专注取证并将成果写入黑板或工作区，彻底杜绝多线程并发抢麦乱序与局部子计划篡改全局蓝图；简单问答单步 `surface(final)` 自动即完即释并保留主干快照。
3. **零挂起态：即完即释 + 限量冻结快照池（LRU）+ 四大时机按需 `fork`**
   - 内核**彻底摒弃 `sleep / wake` 阻塞挂起态**——Fiber 只有「正在跑」与「已释放」两种纯净状态，从根源消灭线程池父等子死锁、假活跃不静默、定时诈尸与后台监工堆积。
   - 已释放的关键 Fiber 自动将冻结的 `messages[]` 前缀存入限量 LRU 快照池（`releasedPool`，一次性探针可通过 `die({ keepSnapshot: false })` 直接丢弃），零槽位占用、零定时器开销，并在四大时机按需 **`fork`（`FIBER_FORK`）**：
     - **汇聚续接（`join_completed`）**：父 Fiber 派生子分支后调用 `die({ joinFibers })` 当场释放让槽；待子分支全部完结后，内核自动克隆父快照前缀并追加子分支结果生成汇总 Fiber。
     - **多轮对话续接（`user_continuation`）**：需要人类确认/反馈时直接 `surface + die` 进入真正的 `ENGINE_QUIESCENT`；下一轮用户输入到来时自动 `fork` 上一主干快照（100% 命中 Prefix KV Cache，单主线零重复总结）。
     - **共享前缀并发分叉（`explicit_fork`）**：任意运行中 Fiber 可调用 `fork({ fromFiberId, focusPrompt })` 从已释放快照分叉出多条并行分支，共享前缀缓存且草稿彼此隔离。
     - **步数上限自动接力与超长换血（`step_limit_relay` & Compaction）**：触及单纤程 `maxSteps` 未完结时自动派生接力 Fiber 防长任务断头；累计上下文超过水位线（`maxForkContextChars`）时自动切换为黑板轻装换血防上下文腐烂。
4. **保 KV Cache 的「黑板增量尾注」与步间 `Epoch` 写护栏**
   - **潜意识代谢黑板（`Blackboard`）**：支持指数时间半衰期衰减、免衰减长程蓝图 `plan_anchor`、`supersedes` 显式废止、`surface_log` / `system_error` 自动留痕与 `exportState / importState` 快照持久化。
   - **增量尾注（Tail Delta）**：活着的 Fiber 推进下一步前，内核通过单调 `writeSeq` 游标仅将兄弟分支新写入的黑板条目与用户新插话追加在消息末尾，绝不篡改历史前缀。
   - **全双工热转向与过时写拦截**：用户随时插话触发 `epoch++` 而不打断在途推理；若步间检测到 `observedEpoch < currentEpoch`，任何 `effect: "write"` 外部副作用工具均被内核硬拦截（`TOOL_BLOCKED_STALE_WRITE`）并热注入最新指令，让 Fiber 无需重开即可带着已有草稿丝滑拐弯。
5. **双轨能量控制、非破坏性手动掐断（`engine.stop()`）与零依赖多模态协议透传**
   - Live 默认开启 `unlimitedEnergy` 无限能量模式（亦可选有限预算防分叉炸弹）；`engine.stop()`（或 Studio `⏹ 掐断`）基于 `runGeneration` 世代锁毫秒级中止在途推理、在途工具与待汇聚触发器，同时 100% 保留黑板记忆、归档快照与已交付对话，随时可发话原地续跑。
   - **零依赖多模态协议槽（`ContentPart[]` + `AssetRef`）**：微内核不内置任何编解码库，支持将图像/音频片段或 `asset://id` 句柄（配合 `resolveAsset`）直通注入 Fiber 私有草稿箱，而公共 `Blackboard` 强制剥离原始 Base64 仅保留轻量 `AssetRef` 指针；配合 `die({ keepSnapshot: false })` 可在一次性视觉探针结束后当场 100% 回收视觉 Token。
6. **四大原生大模型协议、`reasoning_effort` 统一思考映射与全双工 SSE 认知流**
   - **零 SDK 依赖直连四大主流接口**（纯原生 `fetch` + `ReadableStream` SSE 解析）：
     - `OpenAICompatProvider`（`openai-chat`：`/chat/completions`）
     - `OpenAIResponsesProvider`（`openai-responses`：`/responses`）
     - `AnthropicMessagesProvider`（`anthropic`：`/v1/messages`，自动合并连续 `tool_result` 并无损回传 `thinking` + `signature` 块）
     - `GeminiProvider`（`gemini`：`:generateContent` / `:streamGenerateContent?alt=sse`，自动清洗 Schema 并无损回传 `thoughtSignature`）
     - 以及统一工厂 `createLLMProvider({ protocol, reasoningEffort, stream })`。
   - **跨协议 `reasoningEffort`（`none | minimal | low | medium | high | xhigh`）**：自动映射为 OpenAI `reasoning_effort`、Responses `reasoning.effort`、Anthropic `thinking.budget_tokens`（自动抬升 `max_tokens` 并规避 `temperature` 冲突）及 Gemini 2.5 `thinkingBudget` / Gemini 3 `thinkingLevel`。
   - **全双工认知流式传输（`engine.onStream`）**：不仅实时透传 `reasoning` 思考链与直接回复 `text` Token，还能从流式 `surface` 工具 JSON 参数中增量解码 `surface_preview` 实时上屏，点击 `⏹ 掐断` 毫秒级截断在途流。

---

## 2. 架构流转图

```mermaid
flowchart TD
    User["User Prompt / Mid-flight Impulse / stop()"] -->|"epoch++ / IMPULSE_DEDUP"| BB["Metabolic Blackboard: plan_anchor · half-life · writeSeq"]
    User -->|"root / idle user_continuation fork / steering"| Sched

    BB -->|"onWrite -> Resonance"| Sched
    Sched["FluxEngine Fiber Scheduler: Concurrency Slots · Pending Joins"] -->|"run step k (append tail delta)"| Fiber["Elastic Fiber (1..N steps, native tool_calls, private scratchpad)"]

    Fiber -->|"write_board"| BB
    Fiber -->|"spawn (0ms non-blocking)"| Sched
    Fiber -->|"fork(fromFiberId)"| Archive["Bounded Snapshot Archive (LRU · 0 slot)"]
    Fiber -->|"die (joinFibers / keepSnapshot)"| Archive
    Archive -->|"FIBER_FORK (100% Prefix KV Cache / Compaction)"| Sched
    Archive -->|"LRU Evict / keepSnapshot:false"| GC["Scratchpad GC"]
    Fiber -->|"external tool (read / write)"| Tool["ToolRunner: Single-Flight · Epoch Stale-Write Guard"]
    Fiber -->|"surface"| Gate["SurfaceGate: stale_epoch block · window dedup"]

    Tool -->|"tool_result + resume step k+1"| Sched
    Gate -->|"SURFACE_PASS"| Out["Full-Duplex Stream / Studio DevTools / Upper Framework"]
```

---

## 3. 快速体验与独立运行

要求 Node.js >= 20（使用原生 `fetch`，运行时仅依赖 `ws`）。

```bash
npm install
npm run server
```

打开 `http://localhost:3210/`：
- **Mock 全景慢放（零 API Key）**：直接点击启动，实时观测主控 Fiber 派生并行子探针并采集指标后**即刻释放让槽（`📦 快照可Fork`）**、子探针多步单飞查证、中途点击胶囊触发 `Epoch++` 步间写操作拦截与热转向、以及子探针全部完结后内核自动 **`🧬 汇聚 Fork`** 克隆主控冻结前缀收拢交付。
- **Live 纯血意识流与零磁盘污染沙箱画布**：复制 `.env.example` 为 `.env` 配置任意协议接口（`LLM_PROTOCOL` 支持 `openai-chat` / `openai-responses` / `anthropic` / `gemini`，配齐 `LLM_API_KEY` / `LLM_MODEL` / 可选 `LLM_REASONING_EFFORT`），启动 `npm run server` 切换至 `Live`（顶栏支持即时切换协议、思考强度、流式与「沙箱工具」开关；独立运行时默认挂载零磁盘污染的内存虚拟画布 `list/read/write_workspace_doc` 与防 SSRF 公网摘要 `fetch_url_excerpt`，右栏 **虚拟画布** 实时渲染 GFM Markdown 产出并可随时插话触发 `Epoch` 过时写护栏拦截），或运行 `npm run demo:live`（支持 `/docs` 查看内存文档）体验终端流式全双工交互。

### 一键构建与全套确定性验证（零外网消耗）

```bash
npm test
```

串行执行 ESM SDK 编译（`dist/`）、TypeScript 类型检查、`public/app.js` 语法检查、`demo:mock` 全景剧本（10/10）与 `test:v2` 核心验证集（76/76），共 **86/86 项检查**。

---

## 4. 作为微内核 SDK 被上层 Agent 框架依赖

微内核本身不捆绑任何具体业务工具；上层 Agent 框架仓库可通过 `npm install ../flux-mind` 或 `npm install github:RasakiSSS/flux-mind` 引入（`prepare` 自动构建 `dist/*.js` 与 `.d.ts`），注入自有工具生态（文件系统、Shell、MCP 等）并一键挂载 Studio DevTools：

```ts
import { FluxEngine, ToolRegistry, createLLMProvider } from 'flux-mind';
import { createFluxServer } from 'flux-mind/devtools';

const tools = new ToolRegistry();
tools.register({
  name: 'search_docs',
  description: '检索知识库文档',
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
  protocol: 'openai-responses', // 或 'openai-chat' | 'anthropic' | 'gemini'
  reasoningEffort: 'medium',
  stream: true,
  instructions: '你是上层框架注入的领域专家 Agent，复杂任务可并行 spawn 子 Fiber 协同。',
});

const engine = new FluxEngine({
  provider,
  tools,
  unlimitedEnergy: true,
  onStream: (ev) => {
    if (ev.kind === 'text' || ev.kind === 'surface_preview') process.stdout.write(ev.delta);
  },
});
const devtools = createFluxServer({ port: 3210 });
await devtools.start();
const detach = devtools.attachEngine(engine);

engine.startIntent('并行检索并整理核心架构要点');
await engine.waitForQuiescence(90_000);

// 可选：导出黑板快照落盘持久化，随时恢复续跑
const snapshot = engine.exportBlackboard();
detach();
await devtools.close(); // 关闭 DevTools 不会销毁外部挂载的 engine
```

---

## 5. 目录结构

- `src/index.ts`：微内核公共 SDK 导出入口（`flux-mind`）。
- `src/types.ts`：弹性 Fiber、原生 `ChatMessage` / `LLMToolCall`、黑板快照、Trace 事件与 WS 协议类型契约。
- `src/engine.ts`：`FluxEngine` 弹性生命周期调度器（5 大内核系统调用、非阻塞并行 `spawn`、限量冻结快照池与四大时机 `fork`、增量尾注、`ToolRunner` 单飞与步间 `Epoch` 写护栏）。
- `src/blackboard.ts`：带 `writeSeq` 增量游标、半衰期衰减、`plan_anchor` 永驻与快照导入导出的代谢黑板。
- `src/gate.ts` / `src/resonance.ts` / `src/tools.ts`：`SurfaceGate` 表层意识闸门、`ResonanceEngine` 联想唤醒引擎、抽象 `ToolRegistry` 及独立演示用内存沙箱工具集（`InMemoryWorkspace` / `createLiveDemoTools`）。
- `src/llm.ts`：零外部依赖的四大原生协议适配器（`OpenAICompatProvider`、`OpenAIResponsesProvider`、`AnthropicMessagesProvider`、`GeminiProvider`、`createLLMProvider` 工厂与 SSE 流解析器）及全景流式 Mock 模拟器。
- `src/server.ts`：可独立运行或作为 `flux-mind/devtools` 挂载外部引擎的实时遥测 WebSocket 服务。
- `src/demo-mock.ts` / `src/demo-live.ts` / `src/test-v2.ts`：全景慢放剧本、终端全双工入口与零外网自动化测试套件。
- `public/`：零打包依赖的 Flux-Mind Studio 三栏控制台（全双工对话与急停 / 多步与快照 Fork SVG 拓扑图 / 黑板记忆手术、内存虚拟画布与实时 Trace 面板）。

---

## 6. 许可协议 (License)

本项目基于 **[MIT + NO CLAUDE License (MITNC-1.0)](./LICENSE)**（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`）发布。
