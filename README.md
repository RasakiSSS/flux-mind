# flux-mind

> 弹性生命周期（1~N 步自决生死 · 非阻塞父子同跑 · `sleep/wake` 挂起唤醒）、代谢黑板与认知层全双工可打断的 Agent 运行时微内核（TypeScript / Node.js，v2.0.0）

`flux-mind` 是一套纯粹的领域无关 Agent 认知运行时微内核（不内置任何文件系统或业务工具，外部工具生态全权交由上层 Agent 框架按需注入），附带零打包依赖的可挂载可视化调试台 **Flux-Mind Studio DevTools**。

---

## 1. 核心设计：把「一步即焚」与「多步循环」大一统为弹性 Fiber

传统 Agent 要么是**常驻死循环**（父 `await` 子阻塞输入、几万字废日志单调堆积导致上下文腐烂），要么是**极端一步一死**（打碎 Prefix KV Cache、丢失强因果推理细节）。

`flux-mind v2.0` 将每个执行单元统一抽象为基于大模型原生 `messages[] + tool_calls` 的**弹性生命周期 Fiber**：

1. **1~N 步弹性生死 + 私有草稿局部 GC**
   - **1 步即死（快探针 / 轻量问答 / 路由）**：单轮直接回复或调用 `die`，1 步完成即刻释放销毁，零常驻开销。
   - **N 步深推（攻坚工蜂）**：在私有 `messages[]` 草稿本中连续运行多步原生 `tool_calls`（全程 100% 保持历史前缀不变，满血命中 Prefix KV Cache）；一旦子目标闭环调用 `die`（或达到 `maxSteps` 寿限），**私有草稿当场清空 GC**，只把提纯后的高价值结论留在公共黑板。
2. **非阻塞即时 `spawn`（父不释放，父子真并行）**
   - `spawn` 是 0ms 立即返回的异步系统调用：父 Fiber 派出子 Fiber 后**无需销毁释放**，可继续并行推进自身主线任务，与子 Fiber 在并发池中肩并肩同跑。
3. **`sleep / wake` 零死锁挂起让槽**
   - 父 Fiber 需要等待子分支或特定黑板线索时，调用 `sleep({ waitForFibers, wakeOnTags, timeoutMs })` **彻底让出并发推理槽进入零消耗休眠**（从根源消灭线程池父等子死锁）；条件满足或同伴调用 `wake` 时自动携私有记忆原地苏醒续跑，并具备孤儿休眠防死锁兜底唤醒。
4. **保 KV Cache 的「黑板增量尾注」与步间 `Epoch` 写护栏**
   - **潜意识代谢黑板（`Blackboard`）**：支持指数时间半衰期衰减、免衰减长程蓝图 `plan_anchor`、`supersedes` 显式废止、`surface_log` / `system_error` 自动留痕与 `exportState / importState` 快照持久化。
   - **增量尾注（Tail Delta）**：活着的 Fiber 推进下一步前，内核通过单调 `writeSeq` 游标仅将兄弟分支新写入的黑板条目与用户新插话追加在消息末尾，绝不篡改历史前缀。
   - **全双工热转向与过时写拦截**：用户随时插话触发 `epoch++` 而不打断在途推理；若步间检测到 `observedEpoch < currentEpoch`，任何 `effect: "write"` 外部副作用工具均被内核硬拦截（`TOOL_BLOCKED_STALE_WRITE`）并热注入最新指令，让 Fiber 无需重开即可带着已有草稿丝滑拐弯。
5. **双轨能量控制与非破坏性手动掐断（`engine.stop()`）**
   - Live 默认开启 `unlimitedEnergy` 无限能量模式（亦可选有限预算防分叉炸弹）；`engine.stop()`（或 Studio `⏹ 掐断`）基于 `runGeneration` 世代锁毫秒级中止在途推理、在途工具与休眠节点，同时 100% 保留黑板记忆与已交付对话，随时可发话原地续跑。

---

## 2. 架构流转图

```mermaid
flowchart TD
    User["User Prompt / Mid-flight Impulse / stop()"] -->|"epoch++ / IMPULSE_DEDUP"| BB["Metabolic Blackboard: plan_anchor · half-life · writeSeq"]
    User -->|"enqueue root / steering Fiber"| Sched

    BB -->|"onWrite -> wakeOnTags / Resonance"| Sched
    Sched["FluxEngine Fiber Scheduler: Concurrency Slots · THOUGHT_DEDUP"] -->|"run step k (append tail delta)"| Fiber["Elastic Fiber (1..N steps, native tool_calls, private scratchpad)"]

    Fiber -->|"write_board"| BB
    Fiber -->|"spawn (0ms non-blocking)"| Sched
    Fiber -->|"sleep (yield slot) / wake"| Sleep["Sleeping Pool (0 slot / 0 token)"]
    Sleep -->|"children done / tag match / wake()"| Sched
    Fiber -->|"die (wipe private scratchpad GC)"| GC["Scratchpad GC"]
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
- **Mock 全景慢放（零 API Key）**：直接点击启动，实时观测主控 Fiber 派生并行子探针后进入 `💤 休眠挂起`、子探针多步单飞查证、中途点击胶囊触发 `Epoch++` 步间写操作拦截与热转向、以及子探针完结后自动 `🔔 唤醒` 主控汇总并执行私有草稿 GC。
- **Live 纯血意识流 Chatbox**：复制 `.env.example` 为 `.env` 配置任意支持 `tool_calls` 的 OpenAI 兼容接口（`LLM_BASE_URL` / `LLM_API_KEY` / `LLM_MODEL`），重启 `npm run server` 切换至 `Live`（默认 `∞ 无限能量`，运转中随时可插话或点 `⏹ 掐断`），或运行 `npm run demo:live` 体验终端全双工交互。

### 一键构建与全套确定性验证（零外网消耗）

```bash
npm test
```

串行执行 ESM SDK 编译（`dist/`）、TypeScript 类型检查、`public/app.js` 语法检查、`demo:mock` 全景剧本（10/10）与 `test:v2` 核心验证集（16/16），共 **26/26 项检查**。

---

## 4. 作为微内核 SDK 被上层 Agent 框架依赖

微内核本身不捆绑任何具体业务工具；上层 Agent 框架仓库可通过 `npm install ../flux-mind` 或 `npm install github:RasakiSSS/flux-mind` 引入（`prepare` 自动构建 `dist/*.js` 与 `.d.ts`），注入自有工具生态（文件系统、Shell、MCP 等）并一键挂载 Studio DevTools：

```ts
import { FluxEngine, OpenAICompatProvider, ToolRegistry } from 'flux-mind';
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

const provider = new OpenAICompatProvider({
  instructions: '你是上层框架注入的领域专家 Agent，复杂任务可并行 spawn 子 Fiber 协同。',
});

const engine = new FluxEngine({ provider, tools, unlimitedEnergy: true });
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
- `src/engine.ts`：`FluxEngine` 弹性生命周期调度器（6 大内核系统调用、非阻塞并行 `spawn`、`sleep/wake`、增量尾注、`ToolRunner` 单飞与步间 `Epoch` 写护栏）。
- `src/blackboard.ts`：带 `writeSeq` 增量游标、半衰期衰减、`plan_anchor` 永驻与快照导入导出的代谢黑板。
- `src/gate.ts` / `src/resonance.ts` / `src/tools.ts`：`SurfaceGate` 表层意识闸门、`ResonanceEngine` 联想唤醒引擎与抽象 `ToolRegistry`。
- `src/llm.ts`：领域无关的原生 `tool_calls` `OpenAICompatProvider`（含脏参数 JSON 修复与自定义 `instructions` 插槽）及 `v2.0` 全景 Mock 模拟器。
- `src/server.ts`：可独立运行或作为 `flux-mind/devtools` 挂载外部引擎的实时遥测 WebSocket 服务。
- `src/demo-mock.ts` / `src/demo-live.ts` / `src/test-v2.ts`：全景慢放剧本、终端全双工入口与 `v2.0` 零外网自动化测试套件。
- `public/`：零打包依赖的 Flux-Mind Studio 三栏控制台（全双工对话与急停 / 多步与休眠唤醒 SVG 拓扑图 / 黑板记忆手术与 Trace 面板）。
