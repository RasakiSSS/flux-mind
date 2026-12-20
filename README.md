# flux-mind

> 无主从、阅后即焚、认知层全双工可打断的意识流 Agent 运行时内核（TypeScript / Node.js，v1.4.0）

`flux-mind` 不基于传统 `while (tool_calls)` 主循环或父等子调用栈，而是将推理拆解为并发流转的短命念头（One-Shot Thought）、带时间半衰期的共享黑板（Blackboard）以及全双工 Epoch 乐观并发控制，并附带零打包依赖的实时可视化控制台 **Flux-Mind Studio**。

---

## 1. 核心理念

### 为什么传统 Agent 是“假流式”
- **输出层流式 ≠ 认知层流式**：传统框架只是把单个 token 逐字打字机式推给前端，一旦进入多步工具调用或子 Agent 编排，输入通道即被锁死；用户中途插话要么被迫排队等待整条调用链跑完，要么只能粗暴 `abort()` 丢弃已产出的全部中间证据。
- **调用栈导致上下文单调膨胀**：主 Agent 必须一路 `await` 所有子任务和工具返回，历史消息越滚越大，长任务极易注意力稀释、状态漂移与 Token 失控。

### flux-mind 的解法
- **认知层全双工**：用户输入在任意毫秒无阻塞注入，递增全局 `epoch` 并派生校准念头，**不取消在途推理**；客观事实照常沉淀，过时决策与对外发言由版本护栏自动过滤或平滑拐弯。
- **上下文天然 GC**：不存在常驻主 Agent。每个念头执行完单轮 LLM 推理即刻销毁释放，状态只留在黑板；下一跳按时间半衰期与标签相关性实时切片，自动淘汰过期噪声。

---

## 2. 六大核心机制

1. **One-Shot 阅后即焚与异步工具接力**
   - 每个 `ThoughtPacket` 仅执行一次单轮 LLM 推理，产出结构化 `ThoughtAction[]`（`write_board | spawn | dispatch_tool | surface`）后立即释放销毁，绝不在念头内部 `await` 子节点或工具。
   - `ToolRunner` 异步执行工具：派发时写入 `pending_tool`，完成后写入 `tool_result` 并自动 `supersedes` 对应在途标记，消耗预分配能量唤醒接盘念头，同时提供基于 `(toolName, canonicalArgs, ttlMs)` 的单飞合并与幂等缓存（`TOOL_DEDUP`）。
2. **潜意识黑板与长程记忆闭环（半衰期切片 · `plan_anchor` · `pinnedEntryIds` · `surface_log` / `system_error`）**
   - 条目采用逻辑废止（`supersededIds`）与墙钟指数半衰期衰减（默认 `halfLifeMs = 30000ms`），并发读写返回独立防御性深拷贝，写监听器逐个异常隔离。
   - 新增免半衰期衰减的长程蓝图原语 **`plan_anchor`**（写入新蓝图自动废止旧蓝图、受过时控制面保护并在 `getSlice()` 永久置顶），配合最近 2 条活跃 `surface_log` 与无条件置顶的 `pinnedEntryIds`，确保 20+ 步长任务不遗忘总纲、不漂移视角、不丢工具证据。
   - 所有通过 `SurfaceGate` 的对外发言与 `THOUGHT_ERROR` 自动回写受保护的 `surface_log` / `system_error`；并发念头推理时自动注入 `activeSiblings` 列表，消除兄弟念头进度盲视。
3. **双轨能量控制（Live 默认 `∞ 无限能量` · 可选有限预算防 Fork 炸弹）**
   - **Live 默认 `unlimitedEnergy`（无限能量模式）**：免除思考扣费与预算上限，并在系统提示词中彻底移除能量算账心智负担（`spawn` / `dispatch_tool` 的 `energy` 可省略），同时保留并发槽上限（`maxConcurrency`）、同 Epoch 焦点相似度去重（`THOUGHT_DEDUP`）与工具单飞合并（`TOOL_DEDUP`），让模型专注推进超长任务直至 `final` 自然停机。
   - **可选有限能量守恒（`100 / 200 / 300`）**：每次推理扣除 `C_think = 10`，并行超额按申请额降序执行**贪心保底重分配**（低于 `E_min = 10` 记录 `ENERGY_DROP`），单链串行接力（`preserveSerialRelayEnergy`）无损透传 `E_rem`，并支持会话总上限（`maxSessionEnergy`）与耗尽检查点暂驻提醒。
4. **Epoch 乐观并发与控制面 / 写工具护栏**
   - 用户插话随时触发 `epoch += 1`（相同文本 60s 内幂等去重 `IMPULSE_DEDUP`）；排队念头出队时按 `maxQueueEpochLag = 2` 自动淘汰远古僵尸（`THOUGHT_EVICTED_STALE`），轻度滞后则在读取黑板前刷新 `baseEpoch`。
   - 对推理完成时已过时（`baseEpoch < currentEpoch`）的念头执行分层治理：
     - **数据面 `write_board`**（`fact` / `hypothesis` / `conclusion` 等）放行，但自动剥离指向更新 Epoch 或控制面条目的 `supersedes`；
     - **控制面 `write_board`**（`steering_summary` / `user_impulse` / `root_intent`）直接拦截（`BOARD_BLOCKED_STALE_CONTROL`）；
     - **`effect: "write"` 写操作工具**禁止直接执行（`TOOL_BLOCKED_STALE_WRITE`），自动降级为继承最新 `epoch` 的二次复核念头；
     - **`surface` 发言**交由 `SurfaceGate` 拦截。
5. **SurfaceGate 表层意识闸门**
   - 拦截所有 `baseEpoch < currentEpoch` 的过时发言（防止“耳背乱说话”），并维护同 Epoch 短窗口去重防刷屏；当新发言携带 `urgency: "final"` 或 `supersedesPrevious: true` 增量升级时允许突破窗口放行。
6. **Associative Resonance 联想唤醒、Quiescence-Guard 与会话隔离**
   - 无需主节点轮询：黑板写入事件实时驱动 `ResonanceEngine` 评估跨分支线索规则，条件满足时从独立联想池拨付能量唤醒汇聚念头（`RESONANCE_FIRE`）。
   - Live 模式默认开启通用 **Quiescence-Guard**：全网静默前若存在未汇总的新增活跃证据，自动唤醒终局汇聚念头；若当前回合晚于最后一次发言出现节点超时/异常（含接力中途超时），或长任务因能量耗尽暂驻检查点，立即给出清晰可恢复提示杜绝无声黑洞。
   - **非破坏性手动掐断（`engine.stop()` / Studio `⏹ 掐断` / CLI `/stop`）**：基于独立运行世代 `runGeneration` 与可重入 `AbortController`，一键即时掐断所有在途 LLM 推理、清空排队念头并废止在途 `pending_tool`（零 `THOUGHT_ERROR` 误报、抑制静默兜底误触发），同时 **100% 保留已输出内容与黑板记忆**，随时输入新指令即可原地续跑；重启/新建会话时则通过 `engine.dispose()` 彻底销毁隔离。

---

## 3. 架构流转图

```mermaid
flowchart TD
    User["User Prompt / Mid-flight Impulse"] -->|"epoch++ / IMPULSE_DEDUP"| BB["Blackboard: root_intent · impulses · half-life · pinnedEntryIds"]
    User -->|"spawn root / steering thought"| Sched

    BB -->|"onWrite (isolated)"| Res["ResonanceEngine"]
    Res -->|"RESONANCE_FIRE (pool energy)"| Sched

    Sched["FluxEngine Scheduler: Energy Priority Queue · Epoch Lag · THOUGHT_DEDUP"] -->|"dequeue & run"| Thought["One-Shot Thought: 1-turn LLM infer then DIE"]
    BB -.->|"getSlice (with pinnedEntryIds)"| Thought

    Thought -->|"write_board (data pass / stale ctrl blocked)"| BB
    Thought -->|"spawn (greedy energy audit / ENERGY_DROP)"| Sched
    Thought -->|"dispatch_tool (read / write)"| Tool["ToolRunner: Single-Flight · pending_tool · Stale Write Guard"]
    Thought -->|"surface"| Gate["SurfaceGate: stale epoch block · window dedup · final upgrade"]

    Tool -->|"tool_result (auto-supersedes pending_tool)"| BB
    Tool -->|"relay Thought (pinnedEntryIds)"| Sched

    Sched -->|"idle + unsurfaced active evidence"| QGuard["Quiescence-Guard"]
    QGuard -->|"RESONANCE_FIRE (final synthesis)"| Sched

    Gate -->|"SURFACE_PASS"| Out["WS Stream / Flux-Mind Studio / CLI"]
```

---

## 4. 30 秒快速上手

要求 Node.js >= 20（使用原生 `fetch`，运行时仅依赖 `ws`）。

```bash
# 1. 安装依赖
npm install

# 2. 启动 Flux-Mind Studio（默认 http://localhost:3210）
npm run server
```

### 体验方式
- **Mock 慢放观测（零 API Key）**：打开 `http://localhost:3210/`，保持 `Mock` 模式与 `Sprint 2 完整剧本`（默认 `6x` 慢放），点击发送后在拓扑图分叉运转过程中，随时点击左下角快捷胶囊或直接输入插话，实时观测父念头销毁、工具单飞合并、过时写拦截、黑板人工废止与 `RESONANCE_FIRE` 联想汇聚。
- **Live 真实模型自我源码审计（Dogfooding）**：复制 `.env.example` 为 `.env` 并填入任意 OpenAI 兼容接口（OpenAI / DeepSeek / 本地 Ollama 等）：
  ```env
  LLM_BASE_URL=https://api.openai.com/v1
  LLM_API_KEY=sk-your-api-key-here
  LLM_MODEL=gpt-4o-mini
  # 可选：默认单次超时 90000ms，超时默认 0 次重试快败交由 Quiescence-Guard 接管
  # LLM_TIMEOUT_MS=90000
  # LLM_TIMEOUT_RETRIES=0
  ```
  重启 `npm run server`，在 Studio 顶部切换至 `Live` 模式即可调用内置工作区沙箱工具（`ws_list_files` / `ws_search_text` / `ws_read_file` / `ws_write_report`）并行审计本项目源码；或运行 `npm run demo:live` 使用终端全双工交互。

### 外部 Agent 框架接入（ESM）

在框架项目中执行 `npm install ../flux-mind`（本地仓库先运行一次 `npm install`），或执行 `npm install github:RasakiSSS/flux-mind`。安装时由 `prepare` 构建 SDK 和 TypeScript 类型声明。

```ts
import { FluxEngine, OpenAICompatProvider, ToolRegistry } from 'flux-mind';
import { createFluxServer } from 'flux-mind/devtools';

const provider = new OpenAICompatProvider({ instructions: '回答时标明证据来源。' });
const tools = new ToolRegistry();
const engine = new FluxEngine({ provider, tools });
const studio = createFluxServer({ port: 3210 });
await studio.start();
const detach = studio.attachEngine(engine);

engine.startIntent('整理已有证据');
await engine.waitForQuiescence(90_000);
const state = engine.exportBlackboard();
detach();

const resumed = new FluxEngine({ provider, tools });
resumed.importBlackboard(state);
studio.attachEngine(resumed);
resumed.injectUserInput('继续');
```

SDK 从进程环境变量或构造参数获取模型配置。黑板快照可用 JSON 保存，仅包含记忆和写入序号，不恢复运行中的任务。调用 `await studio.close()` 后，外部引擎仍由框架负责释放。若要让 Studio 的「开始」按钮创建自定义引擎，可传入 `createFluxServer({ createEngine: params => new FluxEngine({ provider, tools, unlimitedEnergy: params.unlimitedEnergy }) })`，这类引擎由 Studio 管理。

### 一键运行全套验证（零外网消耗）

```bash
npm test
```

串行执行 SDK 构建、TypeScript 类型检查、`public/app.js` 语法检查以及全部 10 套确定性验证套件（共 70 项断言）：`demo:mock`、`demo:s2`、`test:s3`、`test:s4`、`test:s5`、`test:hotfix`、`test:v1.1`、`test:v1.2`、`test:v1.3`、`test:v1.4`。

---

## 5. 项目目录速览

### `src/`
- `types.ts`：黑板条目、念头包（含 `enqueuedEpoch` / `pinnedEntryIds`）、动作联合类型、Trace 事件与 WS 协议类型契约。
- `blackboard.ts`：共享内存黑板、逻辑废止、墙钟半衰期衰减、强置顶切片、防御性深拷贝与隔离写监听器。
- `engine.ts`：`FluxEngine` 调度器、贪心能量审计、`ToolRunner` 单飞去重、Epoch 分层护栏与通用 `Quiescence-Guard`。
- `gate.ts`：`SurfaceGate` 表层意识闸门（过时 Epoch 拦截、短窗口去重与 `final` 增量升级突破）。
- `resonance.ts`：`ResonanceEngine` 黑板联想唤醒引擎与跨分支汇聚规则。
- `llm.ts`：`OpenAICompatProvider`（超时快败、429/5xx 退避重试、三级畸形 JSON 兜底解析）及 Mock 剧本模拟器。
- `tools.ts`：`ToolRegistry` 工具注册表、参数规范化与异步演示查询/写操作工具。
- `workspace-tools.ts`：限定在工作区沙箱内的真实只读代码探索与受护栏保护的 `reports/*.md` 报告写入工具集。
- `server.ts`：静态资源托管、`/api/config` 配置接口与节流合并推送的全双工 WebSocket 服务层。
- `demo-mock.ts` / `demo-sprint2.ts` / `demo-live.ts`：Phase 1 基础剧本、Sprint 2 全特性剧本与终端全双工交互入口。
- `test-sprint3.ts` / `test-sprint4.ts` / `test-sprint5.ts` / `test-hotfix.ts` / `test-v1.1.ts` / `test-v1.2.ts` / `test-v1.3.ts` / `test-v1.4.ts`：覆盖 Studio WS、本地仿真 OpenAI 容错、内核自愈、热修、记忆闭环/会话隔离、长任务原语以及无限能量模式与非破坏性手动掐断、SDK 与 DevTools 接入的零外网自动化测试套件。

### `public/`
- `index.html`：Flux-Mind Studio 三栏响应式控制台结构（全双工对话流 / SVG 实时意识流拓扑图 / 黑板与 Trace 面板）。
- `style.css`：高对比度暗色遥测控制台样式、节点状态动效与 Trace 事件着色规则。
- `app.js`：原生 ES Module 前端状态机、SVG DAG 实时增量布局与缩放拖拽、黑板实时半衰期进度条、长条目折叠与人工记忆手术交互。
