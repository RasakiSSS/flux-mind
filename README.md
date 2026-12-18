# flux-mind

> 无主从、阅后即焚、认知层全双工可打断的意识流 Agent 运行时内核（TypeScript / Node.js，v1.0.0）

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
2. **潜意识黑板与半衰期切片（含 `pinnedEntryIds`）**
   - 条目采用逻辑废止（`supersededIds`）与墙钟指数半衰期衰减（默认 `halfLifeMs = 30000ms`），并发读写返回独立防御性深拷贝，写监听器逐个异常隔离。
   - `getSlice()` 固定置顶 `root_intent`、活跃 `steering_summary` 与最近 N 条活跃 `user_impulse`（超限时严格保留尾部最新指令），并支持 `pinnedEntryIds` **无视半衰期衰减与 `maxEntries` 淘汰无条件置顶**——工具接盘念头自动锁定其触发的 `tool_result`，根治低能量排队醒来后的证据盲区。
3. **能量守恒防 Fork 炸弹**
   - 每次推理扣除固定基础能耗 `C_think = 10`；子节点与工具申请能量超额时按申请额降序执行**贪心保底重分配**（宁保核心分支，不因等比缩减全军覆没），低于 `E_min = 10` 静默丢弃并记录 `ENERGY_DROP`。
   - 引擎强制实施会话总能量封顶（`maxSessionEnergy = 500`）与同 Epoch 焦点相似度去重（`THOUGHT_DEDUP`，bigram Dice ≥ 0.85），防止真实 LLM 并发复读烧光预算。
4. **Epoch 乐观并发与控制面 / 写工具护栏**
   - 用户插话随时触发 `epoch += 1`（相同文本 60s 内幂等去重 `IMPULSE_DEDUP`）；排队念头出队时按 `maxQueueEpochLag = 2` 自动淘汰远古僵尸（`THOUGHT_EVICTED_STALE`），轻度滞后则在读取黑板前刷新 `baseEpoch`。
   - 对推理完成时已过时（`baseEpoch < currentEpoch`）的念头执行分层治理：
     - **数据面 `write_board`**（`fact` / `hypothesis` / `conclusion` 等）放行，但自动剥离指向更新 Epoch 或控制面条目的 `supersedes`；
     - **控制面 `write_board`**（`steering_summary` / `user_impulse` / `root_intent`）直接拦截（`BOARD_BLOCKED_STALE_CONTROL`）；
     - **`effect: "write"` 写操作工具**禁止直接执行（`TOOL_BLOCKED_STALE_WRITE`），自动降级为继承最新 `epoch` 的二次复核念头；
     - **`surface` 发言**交由 `SurfaceGate` 拦截。
5. **SurfaceGate 表层意识闸门**
   - 拦截所有 `baseEpoch < currentEpoch` 的过时发言（防止“耳背乱说话”），并维护同 Epoch 短窗口去重防刷屏；当新发言携带 `urgency: "final"` 或 `supersedesPrevious: true` 增量升级时允许突破窗口放行。
6. **Associative Resonance 联想唤醒与 Quiescence-Guard**
   - 无需主节点轮询：黑板写入事件实时驱动 `ResonanceEngine` 评估跨分支线索规则，条件满足时从独立联想池拨付能量唤醒汇聚念头（`RESONANCE_FIRE`）。
   - Live 模式默认开启通用 **Quiescence-Guard**：当全网即将静默、且当前 Epoch 存在晚于上次汇报的新增活跃证据时，自动唤醒只读终局汇聚念头（客户端超时默认 0 次重试快败交接），确保结论不会烂在黑板里。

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

### 一键运行全套验证（零外网消耗）

```bash
npm test
```

串行执行 TypeScript 类型检查、`public/app.js` 语法检查以及全部 6 套确定性验证套件（共 45 项断言）：`demo:mock`、`demo:s2`、`test:s3`、`test:s4`、`test:s5`、`test:hotfix`。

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
- `test-sprint3.ts` / `test-sprint4.ts` / `test-sprint5.ts` / `test-hotfix.ts`：覆盖 Studio WS、本地仿真 OpenAI 容错、内核自愈与 v1.0.0 热修的零外网自动化测试套件。

### `public/`
- `index.html`：Flux-Mind Studio 三栏响应式控制台结构（全双工对话流 / SVG 实时意识流拓扑图 / 黑板与 Trace 面板）。
- `style.css`：高对比度暗色遥测控制台样式、节点状态动效与 Trace 事件着色规则。
- `app.js`：原生 ES Module 前端状态机、SVG DAG 实时增量布局与缩放拖拽、黑板实时半衰期进度条、长条目折叠与人工记忆手术交互。
