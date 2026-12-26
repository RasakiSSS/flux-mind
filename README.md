# flux-mind

[![Version](https://img.shields.io/badge/version-3.0.0-0969da?style=flat-square)](./package.json) ![Node.js](https://img.shields.io/badge/node-%3E%3D20-339933?style=flat-square&logo=nodedotjs&logoColor=white) ![TypeScript](https://img.shields.io/badge/TypeScript-5.7_%C2%B7_ESM-3178c6?style=flat-square&logo=typescript&logoColor=white) ![Runtime Deps](https://img.shields.io/badge/deps-ws_only-0e8a16?style=flat-square) ![Protocols](https://img.shields.io/badge/protocols-OpenAI_%C2%B7_Anthropic_%C2%B7_Gemini-7c3aed?style=flat-square) ![Tests](https://img.shields.io/badge/tests-179%2F179_passing-2da44e?style=flat-square) [![License: MITNC-1.0](https://img.shields.io/badge/license-MIT_%2B_NO_CLAUDE-d97706?style=flat-square)](./LICENSE) [![declauded](https://raw.githubusercontent.com/delip/declauded/main/declauded.svg)](https://github.com/delip/declauded)

**简体中文** | [English](./README.en.md)

> 众念平权 · 一步即焚 · 工具即异步自动接力 · 热力学能量代谢与认知层全双工可打断的意识流 Agent 运行时微内核（TypeScript / Node.js，v3.0.0）

`flux-mind` 是一套纯粹的领域无关 Agent 认知运行时微内核（不内置任何文件系统或业务绑定工具，外部工具生态全权交由上层框架按需注入），附带零打包依赖的可挂载可视化遥测控制台 **Flux-Mind Studio DevTools**。

---

## 1. 为什么叫 `flux-mind`：彻底摒弃「主代理 / 子代理」层级

传统 Agent 框架模仿的是科层制组织——一个长生命周期的「总控主代理（Coordinator）」阻塞等待工具返回或挂起等待「打工子代理（Subagent）」汇报，上下文随着多轮循环单调膨胀腐烂，用户一旦想中途改口就只能粗暴 `Abort` 重来。

人类的真实意识流从来没有总控总经理：`flux-mind v3.0` 将用户与后台生生灭灭的短命**念头（Thought）**置于同一条平等的时间线上：

1. **众念平权与严格一步即焚（1-Step Ephemeral Peer Thoughts）**
   - 内核彻底废除 `coordinator / worker` 角色阶级、多步阻塞循环、`fork / die / join` 包工头栅栏与父子连坐生命周期。
   - 每个念头一生**严格只执行 1 次无状态原生推理**（`[system, user] -> [assistant]`），执行完毕**当场销毁（`THOUGHT_DIE`）并释放槽位与本地草稿**；它激起的后继念头各自带着分到的能量独立流淌，任何念头都拥有 100% 对等的蓝图更新权（`plan_anchor`）、继续生发权（`spawn`）、工具派发权与表层开口权（`surface`）。
   - 内核仅暴露 **3 个极简原语**：`write_board`（沉淀事实或更新蓝图）、`spawn`（生发 1 条单线后继或多条平行支线）、`surface`（穿过表层闸门对用户开口）。
2. **工具调用 = 异步自动接力（Tool-as-Relay，0 阻塞协程）**
   - 外部注册的业务工具依然作为一等公民原生 `tool_calls` 暴露（内核无侵入注入可选的 `onResultFocus` 交接焦点与 `allocatedEnergy` 能量提示，执行前自动剥离）。
   - `Thought #A` 发出工具调用后**不等 IO 返回便当场销毁释放并发槽位**（异步 IO 期间占用 `0` 个活跃念头槽位、`0` 字节历史消息内存）；`ToolRunner`（支持只读单飞幂等去重）跑完该批工具并将 `tool_result` 写入黑板后，**自动用剩余接力能量唤醒接盘念头 `Thought #B`**（即使模型漏写 `onResultFocus` 也能自动无缝续接，绝不断链）。
   - 单轮无状态请求让四大协议彻底告别多轮 `thinking` 签名与 `thoughtSignature` 状态回放隐患，同时所有念头共享完全一致的静态 `system + tools` 前缀，天然吃满各家 API 的 Prefix KV Cache。
3. **黑板分层保真：恒定极低上下文水位**
   - **当跳无损置顶**：`ToolRunner` 唤醒直系接盘念头 `#B` 时，将刚产出的 `tool_result` 与多模态分片置顶直达，100% 无损读取全文。
   - **隔跳环境降噪**：对后续非直系念头（`#C, #D...`），`Blackboard.getSlice()` 对未置顶的长原始 `tool_result` 自动做头尾摘要限长（默认 `1600` 字符）并按指数半衰期自然衰减，让高显著性的精炼 `fact / decision / conclusion / plan_anchor` 始终浮在最上方——无论连续接力 10 跳还是 100 跳，单次上下文永远恒定在极低水位。
4. **热力学能量代谢防失控（无需僵硬的 `maxSteps` 审批）**
   - **基础代谢**：念头每次推理固定扣除 $C_{\text{think}} = 10$，可支配余额 $E_{\text{rem}} = E_{\text{in}} - C_{\text{think}}$。
   - **切分守恒**：本跳所有 `spawn` 与工具接力批次分配的能量总和严格满足 $\sum E_{\text{child}} \le E_{\text{rem}}$（未显式指定时自动均分，单线接力 100% 继承 $E_{\text{rem}}$；超额请求按比例等比缩减）。因此**规矩的单线接力仅呈线性扣能**（`400` 点能量可稳跑约 40 跳），而**盲目乱开并行分支会呈几何级数衰减**，2～3 层内迅速跌破最低存活阈值 $E_{\text{min}} = 10$ 自然熄灭（`ENERGY_DROP`）。
   - 外部 SDK 消费者仍可通过 `unlimitedEnergy: true` 按需切换无限沙盒（仍受 `maxRelayDepth` 深度护栏保护）。
5. **认知层全双工热插话、`SurfaceGate` 自适应 300ms 防抖合并与无总控隐式收敛**
   - **非破坏性纠偏（`Epoch++`）**：用户随时插话不触发全局 `Abort`，而是将全局 `epoch` 加 1、把新指令以 `salience = 1.0` 拍进黑板并注入新能量激起风向校准念头。在途旧念头跑完时：客观事实 `write_board` **照常放行**，`spawn` 与工具接盘念头 **强制刷新至最新 `epoch` 顺势拐弯**，过时外部写工具被硬拦截（`TOOL_BLOCKED_STALE_WRITE`）并转交新 `epoch` 复核念头，过时 `surface` 直接被闸门拦下（`stale_epoch`）。
   - **自适应防抖合并闸门（`SurfaceGate`）**：单线无并发念头时 **0ms 直通零额外延迟**；存在平行活跃念头时自动开启 `300ms` 微缓冲窗口，若两条平行线索几乎同时得出相似结论尝试开口，闸门自动择优放行信息增量最高的一条（其余记为 `debounced_merged`）。
   - **隐式收敛与定点拍死**：所有活跃念头耗尽能量或不再派生/调工具时，队列归零自然进入 `ENGINE_QUIESCENT`，黑板保持温热随时等待下一轮刺激；运行中支持 `engine.killThought(id)` **定点拍死单条跑偏念头或待接力工具支线**，绝不误伤其余并行线索。
6. **四大原生协议、全套思考档位与零依赖多模态透传**
   - 纯原生 `fetch` + `ReadableStream` 直连 `openai-chat`、`openai-responses`、`anthropic`、`gemini`，统一支持 `reasoningEffort`（默认 `off` + `low | medium | high | xhigh | max` + 自定义预算直传）、`engine.onStream` 全双工流式预览与 `ContentPart[] / AssetRef` 多模态指针隔离。

---

## 2. 架构流转图

```mermaid
flowchart TD
    User["User Stimulus / Mid-flight Impulse / killThought(id) / stop()"] -->|"epoch++ · salience=1.0"| BB["Metabolic Blackboard: plan_anchor · half-life · tiered tool_result"]
    User -->|"inject energy + spark peer thought"| Sched

    BB -->|"onWrite -> ResonanceRule"| Sched
    Sched["FluxEngine Thermodynamic Scheduler: E_rem = E_in - C_think · Split Conservation"] -->|"1-step stateless inference"| Thought["Ephemeral Peer Thought (1 step -> immediate THOUGHT_DIE & GC)"]

    Thought -->|"write_board (equal peer authority)"| BB
    Thought -->|"spawn (1 sequential or N parallel peers)"| Sched
    Thought -->|"native business tool_calls (+ onResultFocus)"| Tool["ToolRunner: Single-Flight · Stale-Write Guard · 0 Active Slot"]
    Thought -->|"surface"| Gate["SurfaceGate: stale_epoch · Adaptive 300ms Merge · 8s Dedup"]

    Tool -->|"write tool_result + auto-spawn Thought #B"| Sched
    Gate -->|"SURFACE_PASS"| Out["Full-Duplex Stream / Studio DevTools / Host Agent"]
```

---

## 3. 快速体验与独立运行

要求 Node.js >= 20（运行时仅依赖 `ws`）。

```bash
npm install
npm run server
```

打开 `http://localhost:3210/`：
- **Mock 全景慢放（零 API Key）**：直接启动，观察第一朵念头立下蓝图并激起多条平行调查念头后**一跳即焚消散**、工具单飞去重与异步完成后**自动唤醒后继接盘念头**、中途插话触发 `Epoch++` 写护栏拦截与顺势拐弯、以及黑板跨分支集齐证据触发联想唤醒自然收敛。
- **Live 真实模型与 256 篇内存虚拟画布**：复制 `.env.example` 为 `.env` 配置任意协议接口（`openai-chat` / `openai-responses` / `anthropic` / `gemini`），切换至 `Live`（默认 `400` 点真实热力学能量，顶栏可切 `150 / 400 / 1000 / ∞`、思考档位与沙箱工具；对话流顶部实时浮现**半透明活跃念头流**，可随时一键 **`✕` 定点拍死**任意跑偏支线，右侧 **虚拟画布** 实时渲染 `list/read/write/delete_workspace_doc` Markdown 文档）。亦可运行 `npm run demo:live` 体验终端全双工交互（支持 `/board`、`/docs`、`/kill <id>`、`/stop`）。

### 一键构建与离线确定性验证

```bash
npm test
```

串行执行 ESM SDK 构建（`dist/`）、TypeScript 严格类型检查、`public/app.js` 语法检查、`demo:mock` 全景剧本（16/16）与核心离线单测集（163/163），共 **179/179 项检查**，全程零外网调用。

---

## 4. 作为微内核 SDK 被上层 Agent 框架集成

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

engine.startIntent('并行检索核心模块设计并整理架构摘要', 400);
await engine.waitForQuiescence(90_000);

const boardSnapshot = engine.exportBlackboard();
detach();
await devtools.close();
```

---

## 5. 目录结构

- `src/index.ts`：微内核公共 SDK 导出入口（`flux-mind`）。
- `src/types.ts`：短命念头、异步工具接力、热力学账本、Trace 事件与 WS 协议类型契约。
- `src/engine.ts`：`FluxEngine` 平权一步即焚调度器（3 大内核原语、`ToolRunner` 异步批次自动接力、热力学能量守恒、`killThought` 定点拍死与 `Epoch` 写护栏）。
- `src/blackboard.ts`：分层保真半衰期代谢黑板（当跳置顶无损、环境历史 `tool_result` 自动降噪、永驻蓝图锚点与快照导入导出）。
- `src/gate.ts` / `src/resonance.ts` / `src/tools.ts`：`SurfaceGate` 自适应 300ms 防抖合并闸门、`ResonanceEngine` 跨分支联想唤醒、抽象 `ToolRegistry` 及 256 篇容量内存虚拟画布与防 SSRF 摘要工具。
- `src/llm.ts`：零外部依赖四大原生协议流式适配器与全景 Mock 模拟器。
- `src/server.ts`：可独立启动或经 `flux-mind/devtools` 挂载外部引擎的实时遥测 WebSocket 服务。
- `public/`：零打包依赖的 Flux-Mind Studio 三栏遥测控制台（半透明活跃念头脉冲与定点拍死 / 一步即焚工具接力 SVG 拓扑图 / 黑板记忆手术、虚拟画布与实时 Trace）。

---

## 6. 许可协议 (License)

本项目基于 **[MIT + NO CLAUDE License (MITNC-1.0)](./LICENSE)**（`SPDX-License-Identifier: LicenseRef-MITNC-1.0`）发布。
