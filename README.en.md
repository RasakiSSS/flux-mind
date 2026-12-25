# flux-mind

[![Version](https://img.shields.io/badge/version-2.3.0-0969da?style=flat-square)](./package.json) ![Node.js](https://img.shields.io/badge/node-%3E%3D20-339933?style=flat-square&logo=nodedotjs&logoColor=white) ![TypeScript](https://img.shields.io/badge/TypeScript-5.7_%C2%B7_ESM-3178c6?style=flat-square&logo=typescript&logoColor=white) ![Runtime Deps](https://img.shields.io/badge/deps-ws_only-0e8a16?style=flat-square) ![Protocols](https://img.shields.io/badge/protocols-OpenAI_%C2%B7_Anthropic_%C2%B7_Gemini-7c3aed?style=flat-square) ![Tests](https://img.shields.io/badge/tests-93%2F93_passing-2da44e?style=flat-square) [![License: MITNC-1.0](https://img.shields.io/badge/license-MIT_%2B_NO_CLAUDE-d97706?style=flat-square)](./LICENSE) [![declauded](https://raw.githubusercontent.com/delip/declauded/main/declauded.svg)](https://github.com/delip/declauded)

[简体中文](./README.md) | **English**

> A peer-to-peer agent runtime microkernel for TypeScript and Node.js (v2.3.0). Fibers sprint under an advertised 1-step action budget with an implicit fallback settlement step, actively self-fork or hand off cleanly on release, stream reasoning across four native protocols, and accept mid-flight steering without blocking.

`flux-mind` is domain-agnostic. The host agent framework supplies all external tools, including filesystem access and application-specific operations. **Flux-Mind Studio DevTools** is a visual debugger that attaches to a running engine and requires no bundler.

---

## 1. Core Design

A long-lived agent loop can block input while the parent awaits a child. As logs accumulate, they crowd useful context out of the prompt. Discarding the entire history after each step breaks Prefix KV Cache reuse and loses the reasoning that connects a tool result to the next decision.

`flux-mind v2.3` uses a peer-to-peer execution model built on native `messages[]` and `tool_calls`.

1. **Advertised 1-step sprint + implicit fallback step, with local scratchpad GC**
   - **One-shot discipline by default.** The default physical limit is `2` steps, while the step-1 envelope advertises `maxSteps: 1` so models act immediately instead of wasting step 1 clearing their throat. Tool-free answers and dispatches finish in 1 step; a single external tool call automatically enters the implicit fallback settlement step to read `tool_result` and close cleanly within one node. Parents can still grant higher explicit `maxSteps` via `spawn({ maxSteps })` for heavy workers.
   - **Private scratchpad GC.** While running, historical prefixes remain byte-identical for Prefix KV Cache reuse; upon release, the live scratchpad is cleared immediately and only distilled findings remain on the shared Blackboard.
2. **Peer-to-peer speaking rights and clean handoff**
   - `spawn` returns in 0ms. A parent can keep running alongside children, wait via `die({ joinFibers })`, or release immediately with `die()` to hand off the floor.
   - **No rigid royal lineage.** Any Fiber is eligible to speak (`surface`) and anchor plans unless it is currently supervised by an active parent, awaited by an active `PendingJoin`, or spawned with `silent: true`. When a speaker releases without `joinFibers`, surviving successors naturally take over speaking rights, and subsequent user turns automatically fork the **last Fiber that actually surfaced to the user (`lastSurfacedFiberId`)**.
3. **Zero suspended state, a bounded LRU snapshot archive, and on-demand `fork`**
   - A Fiber is either running or released. Eliminating `sleep` and `wake` prevents parents from tying up every slot while waiting for children. Idle workers cannot keep the engine from reaching quiescence, and there are no wake-up timers or background supervisors to accumulate.
   - On release, the engine archives the frozen `messages[]` prefix in `releasedPool`. This bounded archive evicts the least recently used snapshots. Snapshots consume no execution slots and need no timers. One-shot probes can opt out with `die({ keepSnapshot: false })`.
   - Four triggers create a new Fiber from a snapshot and emit `FIBER_FORK`.
     - **Join completion (`join_completed`).** After spawning children, the parent calls `die({ joinFibers })` to free its slot immediately. Once all children finish, the engine clones the parent's frozen prefix and appends their results. A new Fiber synthesizes the answer.
     - **Conversation continuation (`user_continuation`).** A Fiber that needs confirmation or feedback can call `surface` followed by `die`, allowing the engine to reach `ENGINE_QUIESCENT`. The next user turn automatically forks the latest mainline snapshot. The full prefix remains eligible for KV cache reuse, and the conversation continues without repeated summaries.
     - **Parallel branches from a shared prefix (`explicit_fork`).** Any running Fiber can call `fork({ fromFiberId, focusPrompt })` to branch from a released Fiber's snapshot. Parallel branches share the cached prefix and maintain independent scratchpads.
     - **Active self-fork (`self_fork`) and context compaction.** Passive runaway auto-relays are removed. When a Fiber needs more steps with its clean draft, it actively calls `fork({ focusPrompt })` (omitting `fromFiberId` forks itself, resets steps, releases the old Fiber, and transfers any parent `pendingJoins` registration to the successor); if its draft is polluted, it distills lessons via `write_board` and calls `spawn + die({ keepSnapshot: false })` for a clean-slate handoff. When accumulated context exceeds `maxForkContextChars`, forks automatically compact through the Blackboard.
4. **Prefix KV Cache preservation and the mid-flight `Epoch` write guard**
   - **Metabolic `Blackboard`.** Entries decay exponentially according to a half-life. A `plan_anchor` preserves long-term plans without decay, and `supersedes` explicitly retires earlier entries. The board automatically records `surface_log` and `system_error` entries. Use `exportState` and `importState` to persist and restore snapshots.
   - **Tail deltas.** Before each subsequent step, the engine uses a monotonic `writeSeq` cursor to identify new entries from sibling Fibers. It appends those entries and any new user input to the message tail, leaving the historical prefix intact.
   - **Full-duplex steering and stale-write prevention.** New user input increments the epoch (`epoch++`) without interrupting in-flight inference. Between steps, if `observedEpoch < currentEpoch`, the engine blocks every external tool call marked `effect: "write"` and emits `TOOL_BLOCKED_STALE_WRITE`. It injects the latest instructions so the Fiber can change course with its existing scratchpad.
5. **Dual-track energy control, non-destructive `engine.stop()`, and zero-dependency multimodal pass-through**
   - **Energy and cancellation.** Live mode defaults to `unlimitedEnergy`. A finite budget can cap runaway branching. Calling `engine.stop()` or clicking `⏹ 掐断` in Studio uses `runGeneration` fencing to cancel in-flight inference and tool calls and invalidate pending join triggers within milliseconds. Blackboard memory, archived snapshots, and delivered messages survive the stop. Send another message to resume.
   - **Multimodal input (`ContentPart[]` and `AssetRef`).** Images, audio clips, and `asset://id` handles resolved through `resolveAsset` pass directly into the Fiber's private scratchpad. The microkernel needs no codec libraries. The public `Blackboard` strips raw Base64 payloads and keeps only lightweight `AssetRef` pointers. A one-shot vision probe can call `die({ keepSnapshot: false })` to discard its entire visual token context on completion.
6. **Four native LLM wire adapters, unified reasoning effort, and full-duplex SSE cognitive streaming**
   - Each adapter uses native `fetch` and `ReadableStream` to parse server-sent events (SSE) without a provider SDK. Select one through `createLLMProvider({ protocol, reasoningEffort, stream })`.
     - `OpenAICompatProvider` (`openai-chat`) calls `/chat/completions`.
     - `OpenAIResponsesProvider` (`openai-responses`) calls `/responses`.
     - `AnthropicMessagesProvider` (`anthropic`) calls `/v1/messages`, merges consecutive `tool_result` blocks, and round-trips `thinking` blocks and their `signature` values intact.
     - `GeminiProvider` (`gemini`) calls `:generateContent` or `:streamGenerateContent?alt=sse`, sanitizes schemas, and round-trips `thoughtSignature` unchanged.
   - **Unified `reasoningEffort` (`off` default + `low | medium | high | xhigh | max` + custom `More reasoning...`).** Defaults to `off` (omitting all reasoning fields on wire). Active tiers pass straight through to OpenAI Chat `reasoning_effort` and Responses `reasoning.effort`, and map to Anthropic `thinking.budget_tokens` (up to `32000` for `max`, or custom numeric budgets) and Gemini 2.5 `thinkingBudget` (`32768` for `max` or custom numeric budgets) / Gemini 3 `thinkingLevel`, failing explicitly on unsupported values without silent downgrades.
   - **Full-duplex streaming (`engine.onStream`).** The engine forwards `reasoning` and direct reply `text` deltas as they arrive. It also incrementally decodes the JSON arguments of a streaming `surface` call, emitting `surface_preview` deltas for display before the call completes. Click `⏹ 掐断` to cut off the active stream within milliseconds.

---

## 2. Architecture Flow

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

## 3. Quick Start & Standalone DevTools

Use Node.js 20 or later for native `fetch` support. The only runtime dependency is `ws`.

```bash
npm install
npm run server
```

Open [Flux-Mind Studio](http://localhost:3210/) and choose a mode.

- **Mock mode (slow-motion walkthrough, no API key required).** Click Start to watch the coordinator spawn parallel probes, collect metrics, and immediately free its slot (`📦 快照可Fork`). The probes continue independently, using single-flight tool calls to verify findings over multiple steps. Click a prompt chip mid-run to increment the epoch and see the engine block stale writes between steps and redirect the probes. Once all probes finish, the engine clones the coordinator's frozen prefix (`🧬 汇聚 Fork`) to synthesize and deliver the results.
- **Live mode (streaming chat & zero-disk sandbox workspace).** Copy `.env.example` to `.env`. Set `LLM_PROTOCOL` to `openai-chat`, `openai-responses`, `anthropic`, or `gemini`. Configure `LLM_API_KEY` and `LLM_MODEL`, and optionally set `LLM_REASONING_EFFORT`. Run `npm run server` and select `Live`. The top bar lets you switch protocols, adjust reasoning effort, toggle streaming, and toggle the **Sandbox Tools** suite (`list/read/write_workspace_doc` in-memory virtual canvas + SSRF-hardened `fetch_url_excerpt`, rendered live in the right-hand **Virtual Canvas** GFM Markdown tab without touching your disk). Paste images with `Ctrl+V`, send mid-flight steering instructions to see `Epoch` stale-write guards block obsolete `write_workspace_doc` calls live, or click `⏹ 掐断` to stop. For full-duplex streaming in the terminal, run `npm run demo:live` (includes `/docs`).

### Build and run the deterministic suite offline

```bash
npm test
```

The command builds the ESM SDK in `dist/`, runs the TypeScript type checker, checks the syntax of `public/app.js`, then runs the `demo:mock` walkthrough (10/10) and the `test:v2` core suite (83/83) in sequence. Together the two suites cover **93/93 checks** without external network calls.

---

## 4. Using as an SDK Microkernel

From your agent framework's repository, run `npm install ../flux-mind` or `npm install github:RasakiSSS/flux-mind`. The `prepare` script builds `dist/*.js` and the corresponding `.d.ts` declarations automatically.

The microkernel ships without application-specific tools. Register your own filesystem, shell, or MCP tools and attach Studio DevTools to the same engine.

```ts
import { FluxEngine, ToolRegistry, createLLMProvider } from 'flux-mind';
import { createFluxServer } from 'flux-mind/devtools';

const tools = new ToolRegistry();
tools.register({
  name: 'search_docs',
  description: 'Search the knowledge base for documents',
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
  protocol: 'openai-responses', // or 'openai-chat' | 'anthropic' | 'gemini'
  reasoningEffort: 'medium',
  stream: true,
  instructions: 'You are a domain expert working within the host framework. For complex tasks, spawn child Fibers to work in parallel.',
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

engine.startIntent('Search in parallel and summarize the key architectural decisions.');
await engine.waitForQuiescence(90_000);

// Optional: export a Blackboard snapshot to save to disk and restore later.
const snapshot = engine.exportBlackboard();
detach();
await devtools.close(); // Closing DevTools leaves the host engine intact.
```

---

## 5. Project Structure

- `src/index.ts` exports the public `flux-mind` SDK.
- `src/types.ts` defines the contracts for elastic Fibers, native `ChatMessage` and `LLMToolCall` objects, Blackboard snapshots, trace events, and the WebSocket protocol.
- `src/engine.ts` implements the `FluxEngine` scheduler and its five system calls. It handles non-blocking `spawn`, the bounded snapshot archive, all four `fork` triggers, tail deltas, single-flight execution in `ToolRunner`, and the between-step `Epoch` write guard.
- `src/blackboard.ts` implements the metabolic Blackboard, including the `writeSeq` cursor, half-life decay, persistent `plan_anchor` entries, and snapshot import and export.
- `src/gate.ts`, `src/resonance.ts`, and `src/tools.ts` implement the `SurfaceGate` output filter, the `ResonanceEngine` for triggering related work, the `ToolRegistry` abstraction, and the standalone Live in-memory sandbox tools (`InMemoryWorkspace` and `createLiveDemoTools`).
- `src/llm.ts` contains the four dependency-free wire adapters (`OpenAICompatProvider`, `OpenAIResponsesProvider`, `AnthropicMessagesProvider`, and `GeminiProvider`), the `createLLMProvider` factory, the SSE parser, and the streaming mock simulator.
- `src/server.ts` provides the real-time WebSocket telemetry server. It can run standalone or attach to a host engine through `flux-mind/devtools`.
- `src/demo-mock.ts`, `src/demo-live.ts`, and `src/test-v2.ts` provide the slow-motion walkthrough, the full-duplex terminal client, and the offline automated test suite, respectively.
- `public/` contains the three-pane Flux-Mind Studio console, which requires no bundler. It combines full-duplex chat and a stop control, an SVG graph of multi-step execution and snapshot forks, and a right-hand Blackboard editor, Virtual Canvas viewer, and live trace panel.

---

## 6. License

This project is released under the **[MIT + NO CLAUDE License (MITNC-1.0)](./LICENSE)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`).
