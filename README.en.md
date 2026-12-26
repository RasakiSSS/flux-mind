# flux-mind

[![Version](https://img.shields.io/badge/version-3.0.0-0969da?style=flat-square)](./package.json) ![Node.js](https://img.shields.io/badge/node-%3E%3D20-339933?style=flat-square&logo=nodedotjs&logoColor=white) ![TypeScript](https://img.shields.io/badge/TypeScript-5.7_%C2%B7_ESM-3178c6?style=flat-square&logo=typescript&logoColor=white) ![Runtime Deps](https://img.shields.io/badge/deps-ws_only-0e8a16?style=flat-square) ![Protocols](https://img.shields.io/badge/protocols-OpenAI_%C2%B7_Anthropic_%C2%B7_Gemini-7c3aed?style=flat-square) ![Tests](https://img.shields.io/badge/tests-179%2F179_passing-2da44e?style=flat-square) [![License: MITNC-1.0](https://img.shields.io/badge/license-MIT_%2B_NO_CLAUDE-d97706?style=flat-square)](./LICENSE) [![declauded](https://raw.githubusercontent.com/delip/declauded/main/declauded.svg)](https://github.com/delip/declauded)

[简体中文](./README.md) | **English**

> A peer-to-peer stream-of-consciousness agent runtime microkernel for TypeScript and Node.js (v3.0.0). Every Thought is strictly 1-step ephemeral, tool calls act as zero-blocking asynchronous relays, thermodynamic energy conservation prevents runaway recursion without rigid `maxSteps`, and mid-flight user impulses steer active waves without aborting.

`flux-mind` is strictly domain-agnostic: external tools (filesystem, shell, search, MCP) are supplied by the host framework. It ships with **Flux-Mind Studio DevTools**, a bundler-free visual telemetry console that runs standalone or attaches to any live engine.

---

## 1. Core Philosophy: No Master Agent, No Sub-Agents

Conventional agent frameworks mirror corporate hierarchies: a long-lived master coordinator blocks on tool calls or suspends at `join` barriers waiting for sub-agents, accumulating tens of thousands of tokens of stale scratchpad logs until context rots—and forcing a destructive `Abort` whenever the user adds a new constraint mid-run.

Human stream of consciousness has no central manager. `flux-mind v3.0` places the user and a stream of short-lived, equal **Thoughts** on a single shared timeline:

1. **Peer-to-Peer Equality & Strictly 1-Step Ephemeral Thoughts**
   - `v3.0` eliminates `coordinator / worker` roles, multi-step coroutines, `fork / die / join` barriers, snapshot archives, and parent-owned child lifecycles.
   - Every Thought runs **at most one stateless native LLM inference** (`[system, user] -> [assistant]`), then **immediately dissolves (`THOUGHT_DIE`)**, freeing its concurrency slot and private scratchpad. Any successor Thoughts it sparked continue living independently with their allocated energy, holding 100% equal authority to update `plan_anchor`, `spawn` further Thoughts, dispatch tools, or speak through `surface`.
   - The kernel exposes **only 3 syscalls**: `write_board` (distill facts or update blueprints), `spawn` (spark 1 sequential successor or N parallel branches), and `surface` (speak to the user through `SurfaceGate`).
2. **Tool Call = Asynchronous Automatic Relay (`Tool-as-Relay`, Zero Blocking Coroutines)**
   - External tools registered in `ToolRegistry` remain first-class native `tool_calls` (non-invasively augmented with optional `onResultFocus` and `allocatedEnergy` hints that are stripped before `tool.execute`).
   - Once `Thought #A` dispatches external tool call(s), **`#A` immediately dissolves before I/O finishes** (`0` active thought slots and `0` message history bytes held during async I/O). `ToolRunner` executes the batch asynchronously (with single-flight read deduplication), writes `tool_result` entries to the Blackboard, and **automatically spawns successor `Thought #B`** with the remaining relay energy—even if the model omitted `onResultFocus`.
   - Because every inference is a pure 1-turn request sharing an identical `system + tools` prefix, all four native protocols avoid multi-turn `thinking` signature / `thoughtSignature` replay fragility while naturally maximizing provider Prefix KV Cache hits.
3. **Tiered Blackboard Fidelity: Permanently Ultra-Low Context Watermark**
   - **Lossless Immediate Relay**: `ToolRunner` pins `#A`'s settled `tool_result` entry IDs (and any multimodal `ContentPart[]`) directly onto `#B`, delivering 100% untruncated output to the immediate consumer.
   - **Ambient Noise Damping**: For subsequent non-pinned Thoughts (`#C, #D...`), `Blackboard.getSlice()` projects oversized historical `tool_result` entries as compact head/tail excerpts (default `1600` chars) alongside exponential half-life salience decay, keeping distilled `fact / decision / conclusion / plan_anchor` entries on top and bounding prompt size across 10 or 100 hops.
4. **Thermodynamic Energy Conservation (No `maxSteps` Bureaucracy)**
   - **Base Metabolism**: Every Thought pays a fixed inference cost $C_{\text{think}} = 10$, leaving $E_{\text{rem}} = E_{\text{in}} - C_{\text{think}}$.
   - **Split Conservation**: Outgoing `spawn` and tool-relay allocations obey $\sum E_{\text{child}} \le E_{\text{rem}}$ (auto-shared when omitted so a 1-to-1 sequential relay inherits 100% of $E_{\text{rem}}$; scaled proportionally if over-allocated). Disciplined sequential work pays only **linear** energy ($E = 400$ sustains ~40 hops), whereas reckless parallel fan-out decays **geometrically** and naturally extinguishes below $E_{\text{min}} = 10$ (`ENERGY_DROP`) within 2–3 levels.
   - Host SDKs may still opt into `unlimitedEnergy: true` (guarded by `maxRelayDepth`).
5. **Full-Duplex `Epoch` Steering, Adaptive 300ms `SurfaceGate` Merge & Surgical `killThought`**
   - **Non-Destructive Mid-Flight Steering (`Epoch++`)**: User input during active reasoning increments `epoch`, writes a `salience = 1.0` `user_impulse`, and injects fresh energy without aborting in-flight work. Finishing old-epoch Thoughts still contribute objective `write_board` facts, their `spawn` / tool-relay successors automatically refresh to `currentEpoch` to turn smoothly on the next hop, stale `effect: "write"` tools are intercepted (`TOOL_BLOCKED_STALE_WRITE`) into a fresh-epoch review Thought, and stale `surface` attempts are blocked (`stale_epoch`).
   - **Adaptive `SurfaceGate`**: Passes in **0ms** when no concurrent sibling Thoughts are active; opens a `300ms` micro-merge window during parallel waves so near-simultaneous similar conclusions merge cleanly into the highest-increment output (`debounced_merged`), backed by an `8s` sliding dedup window.
   - **Implicit Convergence & Surgical Termination**: When active Thoughts spend their energy or stop spawning/calling tools, queues hit zero (`ENGINE_QUIESCENT`) while the Blackboard stays warm. Call `engine.killThought(id)` (or click `✕` on any ripple in Studio) to assassinate a single runaway branch without disturbing sibling Thoughts.
6. **Four Native Wire Adapters, Full Reasoning Tiers & Multimodal Pointers**
   - Zero-SDK `fetch` + `ReadableStream` SSE adapters for `openai-chat`, `openai-responses`, `anthropic`, and `gemini`, supporting `reasoningEffort` (`off` default + `low | medium | high | xhigh | max` + custom budgets), `engine.onStream` live `surface_preview`, and Base64-free `AssetRef` Blackboard pointers.

---

## 2. Architecture Flow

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

## 3. Quick Start & Standalone Studio

Requires Node.js >= 20 (`ws` is the sole runtime dependency).

```bash
npm install
npm run server
```

Open `http://localhost:3210/`:
- **Mock Panorama (no API key required)**: Watch the initial spark anchor a blueprint, fan out parallel peer Thoughts, and dissolve after 1 hop; observe single-flight `TOOL_DEDUP`, async `Tool-as-Relay` waking successor Thoughts, mid-flight `Epoch++` stale-write interception, and cross-branch `Resonance` convergence.
- **Live Mode & 256-Doc Virtual Canvas**: Copy `.env.example` to `.env`, configure any of the 4 protocols, and switch to `Live` (defaults to `400` thermodynamic energy with `150 / 400 / 1000 / ∞` presets, reasoning effort tiers, semi-transparent live Thought ripples with one-click `✕` branch kill, and a 256-document GFM Markdown Virtual Canvas via `list/read/write/delete_workspace_doc` + SSRF-hardened `fetch_url_excerpt`). Or run `npm run demo:live` for terminal streaming (`/board`, `/docs`, `/kill <id>`, `/stop`).

### Build & Deterministic Offline Verification

```bash
npm test
```

Compiles `dist/`, runs strict TypeScript typechecking, checks `public/app.js` syntax, and runs both `demo:mock` (16/16) and the offline unit test suite (163/163) — **179/179 checks** with zero network calls.

---

## 4. Embedding as an SDK Microkernel

```ts
import { FluxEngine, ToolRegistry, createLLMProvider } from 'flux-mind';
import { createFluxServer } from 'flux-mind/devtools';

const tools = new ToolRegistry();
tools.register({
  name: 'search_docs',
  description: 'Search the knowledge base',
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

engine.startIntent('Search core modules in parallel and synthesize an architectural brief.', 400);
await engine.waitForQuiescence(90_000);

const boardSnapshot = engine.exportBlackboard();
detach();
await devtools.close();
```

---

## 5. Project Structure

- `src/index.ts`: Public SDK exports (`flux-mind`).
- `src/types.ts`: Contracts for 1-step Thoughts, async tool relays, thermodynamic energy ledger, traces, and WebSocket messages.
- `src/engine.ts`: `FluxEngine` peer scheduler (3 syscalls, coalesced `ToolRunner` async relays, thermodynamic energy laws, surgical `killThought`, and `Epoch` stale-write guard).
- `src/blackboard.ts`: Tiered-fidelity metabolic Blackboard (lossless pinned relays, ambient `tool_result` excerpting, exponential half-life decay, persistent `plan_anchor`, and snapshot import/export).
- `src/gate.ts` / `src/resonance.ts` / `src/tools.ts`: Adaptive 300ms `SurfaceGate`, associative `ResonanceEngine`, `ToolRegistry`, 256-doc `InMemoryWorkspace`, and SSRF-safe `fetch_url_excerpt`.
- `src/llm.ts`: Zero-dependency native streaming adapters for OpenAI Chat, OpenAI Responses, Anthropic Messages, and Gemini API, plus the deterministic Mock simulator.
- `src/server.ts`: Standalone & attachable (`flux-mind/devtools`) real-time WebSocket telemetry server.
- `public/`: Bundler-free 3-column Flux-Mind Studio console (semi-transparent active Thought ripples with per-branch kill, live SVG relay DAG, Blackboard memory surgery, Virtual Canvas, and trace inspector).

---

## 6. License

Released under the **[MIT + NO CLAUDE License (MITNC-1.0)](./LICENSE)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`).
