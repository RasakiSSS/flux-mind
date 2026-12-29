# flux-mind

[![Version](https://img.shields.io/badge/version-3.0.0-0969da?style=flat-square)](./package.json) ![Node.js](https://img.shields.io/badge/node-%3E%3D20-339933?style=flat-square&logo=nodedotjs&logoColor=white) ![TypeScript](https://img.shields.io/badge/TypeScript-5.7_%C2%B7_ESM-3178c6?style=flat-square&logo=typescript&logoColor=white) ![Runtime Deps](https://img.shields.io/badge/deps-ws_only-0e8a16?style=flat-square) ![Protocols](https://img.shields.io/badge/protocols-OpenAI_%C2%B7_Anthropic_%C2%B7_Gemini-7c3aed?style=flat-square) ![Tests](https://img.shields.io/badge/tests-252%2F252_passing-2da44e?style=flat-square) [![License: MITNC-1.0](https://img.shields.io/badge/license-MIT_%2B_NO_CLAUDE-d97706?style=flat-square)](./LICENSE) [![declauded](https://raw.githubusercontent.com/delip/declauded/main/declauded.svg)](https://github.com/delip/declauded)

[简体中文](./README.md) | **English**

> An agent runtime microkernel for TypeScript and Node.js built around stateless single-step nodes, asynchronous tool relays, and a shared blackboard (v3.0.0).

`flux-mind` is domain-agnostic: host applications register their own tools through `ToolRegistry`. It includes **Flux-Mind Studio**, a bundler-free web debugger that runs standalone or attaches to an existing engine instance.

---

## 1. Core Architecture

`flux-mind v3.0` replaces long-lived multi-turn coordinator loops and `fork / join` barriers with equal, stateless **single-step nodes (`Thought`)**:

1. **Single-Step Peer Nodes**
   - Every node runs a single stateless model call (`[system, user] -> [assistant]`) and immediately releases its concurrency slot and local message buffer. There is no coordinator/worker hierarchy: any node can update `plan_anchor`, `spawn` follow-up nodes, invoke external tools, or emit output via `surface`.
   - The kernel exposes 3 syscalls: `write_board`, `spawn`, and `surface`.
   - Supports per-thought physical constraints (`ThoughtConstraints`: `allowSurface`, `allowedTools`, `maxSliceEntries`, and `maxTokens` with monotonic narrowing and runtime enforcement), same-epoch fan-out (`engine.spawnThought`), and per-thought heterogeneous routing (`resolveProvider(packet)` to route atomic probes and final synthesis to different models or budgets).
2. **Asynchronous Tool Relays (`Tool-as-Relay`)**
   - Registered tools are exposed as native `tool_calls` (non-invasively augmented with optional `onResultFocus`, stripped before `tool.execute`).
   - A node exits and frees its slot as soon as it submits tool calls (`0` active node slots held during async I/O). Once `ToolRunner` (with single-flight read deduplication and TTL caching) finishes the batch and writes `tool_result` entries to the blackboard, it automatically enqueues a successor node carrying those results.
   - Because every call is a 1-turn request with an identical `system + tools` prefix, requests naturally hit provider Prefix KV Caches and avoid multi-turn `thinking` signature replay issues.
3. **Tiered Blackboard Context**
   - Direct relay successors receive untruncated `tool_result` entries (and multimodal `ContentPart[]`) via `pinnedEntryIds`.
   - Unpinned historical `tool_result` entries are projected as bounded head/tail excerpts (default `1600` chars) and ranked with exponential half-life decay so prompt size stays bounded over long chains.
4. **Per-Turn Depth Budgets & Priority Scheduling**
   - Inside the kernel, energy acts as a decentralized compute token that unifies **queue priority** and **branch lifetime**: the scheduler dequeues highest `energy` first (breaking ties by newer `epoch`, then FIFO), so critical paths and fresh user updates naturally preempt low-priority background branches.
   - Each inference deducts `cThink` (default `10`), and $E_{\text{rem}} = E_{\text{in}} - C_{\text{think}}$ is conserved automatically: a sole continuation inherits 100% of $E_{\text{rem}}$; for parallel branches, models only pick coarse-grained `priority` (`high | normal | low`, `4:2:1` weights, default `normal`) without mental arithmetic. Branches below `eMin` (default `10`) are pruned automatically.
   - Budgets default to **per-turn depth presets** (`DEPTH_BUDGETS`: `quick: 30` / `standard: 100` / `deep: 250` / `long: 400`) with no artificial cross-turn session cap; host applications can still pass an optional `maxSessionEnergy` safety cap or opt into `unlimitedEnergy: true` (bounded by `maxRelayDepth`).
5. **Mid-Run Updates (`Epoch` Concurrency) & Output Filtering (`SurfaceGate`)**
   - New user input during execution increments `epoch`, writes a high-priority `user_impulse`, and enqueues a new node without aborting in-flight work. Finishing old-epoch nodes can still record objective facts, and their spawned/relayed successors automatically adopt the latest `epoch`; stale `effect: "write"` tools are blocked (`TOOL_BLOCKED_STALE_WRITE`) and routed to a fresh-epoch review node, and stale `surface` calls are dropped (`stale_epoch`).
   - `SurfaceGate` delivers outputs in 0ms when no sibling nodes are active, and opens a `300ms` merge window during concurrent execution to deduplicate similar parallel outputs (`debounced_merged`).
   - Call `engine.killThought(id)` to cancel an individual queued/running node or pending tool relay without affecting sibling branches.
6. **Four Native Streaming Adapters, Multimodal Refs & Session Archives**
   - Uses native `fetch` + `ReadableStream` for `openai-chat`, `openai-responses`, `anthropic`, and `gemini`, supporting `reasoningEffort` (`off` default, `low | medium | high | xhigh | max`, and custom values), `engine.onStream` incremental deltas, and Base64-free `AssetRef` blackboard pointers.
   - Includes a zero-dependency PKZIP session archiver (`engine.exportSession()` / `importSession()`, `encodeSessionArchiveZip()` / `decodeSessionArchiveZip()`, packing `manifest.json`, `main.jsonl`, `blackboard.jsonl`, `traces.jsonl`, `nodes/*.jsonl`, and `workspace/*`) for lossless state restoration and seamless continuation, plus native import compatibility for `allmind-session-archive` `.zip` files in Studio.

---

## 2. Execution Flow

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

## 3. Quick Start

Requires Node.js >= 20 (`ws` is the sole runtime dependency).

```bash
npm install
npm run server
```

Open `http://localhost:3210/`:
- **Mock Mode**: Runs offline without an API key, demonstrating parallel probes, single-flight read deduplication, async tool relays, mid-run `Epoch` write interception, and rule-based convergence.
- **Live Mode**: Copy `.env.example` to `.env`, configure any supported provider, and switch to `Live` (select protocol, reasoning effort, and per-turn depth budget `30 / 100 / 250 / 400 / custom / unlimited`; includes optional in-memory workspace tools `list/read/write/delete_workspace_doc` up to 256 files and SSRF-protected `fetch_url_excerpt`, plus header **Export / Import** `.zip` session buttons compatible with `ALLMIND` archives). Or run `npm run demo:live` for terminal interaction (`/status`, `/board`, `/docs`, `/kill <id>`, `/stop`).

### Build & Offline Verification

```bash
npm test
```

Compiles `dist/`, runs strict TypeScript typechecking, checks `public/app.js` syntax, and runs `demo:mock` (16/16) plus the offline unit test suite (236/236) — **252/252 checks** with zero network calls.

---

## 4. SDK Usage

```ts
import { FluxEngine, ToolRegistry, createLLMProvider } from 'flux-mind';
import { createFluxServer } from 'flux-mind/devtools';

const tools = new ToolRegistry();
tools.register({
  name: 'search_docs',
  description: 'Search documentation',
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

engine.startIntent('Search core modules in parallel and summarize the architecture.', { depth: 'deep' });
await engine.waitForQuiescence(90_000);

const boardSnapshot = engine.exportBlackboard();
detach();
await devtools.close();
```

---

## 5. Project Structure

- `src/index.ts`: Public SDK entry point.
- `src/types.ts`: Types for nodes, tool relays, energy ledger, trace events, and WebSocket messages.
- `src/engine.ts`: `FluxEngine` single-step scheduler, `ToolRunner` async relays, energy accounting, `killThought`, and `Epoch` write guard.
- `src/blackboard.ts`: Shared blackboard with half-life decay, tiered `tool_result` excerpting, and snapshot import/export.
- `src/gate.ts` / `src/resonance.ts` / `src/tools.ts`: `SurfaceGate` output filtering/merging, `ResonanceEngine` rule triggers, `ToolRegistry`, 256-file in-memory workspace, and SSRF-safe URL excerpt tool.
- `src/llm.ts`: Native streaming adapters for all four protocols and the deterministic mock provider.
- `src/session.ts`: Zero-dependency PKZIP session archive codec (`flux-mind` and `ALLMIND` archive import, with path-traversal and zip-bomb guards).
- `src/server.ts`: Standalone and attachable (`flux-mind/devtools`) WebSocket telemetry server with `/api/session/export` and `/api/session/import`.
- `public/`: Bundler-free Flux-Mind Studio web UI (dialogue, SVG execution graph & node inspector, blackboard, workspace, and event log).

---

## 6. License

Released under the **[MIT + NO CLAUDE License (MITNC-1.0)](./LICENSE)** (`SPDX-License-Identifier: LicenseRef-MITNC-1.0`).
