# Systems Programming Repository — Agent Guide (`AGENTS.md`)

## 1. Repository Purpose & Philosophy

This repository is a **step-by-step Systems Programming curriculum and implementation suite** built with **increasing complexity**. Every systems concept is engineered from fundamental primitives rather than relying on high-level framework abstractions, allowing deep exploration of concurrency, synchronization, memory management, scheduling, I/O, and distributed primitives.

---

## 2. Mandatory Repository Rules for Agents

Whenever an AI Agent creates a new project or evolves an existing project in this repository, the following invariants **must** be strictly maintained:

### Rule 1: Dual-Language Parity (`C#` and `Rust`)
Every project **must** be implemented in **both C# and Rust**:
- **`csharp/`**: Modern .NET implementation focusing on low-level concurrency primitives (`Monitor`, `SpinLock`, `Interlocked`, `Thread`, `Memory<T>`, sockets, etc. appropriate to the stage) plus an automated test project (`dotnet test`) and runnable demo (`dotnet run`).
- **`rust/`**: Idiomatic, safe (or carefully scoped `unsafe` when building raw primitives) Rust implementation using `std::sync`, `std::thread`, etc., with built-in unit/integration tests (`cargo test`) and a runnable binary (`cargo run`).
- Both implementations must share equivalent architectural semantics, edge-case handling, and verification scenarios.

### Rule 2: Incremental Step-by-Step Evolution
Projects are not static snapshots—they are built **1 step at a time** with increasing complexity:
- Start with a clean, rock-solid foundational step (Step 1).
- Each subsequent step introduces one well-defined systems challenge (e.g., timeouts/backpressure, priority scheduling, cancellation, work-stealing, lock-free ring buffers, metrics/telemetry).
- Never skip steps or lump unrelated architectural leaps together unless explicitly requested by the user.
- Every step must keep all previous tests green and add focused tests for the new behavior.

### Rule 3: Required Documentation Per Project (`AGENTS.md` and `README.md`)
Every project directory (`<NN>-<project-slug>/`) **must** contain two living documents that are updated at every step:

1. **`AGENTS.md` (For AI Agents)**
   - **Project Overview & Systems Goals**: What primitive/system is being built and what invariants must hold.
   - **Architecture & Implementation Details**: Deep technical breakdown of both the C# and Rust implementations (synchronization protocols, lock ordering, state machines, memory/ownership models, thread lifecycles, callback safety).
   - **Evolution History & Roadmap**: What steps have been implemented so far, what changed in each step, and the technical blueprint for upcoming steps so any future agent can seamlessly pick up the next step.
   - **Verification Commands**: Exact commands to build, test, and run both implementations.

2. **`README.md` (For Human Users)**
   - **Current State of the Project**: Clear summary of what is currently implemented, how it works conceptually, and code walkthroughs for both C# and Rust.
   - **How to Run & Test**: Quick-start commands for both languages.
   - **Step-by-Step Evolution Guide**: A clear guide showing the current step and explaining how the user can evolve the project **1 step at a time** (what each next step teaches, what problem it solves, and how to prompt/implement it).

---

## 3. Repository Structure

```text
Systems/
├── AGENTS.md                        # Repo-level rules & workflow for Agents (this file)
├── README.md                        # Repo-level overview & project index for Users
└── 01-concurrent-worker-pool/       # Project 01: Fixed-Size Concurrent Worker Pool
    ├── AGENTS.md                    # Agent design, implementation & evolution spec
    ├── README.md                    # User guide, current state & step-by-step evolution
    ├── csharp/                      # C# (.NET) implementation + tests + demo
    └── rust/                        # Rust (Cargo) implementation + tests + demo
```

---

## 4. Workflow for Adding or Evolving a Step

When asked to implement a new project or evolve an existing project to the next step:
1. **Read First**: Inspect the root `AGENTS.md` and the target project's `AGENTS.md` and `README.md` to understand current invariants and the current step number.
2. **Implement in C#**: Write or evolve the C# library, demo, and unit tests. Verify with `dotnet test` and `dotnet run`.
3. **Implement in Rust**: Write or evolve the Rust library, demo binary, and tests. Verify with `cargo test` and `cargo run`.
4. **Update Documentation**: Update the project's `AGENTS.md` and `README.md` (and root `README.md` if project status/steps changed) so documentation always reflects the exact state of the code.
