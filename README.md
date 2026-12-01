# Systems Programming Projects (C# & Rust)

Welcome to the **Systems Programming** repository! This project is a hands-on, step-by-step engineering journey through core systems programming primitives, implemented side-by-side in **C# (.NET)** and **Rust**.

## Core Philosophy

1. **Build From First Principles**: Instead of wrapping high-level framework libraries, we build core systems primitives from foundational OS and language building blocks (threads, mutexes, condition variables, atomics, bounded buffers).
2. **Side-by-Side in C# & Rust**: Comparing a managed runtime with a garbage collector and monitor locks (**C#**) against a zero-cost abstraction, ownership-based systems language (**Rust**) sharpens systems thinking in both ecosystems.
3. **Evolve 1 Step at a Time**: Each project starts at **Step 1** with a clean, minimal, production-sound core and includes a **Step-by-Step Evolution Guide** so you can incrementally add complexity one concept at a time.
4. **Dual Documentation (`README.md` + `AGENTS.md`)**:
   - Every project has a **`README.md`** written for **you (the developer/reader)** explaining the current state, architecture, how to run the code, and how to evolve the project one step at a time.
   - Every project also has an **`AGENTS.md`** written for **AI coding agents** detailing internal invariants, synchronization protocols, and the evolution blueprint.

---

## Projects Index

| # | Project | Current Stage | Core Concepts | Languages |
|---|---------|---------------|---------------|-----------|
| **01** | [Concurrent Worker Pool](./01-concurrent-worker-pool/README.md) | **Step 1 Complete** | Fixed-size circular queue, dedicated OS worker threads, blocking & non-blocking job dispatch, per-job success & failure callbacks, graceful drain shutdown | C# / Rust |

---

## How to Use This Repository

### 1. Explore a Project's Current State
Open the project's `README.md` (for example, [`01-concurrent-worker-pool/README.md`](./01-concurrent-worker-pool/README.md)) to understand:
- The problem statement and architecture diagram.
- How the C# and Rust implementations solve synchronization, thread lifecycle, and failure isolation.
- How to run the interactive demo and test suites.

### 2. Evolve a Project One Step at a Time
Each project's `README.md` contains a **"How to Evolve This Project (1 Step at a Time)"** section. You can either:
- Implement the next step yourself in C# and Rust using the design hints in the `README.md`, or
- Ask your AI Agent: *"Evolve Project 01 to Step 2"* — the agent will follow [`AGENTS.md`](./AGENTS.md) and the project's `AGENTS.md` to implement, test, and document the next step in both languages.

---

## Quick Verification Commands

### Project 01 — Concurrent Worker Pool

**C# (.NET):**
```powershell
dotnet test .\01-concurrent-worker-pool\csharp\ConcurrentWorkerPool.sln
dotnet run --project .\01-concurrent-worker-pool\csharp\WorkerPool.Demo\WorkerPool.Demo.csproj
```

**Rust (Cargo):**
```powershell
cargo test --manifest-path .\01-concurrent-worker-pool\rust\Cargo.toml
cargo run --manifest-path .\01-concurrent-worker-pool\rust\Cargo.toml
```
