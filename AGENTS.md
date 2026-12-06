# AGENTS.md

anycode-remote-orc: an unattended task queue for coding agents. A deterministic kernel (no LLM)
runs tasks through execute → checks → review → rework using sessions of an AnyCode server, which it
drives through the AnyCode Sessions API (MCP over loopback HTTP). Design: [docs/SPEC.md](docs/SPEC.md).

## Commands

```sh
pnpm install
pnpm typecheck          # tsc --noEmit
pnpm test               # vitest run (unit + fake Sessions API scenarios)
pnpm test src/kernel    # one area
```

Node 22.13+ (`node:sqlite` without a flag), pnpm 10. No native dependencies.

## Rules that matter here

- **The kernel never asks a model what is true.** State, "done", retries, leases and budgets are
  decided by code, git and command results. Models only execute steps.
- **The orchestrator is a Sessions API client.** Talk to AnyCode only through its MCP tools; never
  read its database or data directory.
- **Fencing.** Every transition is guarded by (attempt, lease, expected phase) in one SQL
  transaction. Never add a path that accepts work without that guard.
- **One transition owner.** Only `src/kernel` changes task/attempt/session state.
- **Idempotency.** Every message to a session carries an idempotency key derived from attempt, lease
  and step; never re-send a message whose delivery status is unknown without reconciling.
- **Trusted checks.** Check commands and protected paths come from the orchestrator config, never
  from the repository under work.
- **Time is injected.** Use the `Clock` from `src/util/clock.ts`; tests use a fake clock.
- Keep this repository generic: no names of real projects, companies or internal hosts in code,
  docs, examples or tests.

## Workflow

- One change per branch; run the narrowest tests, then `pnpm typecheck` and `pnpm test`.
- Commit messages: imperative, what and why; no AI attribution lines.
- `working-docs/` is local and ignored by Git.
