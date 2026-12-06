# anycode-remote-orc

An unattended task queue for coding agents running on an [AnyCode](https://github.com/incadawr/anycode)
server. A deterministic kernel takes tasks from a queue and drives each one through
_execute → checks → review → rework_ using AnyCode sessions, accepts a result only when the
configured checks pass on a commit **and** a reviewer approves that same commit, survives
restarts and model provider outages, and writes a report you can verify in the morning.

- Agents are AnyCode sessions; the orchestrator is a client of the AnyCode Sessions API (MCP over
  loopback HTTP) and never runs models itself.
- Work happens in a fixed pool of git worktree slots; approved work stays on a branch for a human to merge.
- Read-only dashboard on `127.0.0.1`, reached over an SSH tunnel.

Status: early build. Design: [docs/SPEC.md](docs/SPEC.md).

See [setup](docs/setup.md) for installation, server configuration and the dashboard tunnel.

## Requirements

Linux or macOS, Node.js 22.13+, pnpm 10, git, a running AnyCode server (`apps/server` of the AnyCode repo).

## License

Apache-2.0
