# Setup on Ubuntu

Install Git, Node.js 22.13 or newer and pnpm 10. Build the AnyCode server from its source checkout, then build this project:

```sh
pnpm --ignore-workspace install
pnpm --ignore-workspace build
```

Copy `examples/orc.config.json` to `orc.config.json` and edit the repository, slot, discovery and provider settings. Configure provider credentials through environment variables in the AnyCode server's environment. Keep local secrets out of Git. The repository must already have the base branch and a Git author configured for commits.

Create the fixed worktrees and print the project entries for the AnyCode server configuration:

```sh
node dist/cli.js init-slots
node dist/cli.js server-projects
```

Copy the printed array to the server's `projects` setting and enable external approvals. Configure the server's provider connections and ensure the discovery file is private. See the AnyCode server documentation for its installation and configuration.

Create user units under `~/.config/systemd/user/`, adapting the paths and environment to the installation. For example, `anycode-server.service`:

```ini
[Unit]
Description=AnyCode server

[Service]
ExecStart=/usr/bin/node /opt/anycode/apps/server/dist/server.js --config %h/.config/anycode/server.json
Restart=on-failure

[Install]
WantedBy=default.target
```

And `orc.service`:

```ini
[Unit]
Description=AnyCode task orchestrator
After=anycode-server.service
Requires=anycode-server.service

[Service]
WorkingDirectory=/opt/orc
ExecStart=/usr/bin/node /opt/orc/dist/cli.js run
Restart=on-failure

[Install]
WantedBy=default.target
```

Run `systemctl --user daemon-reload` and start the services with `systemctl --user enable --now anycode-server.service orc.service`. A user service needs a running user manager; enable lingering if it must remain active after logout.

Import Markdown tasks with `node dist/cli.js import ./tasks`, then use `status` and `report` to inspect the queue. The dashboard listens on loopback only. From another machine, connect through a tunnel:

```sh
ssh -L 8080:127.0.0.1:8080 user@host
```

Open `http://127.0.0.1:8080` locally. Ready branches require a human merge.

Session creation is recorded before calling the server. After a lost response the orchestrator searches for the deterministic instance handle, and retries creation if it cannot find one. It closes idle, unreferenced sessions bearing its instance prefix when reconciling. The server does not provide an atomic creation key or guarantee handle assignment, so a rare unidentifiable orphan can remain after a lost response. Message delivery with an unknown outcome is not blindly repeated.

Check commands receive only `PATH`, `HOME`, `LANG` and explicit values from the check profile’s `env` object. Configure any additional required values there; provider credentials should remain in the server environment. A provider probe is recommended; without one, failures expire after the configured probe interval.

Only one `orc run` may hold a data directory at a time. Owner park and cancel fence the attempt immediately; its slot stays reserved until its running work and sessions have stopped.
