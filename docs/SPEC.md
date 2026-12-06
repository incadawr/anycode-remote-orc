# anycode-remote-orc — specification v0.2

An unattended task queue for coding agents. A deterministic kernel (no LLM) takes tasks from a
queue, runs each one through _execute → checks → review → rework_ with agent sessions hosted by
an **AnyCode server**, and decides "done" from command results and a reviewer verdict bound to a
commit. It survives its own restarts, AnyCode server restarts and model provider outages, and
writes a report a human can verify in the morning.

The orchestrator does not run agents itself. Every agent is an AnyCode session; the orchestrator
is an external client of the AnyCode **Sessions API** (MCP over loopback HTTP), the same API any
other client uses. Agents that need to talk to each other use AnyCode's native session messaging.

Scope of v1: one queue, many independent tasks, one repository, unattended runs of several hours.
Designed for but not built in v1: §15.

## 1. Principles

1. **Code owns the truth.** Task state, retries, leases and budgets are decided by code.
   "Done" = configured checks passed on a specific commit **and** a reviewer approved that commit.
   A model's claim that it finished is never enough.
2. **The orchestrator is a client.** It only creates sessions, sends messages, waits for results,
   answers tool approvals and cancels turns through the Sessions API. It never reads AnyCode's
   database or files.
3. **Fencing over trust.** Every attempt carries a lease; transitions are guarded by
   `(attempt, lease, expected phase)`. A restart, a duplicate result or a late reply can never
   produce two accepted results for one task.
4. **Waiting is not failing.** A provider outage, a busy slot or a long turn is a state with its own
   deadline, not an error, and does not consume retries.
5. **Degrade, don't stop.** A stuck or parked task never blocks an independent one.
6. **Cheap verification.** The report lists branch, commit, check logs and the review per task;
   every check can be re-run by hand from it.

## 2. Deployment

```
 ┌──────────────── Linux host ────────────────────────────────────────────┐
 │  orc (Node 22.13+, systemd --user)                                     │
 │   kernel · pipeline · approver · watchdog · doctor · report · web      │
 │        │  MCP over http://127.0.0.1:<port>  (bearer from discovery)    │
 │        ▼                                                               │
 │  anycode-server (systemd --user)                                       │
 │   one host process per session (Core / Codex / Claude engines)         │
 │        │ works in                                                       │
 │        ▼                                                               │
 │  slot worktrees  <slotsDir>/slot-1 … slot-N   (git worktrees of repo)   │
 └────────────────────────────────────────────────────────────────────────┘
 Human: ssh -L 8080:127.0.0.1:8080 host   → read-only dashboard
```

- The orchestrator reads the AnyCode discovery file (`url`, `token`; mode 0600) at start and again
  after any 401 or connection error: the token rotates when the server restarts.
- AnyCode only opens sessions in folders listed in its config (exact canonical path, trusted,
  `agentsMayOpen`). Therefore work happens in a **fixed pool of slot worktrees** created by the
  orchestrator; `orc server-projects` prints the matching `projects` array for the AnyCode config.
- AnyCode server settings own provider connections and API keys. The orchestrator config only names
  which engine/model/effort each role uses (passed to `create_session`).

## 3. Sessions API used

| Tool                                                                           | Used for                                           |
| ------------------------------------------------------------------------------ | -------------------------------------------------- |
| `create_session {workspace, engine, model?, effort?, handle?, firstMessage?}`  | start executor / reviewer in a slot                |
| `send_message {sessionId, payload, mode:'next_turn'\|'steer', idempotencyKey}` | rework, nudge, "continue" after outage             |
| `wait_for_result {sessionId, messageId, timeoutMs ≤ 120000}`                   | long-poll a turn; `pending` → call again           |
| `get_session_status`, `get_session_result`, `get_message_status`               | reconciliation after restarts                      |
| `list_pending_approvals`, `answer_approval`                                    | the approver (§8)                                  |
| `cancel_turn`, `close_session`                                                 | watchdog, cleanup                                  |
| `list_agent_projects`                                                          | doctor: verify every slot is enabled on the server |

Rules:

- Every `send_message` and every `create_session` with `firstMessage` carries an idempotency key
  derived from `(attempt id, lease, step)`; a retry after a lost response cannot deliver twice.
- `wait_for_result` is called with `timeoutMs` below the client's request timeout and looped.
- An "unknown" message status after a crash is never blindly re-sent: reconcile first (§6).

## 4. Data model (SQLite, `node:sqlite`)

```
task(id, title, body_md, priority, deps[], checks_profile, state, lease,
     rework_used, infra_retries_used, created_at, updated_at)
attempt(id, task_id, n, lease, phase, base_sha, head_sha, slot, branch,
        started_at, phase_since, ended_at, end_reason)
session(id, attempt_id, role(executor|reviewer), engine, model, anycode_session_id,
        last_message_id, last_idempotency_key, state, created_at, ended_at)
check_run(id, attempt_id, sha, name, cmd, exit_code, duration_ms, log_path, state)
review(id, attempt_id, sha, verdict(APPROVE|CHANGES), findings_json, raw_path, created_at)
approval(id, session_id, anycode_approval_id, tool, summary, decision, rule, created_at)
provider(id, state(up|throttled|down|unknown), last_ok_at, last_err_at, err_class, outage_started_at)
incident(id, provider, started_at, ended_at, affected_attempts[], revived[])
slot(id, path, attempt_id|null)
event(id, ts, task_id, attempt_id, source, type, data_json)     -- append-only journal
run(id, started_at, until, ended_at, tokens_used, usd_used)
```

## 5. States

Task: `queued → running → ready | parked | blocked | cancelled`.
`ready` = approved branch waiting for a human merge. The orchestrator never merges.

Attempt phases:

```
slot_wait → preparing → executing → checking → reviewing → done
                           │            │           └─ CHANGES → rework (same executor session)
                           │            └─ fail ─────────────→ rework (same counter)
                           ├─ suspended   (provider down; no retry consumed)
                           └─ failed(reason) → kernel: retry as infra (≤ maxInfraRetries) or park
```

- **Rework** sends findings and failing check output to the _same_ executor session
  (`send_message next_turn`), so its context is kept. After `maxRework` (default 2) the task is
  parked. The **same failure signature** twice in a row (check name + first failing line) parks early.
- **Single transition owner.** Only `src/kernel` changes task/attempt/session state, in one SQL
  transaction guarded by `(attempt_id, lease, expected phase)`. Everything else submits requests;
  a request whose guard fails is rejected and logged, never retried blindly.

## 6. Pipeline (one attempt)

1. **Slot.** Take a free slot (else `slot_wait`). Reset it: `git fetch` (if a remote is set),
   `git checkout --detach <base>`, `git reset --hard`, `git clean -ffdx` (except configured cache
   paths), then `git switch -c <branchPrefix><task>-a<n>`. Record `base_sha`.
2. **Executor.** `create_session` in the slot with the role's engine/model and `firstMessage` =
   executor prompt (task body, contract below). Loop `wait_for_result`.
3. **Collect.** After the turn: if the tree is dirty, one follow-up "commit your work" turn; still
   dirty or no new commit → attempt fails with `no_commit`. `head_sha` = branch tip.
4. **Checks.** Run the checks profile from the _trusted orchestrator config_ (never from the repo)
   in the slot at `head_sha` with a clean tree, each with timeout and log file. Then diff
   `protectedPaths` between `base_sha` and `head_sha`: any change fails the attempt.
5. **Review.** `create_session` (reviewer role, different model if configured) in the same slot with
   the diff range and check summary. The reviewer must end with a fenced `json` block
   `{"verdict":"APPROVE"|"CHANGES","findings":[{"severity","file","line","text"}]}`. Unparseable →
   one "answer in the required format" turn, then `review_unparseable` failure. After the review the
   orchestrator verifies HEAD and the tree are unchanged; otherwise the review is void.
6. **Verdict.** APPROVE on `head_sha` → task `ready`, slot released, sessions closed.
   CHANGES / failing checks → rework (step 2 with `send_message`), else park.

Executor contract (in the prompt): work only inside the slot; commit with a clear message; do not
touch protected paths; finish the turn with a short summary. Prompts are templates in `prompts/`
(overridable from config) so users adapt them to their domain.

**Reconciliation** (on start and after an AnyCode reconnect), per non-terminal attempt:

- `get_session_status`: running → keep waiting; idle with a result for our last message → continue
  the pipeline from that result; idle without it → `get_message_status`: delivered/unknown →
  `get_session_result` and decide; never delivered → re-send with the same idempotency key.
- Session missing (server lost it) and provider up → infra retry from the last `head_sha`.
- Server unreachable → state **unknown**: nothing is failed; retry with backoff.
- Interrupted checks are re-run on the same SHA; no new executor turn.

## 7. Watchdog (tick 30 s)

Per executing/reviewing turn: `turnSoftMin` (default 30) without a result → `steer` message
"wrap up and commit"; `turnHardMin` (default 60) → `cancel_turn`, then one "continue" turn counted
as an infra retry; a second hard timeout → park. Progress signals that reset the soft timer: new
commits or file changes in the slot, answered approvals. The watchdog never acts on attempts whose
provider is `down`.

## 8. Approver

AnyCode server runs sessions with external approvals. The orchestrator polls
`list_pending_approvals` for its own sessions and answers by rules from config:
`{ match: { role?, tool?, descriptionRegex? }, decision: allow|deny }`, first match wins, default
`deny`. Every answer is journalled (tool, scrubbed summary, rule). `answerable:false` items (they need
a human) → deny, and the attempt gets a note. Reviewer sessions default to read-only tools.

## 9. Doctor (provider health)

- Probes each configured provider endpoint every `probeIntervalSec` (GET models or a 1-token call,
  key from env) and reads turn failures from `wait_for_result` (terminal reason / error text).
- `401/403` → `needs_owner` (alert, not an outage); `429` → `throttled` with backoff, running work
  continues; unreachable / 5xx / timeouts from a failed probe or ≥ 2 sessions → `down`.
- While `down`: no new turns for roles on that provider; attempts whose turn failed because of it
  go to `suspended` (no retry, watchdog off).
- After `healthyProbes` successes → `up`; suspended attempts are revived one by one
  (`revivePerMin`) with a "continue" message to the same session. Incident recorded.

## 10. Budgets and run window

`orc run` works until `until` (local time) or until nothing is runnable or recoverable. Limits:
`maxParallel` attempts (≤ slots), per-role concurrency, optional token/USD caps when the result
exposes usage. At `until`: no new attempts; running turns get a "wrap up" steer and `graceMin`,
then are cancelled; report written.

## 11. Report

`orc report [--run id]` → markdown (and the dashboard page): per task — state, branch, head SHA,
checks with exit codes and log paths, review verdict and findings, attempts, approvals denied,
incidents, durations. Ready tasks first, then parked with the reason, then the rest.

## 12. Web (127.0.0.1, read-only)

Dashboard (tasks, attempts, slots, providers, recent events), task page (timeline from `event`,
checks, review, links to logs), report page. Plain Node HTTP + JSON API + one static page with
polling or SSE; no frontend build.

## 13. CLI

```
orc init-slots              create/repair the slot worktrees
orc server-projects         print the "projects" array for the AnyCode server config
orc import <dir|file>       load tasks from markdown with front matter (id, title, priority, deps, checks)
orc run [--until HH:MM]     run the queue (foreground; systemd unit in docs)
orc status                  summary from the DB
orc report [--run id]       write the report
orc requeue|park|cancel <task>
orc doctor                  check config, git, slots, server discovery, server projects, provider probes
```

## 14. Configuration (`orc.config.json`, overridden by `orc.config.local.json`)

```jsonc
{
  "instance": "orc-1",
  "dataDir": "./data",
  "repo": { "path": "/srv/repo", "baseBranch": "main", "branchPrefix": "orc/" },
  "slots": { "dir": "/srv/orc-slots", "count": 3, "keepPaths": ["node_modules"] },
  "anycode": { "discoveryFile": "~/.local/share/anycode-server/communication.json" },
  "roles": {
    "executor": { "engine": "core", "model": "executor-model", "provider": "main" },
    "reviewer": { "engine": "core", "model": "reviewer-model", "provider": "main" },
  },
  "providers": [{ "id": "main", "probe": { "url": "https://llm.example/v1/models", "authEnv": "MAIN_API_KEY" } }],
  "approvals": [
    { "match": { "role": "reviewer", "tool": "^(Read|Grep|Glob|LS)$" }, "decision": "allow" },
    { "match": { "role": "executor" }, "decision": "allow" },
  ],
  "checks": {
    "default": { "commands": [{ "name": "test", "cmd": "npm test", "timeoutMin": 20 }], "protectedPaths": [] },
  },
  "limits": { "maxRework": 2, "maxInfraRetries": 1, "turnSoftMin": 30, "turnHardMin": 60 },
  "run": { "until": "07:30", "maxParallel": 3, "graceMin": 10 },
  "web": { "port": 8080 },
}
```

Secrets come from the environment, never from files in Git.

## 15. Acceptance

Against an in-process **fake Sessions API** (MCP server with scripted agents that edit files and
commit) in CI:

1. Happy path: 3 independent tasks → `ready`, checks + APPROVE bound to head SHA.
2. CHANGES → rework in the same session → APPROVE.
3. Failing check twice with the same signature → parked; independent task still completes.
4. Orchestrator killed mid-turn and mid-checks → restart reconciles; one accepted result; no duplicate
   message delivered (idempotency keys); checks not duplicated for a finished SHA.
5. AnyCode server restart (token rotates) → client re-reads discovery and continues.
6. Provider outage → `suspended`, retries unchanged, revive after probes; incident recorded.
7. Turn hangs → soft steer → hard cancel → continue → park on second hang.
8. Protected path edited → attempt fails acceptance.
9. Approver: denied tool journalled; `answerable:false` denied.
10. `until` reached → no new attempts, wrap-up, report written.

Optional real E2E (`ORC_E2E_ANYCODE_SERVER=<path to dist/server.js>`): a real AnyCode server with a
scripted OpenAI-compatible fake model runs one task end to end.

## 16. Later

Planner/lead agents that split work into tasks; agent-to-agent questions with deadlines over native
peer messaging; parallel agents on one branch with file leases; owner actions in the web UI;
notifications; Codex/Claude engines on the server.
