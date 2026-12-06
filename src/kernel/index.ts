import type { DatabaseSync } from "node:sqlite";
import type { Clock } from "../util/clock.js";
import { transaction } from "./db.js";
import { createHash, randomUUID } from "node:crypto";

export type Phase =
  "slot_wait" | "preparing" | "executing" | "checking" | "reviewing" | "suspended" | "done" | "failed";
export interface Guard {
  attemptId: string;
  lease: number;
  expectedPhase: Phase;
}
export type TrustedChecks = Record<
  string,
  { commands: Array<{ name: string; cmd: string }>; protectedPaths: string[] }
>;
const allowed: Record<Phase, readonly Phase[]> = {
  slot_wait: ["preparing", "failed"],
  preparing: ["executing", "failed"],
  executing: ["checking", "suspended", "failed"],
  checking: ["reviewing", "executing", "failed"],
  reviewing: ["done", "executing", "suspended", "failed"],
  suspended: ["executing", "reviewing", "failed"],
  done: [],
  failed: [],
};

export class Kernel {
  private readonly db: DatabaseSync;
  private readonly clock: Clock;
  private readonly checks: TrustedChecks;
  readonly handlePrefix: string;
  constructor(db: DatabaseSync, clock: Clock, instance = "orc-1", checks: TrustedChecks = {}) {
    this.db = db;
    this.clock = clock;
    this.checks = checks;
    this.handlePrefix = `orc-${createHash("sha256").update(instance).digest("hex").slice(0, 10)}-`;
  }

  referencedSessions(): { ids: Set<string>; handles: Set<string> } {
    const rows = this.db.prepare("SELECT id, anycode_session_id FROM session WHERE state != ?").all("ended") as Array<{
      id: string;
      anycode_session_id: string | null;
    }>;
    return {
      ids: new Set(rows.flatMap((r) => (r.anycode_session_id ? [r.anycode_session_id] : []))),
      handles: new Set(rows.map((r) => `${this.handlePrefix}${r.id}`)),
    };
  }
  journal(type: string, data: unknown): void {
    this.db
      .prepare("INSERT INTO event (ts, source, type, data_json) VALUES (?, 'kernel', ?, ?)")
      .run(this.clock.now(), type, JSON.stringify(data));
  }
  recordApproval(
    remoteId: string,
    approvalId: string,
    tool: string,
    summary: string,
    decision: string,
    rule: string | null,
  ): void {
    const row = this.db.prepare("SELECT id FROM session WHERE anycode_session_id = ?").get(remoteId) as
      { id: string } | undefined;
    if (row)
      this.db
        .prepare(
          "INSERT OR IGNORE INTO approval (id, session_id, anycode_approval_id, tool, summary, decision, rule, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .run(randomUUID(), row.id, approvalId, tool, summary, decision, rule, this.clock.now());
  }
  incidentAttempt(provider: string, attemptId: string, revived: boolean): void {
    transaction(this.db, () => {
      const row = this.db
        .prepare(
          "SELECT id, affected_attempts, revived FROM incident WHERE provider = ? ORDER BY started_at DESC LIMIT 1",
        )
        .get(provider) as { id: string; affected_attempts: string; revived: string } | undefined;
      if (!row) return;
      const affected = JSON.parse(row.affected_attempts) as string[];
      const recovered = JSON.parse(row.revived) as string[];
      if (!affected.includes(attemptId)) affected.push(attemptId);
      if (revived && !recovered.includes(attemptId)) recovered.push(attemptId);
      this.db
        .prepare("UPDATE incident SET affected_attempts = ?, revived = ? WHERE id = ?")
        .run(JSON.stringify(affected), JSON.stringify(recovered), row.id);
    });
  }
  recordUsage(guard: Guard, messageId: string, tokens: number, usd: number): void {
    if (!Number.isSafeInteger(tokens) || tokens < 0 || !Number.isFinite(usd) || usd < 0)
      throw new Error("Invalid usage");
    this.guardedTransaction(guard, () => {
      const a = this.db.prepare("SELECT run_id FROM attempt WHERE id = ?").get(guard.attemptId) as {
        run_id: string | null;
      };
      if (!a.run_id) return;
      const inserted = this.db
        .prepare("INSERT OR IGNORE INTO usage_record (message_id, run_id, tokens, usd) VALUES (?, ?, ?, ?)")
        .run(messageId, a.run_id, tokens, usd);
      if (inserted.changes)
        this.db
          .prepare("UPDATE run SET tokens_used = tokens_used + ?, usd_used = usd_used + ? WHERE id = ?")
          .run(tokens, usd, a.run_id);
    });
  }

  importTask(task: {
    id: string;
    title: string;
    body: string;
    priority: number;
    deps: string[];
    checksProfile: string;
  }): void {
    if (!/^[A-Za-z0-9._-]+$/.test(task.id) || !task.title || task.deps.includes(task.id))
      throw new Error("Invalid task");
    const now = this.clock.now();
    this.db
      .prepare(
        "INSERT INTO task (id, title, body_md, priority, deps, checks_profile, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
      )
      .run(task.id, task.title, task.body, task.priority, JSON.stringify(task.deps), task.checksProfile, now, now);
  }

  registerSlot(id: string, path: string): void {
    this.db
      .prepare(
        "INSERT INTO slot (id, path) VALUES (?, ?) ON CONFLICT(id) DO UPDATE SET path = excluded.path WHERE slot.attempt_id IS NULL",
      )
      .run(id, path);
  }

  ownerAction(taskId: string, action: "requeue" | "park" | "cancel"): void {
    transaction(this.db, () => {
      const task = this.db.prepare("SELECT state FROM task WHERE id = ?").get(taskId) as { state: string } | undefined;
      if (!task) throw new Error("Task not found");
      if (action === "requeue" && !["parked", "blocked", "cancelled"].includes(task.state))
        throw new Error("Task is not requeueable");
      const now = this.clock.now();
      this.db
        .prepare(
          "UPDATE attempt SET phase = 'failed', ended_at = ?, end_reason = ? WHERE task_id = ? AND ended_at IS NULL",
        )
        .run(now, action, taskId);
      this.db
        .prepare(
          "UPDATE task SET state = ?, lease = lease + 1, rework_used = CASE WHEN ? = ? THEN 0 ELSE rework_used END, infra_retries_used = CASE WHEN ? = ? THEN 0 ELSE infra_retries_used END, updated_at = ? WHERE id = ?",
        )
        .run(
          action === "requeue" ? "queued" : action === "cancel" ? "cancelled" : "parked",
          action,
          "requeue",
          action,
          "requeue",
          now,
          taskId,
        );
      this.db
        .prepare("INSERT INTO event (ts, task_id, source, type, data_json) VALUES (?, ?, 'owner', ?, '{}')")
        .run(now, taskId, action);
    });
  }

  startAttempt(taskId: string, runId?: string): Guard | undefined {
    return transaction(this.db, () => {
      const task = this.db.prepare("SELECT state, lease, deps FROM task WHERE id = ?").get(taskId) as
        { state: string; lease: number; deps: string } | undefined;
      if (!task || task.state !== "queued") return undefined;
      const deps: unknown = JSON.parse(task.deps);
      if (
        !Array.isArray(deps) ||
        deps.some(
          (d) =>
            typeof d !== "string" ||
            (this.db.prepare("SELECT state FROM task WHERE id = ?").get(d) as { state: string } | undefined)?.state !==
              "ready",
        )
      )
        return undefined;
      const slot = this.db.prepare("SELECT id FROM slot WHERE attempt_id IS NULL ORDER BY id LIMIT 1").get() as
        { id: string } | undefined;
      if (!slot) return undefined;
      const row = this.db.prepare("SELECT COALESCE(MAX(n), 0) + 1 AS n FROM attempt WHERE task_id = ?").get(taskId) as {
        n: number;
      };
      const last = this.db
        .prepare("SELECT base_sha, head_sha, end_reason FROM attempt WHERE task_id = ? ORDER BY n DESC LIMIT 1")
        .get(taskId) as { base_sha: string | null; head_sha: string | null; end_reason: string | null } | undefined;
      const previous = last?.end_reason?.startsWith("infra:") ? last : undefined;
      const lease = task.lease + 1;
      const id = randomUUID();
      const now = this.clock.now();
      this.db
        .prepare("UPDATE task SET state = 'running', lease = ?, updated_at = ? WHERE id = ?")
        .run(lease, now, taskId);
      this.db
        .prepare(
          "INSERT INTO attempt (id, task_id, n, lease, phase, slot, run_id, base_sha, start_sha, started_at, phase_since) VALUES (?, ?, ?, ?, 'slot_wait', ?, ?, ?, ?, ?, ?)",
        )
        .run(
          id,
          taskId,
          row.n,
          lease,
          slot.id,
          runId ?? null,
          previous?.head_sha ? previous.base_sha : null,
          previous?.head_sha ?? null,
          now,
          now,
        );
      this.db.prepare("UPDATE slot SET attempt_id = ? WHERE id = ?").run(id, slot.id);
      this.db
        .prepare(
          "INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, 'kernel', 'attempt_started', '{}')",
        )
        .run(now, taskId, id);
      return { attemptId: id, lease, expectedPhase: "slot_wait" };
    });
  }

  setPrepared(guard: Guard, baseSha: string, branch: string, startSha = baseSha): void {
    this.guardedTransaction(guard, () => {
      this.db
        .prepare("UPDATE attempt SET base_sha = ?, start_sha = ?, branch = ? WHERE id = ?")
        .run(baseSha, startSha, branch, guard.attemptId);
    }, ["preparing"]);
  }

  setHead(guard: Guard, headSha: string): void {
    this.guardedTransaction(guard, () => {
      const row = this.db.prepare("SELECT base_sha, start_sha FROM attempt WHERE id = ?").get(guard.attemptId) as {
        base_sha: string | null;
        start_sha: string | null;
      };
      if (!row.base_sha || !/^[0-9a-f]{40,64}$/.test(headSha) || headSha === (row.start_sha ?? row.base_sha))
        throw new Error("Invalid head");
      this.db.prepare("UPDATE attempt SET head_sha = ? WHERE id = ?").run(headSha, guard.attemptId);
    }, ["executing"]);
  }

  recordCheck(
    guard: Guard,
    result: {
      sha: string;
      name: string;
      cmd: string;
      exitCode: number | null;
      durationMs: number;
      logPath: string;
      timedOut: boolean;
    },
  ): void {
    this.guardedTransaction(guard, () => {
      const row = this.db.prepare("SELECT head_sha FROM attempt WHERE id = ?").get(guard.attemptId) as {
        head_sha: string | null;
      };
      if (row.head_sha !== result.sha) throw new Error("Check SHA mismatch");
      this.db
        .prepare(
          "INSERT INTO check_run (id, attempt_id, sha, name, cmd, exit_code, duration_ms, log_path, state) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .run(
          randomUUID(),
          guard.attemptId,
          result.sha,
          result.name,
          result.cmd,
          result.exitCode,
          result.durationMs,
          result.logPath,
          !result.timedOut && result.exitCode === 0 ? "passed" : "failed",
        );
    }, ["checking"]);
  }

  recordReview(
    guard: Guard,
    review: { sha: string; verdict: "APPROVE" | "CHANGES"; findings: unknown[]; rawPath: string },
  ): void {
    this.guardedTransaction(guard, () => {
      const row = this.db.prepare("SELECT head_sha FROM attempt WHERE id = ?").get(guard.attemptId) as {
        head_sha: string | null;
      };
      if (row.head_sha !== review.sha) throw new Error("Review SHA mismatch");
      this.db
        .prepare(
          "INSERT INTO review (id, attempt_id, sha, verdict, findings_json, raw_path, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .run(
          randomUUID(),
          guard.attemptId,
          review.sha,
          review.verdict,
          JSON.stringify(review.findings),
          review.rawPath,
          this.clock.now(),
        );
    }, ["reviewing"]);
  }

  finish(guard: Guard): boolean {
    return this.guardedTransaction(guard, () => {
      const a = this.db
        .prepare(
          "SELECT a.task_id, a.base_sha, a.head_sha, t.checks_profile FROM attempt a JOIN task t ON t.id = a.task_id WHERE a.id = ?",
        )
        .get(guard.attemptId) as {
        task_id: string;
        base_sha: string | null;
        head_sha: string | null;
        checks_profile: string;
      };
      const profile = this.checks[a.checks_profile];
      if (!profile || !a.base_sha || !a.head_sha || a.base_sha === a.head_sha) return false;
      const review = this.db
        .prepare("SELECT verdict FROM review WHERE attempt_id = ? AND sha = ? ORDER BY rowid DESC LIMIT 1")
        .get(guard.attemptId, a.head_sha) as { verdict: string } | undefined;
      if (review?.verdict !== "APPROVE") return false;
      const expected = [...profile.commands, { name: "@protected", cmd: JSON.stringify(profile.protectedPaths) }];
      for (const check of expected) {
        const row = this.db
          .prepare(
            "SELECT state, exit_code, cmd FROM check_run WHERE attempt_id = ? AND sha = ? AND name = ? ORDER BY rowid DESC LIMIT 1",
          )
          .get(guard.attemptId, a.head_sha, check.name) as
          { state: string; exit_code: number | null; cmd: string } | undefined;
        if (!row || row.state !== "passed" || row.exit_code !== 0 || row.cmd !== check.cmd) return false;
      }
      const now = this.clock.now();
      this.db
        .prepare(
          "UPDATE attempt SET phase = 'done', phase_since = ?, ended_at = ?, end_reason = 'approved' WHERE id = ?",
        )
        .run(now, now, guard.attemptId);
      this.db.prepare("UPDATE task SET state = 'ready', updated_at = ? WHERE id = ?").run(now, a.task_id);
      this.db
        .prepare(
          "INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, 'kernel', 'accepted', ?)",
        )
        .run(now, a.task_id, guard.attemptId, JSON.stringify({ sha: a.head_sha }));
      return true;
    }, ["reviewing"]);
  }

  park(guard: Guard, reason: string): void {
    this.guardedTransaction(guard, () => {
      const a = this.db.prepare("SELECT task_id FROM attempt WHERE id = ?").get(guard.attemptId) as { task_id: string };
      const now = this.clock.now();
      this.db
        .prepare("UPDATE attempt SET phase = 'failed', phase_since = ?, ended_at = ?, end_reason = ? WHERE id = ?")
        .run(now, now, reason, guard.attemptId);
      this.db.prepare("UPDATE task SET state = 'parked', updated_at = ? WHERE id = ?").run(now, a.task_id);
      this.db
        .prepare(
          "INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, 'kernel', 'parked', ?)",
        )
        .run(now, a.task_id, guard.attemptId, JSON.stringify({ reason }));
    });
  }

  rework(guard: Guard, signature: string, maximum: number): boolean {
    return this.guardedTransaction(guard, () => {
      const a = this.db.prepare("SELECT task_id FROM attempt WHERE id = ?").get(guard.attemptId) as { task_id: string };
      const t = this.db.prepare("SELECT rework_used FROM task WHERE id = ?").get(a.task_id) as { rework_used: number };
      const prior = this.db
        .prepare("SELECT data_json FROM event WHERE attempt_id = ? AND type = 'rework' ORDER BY id DESC LIMIT 1")
        .get(guard.attemptId) as { data_json: string } | undefined;
      const last = prior ? (JSON.parse(prior.data_json) as { signature: string; phase?: Phase }) : undefined;
      if (
        t.rework_used >= maximum ||
        (guard.expectedPhase === "checking" && last?.phase === "checking" && last.signature === signature)
      )
        return false;
      const now = this.clock.now();
      this.db.prepare("UPDATE task SET rework_used = rework_used + 1, updated_at = ? WHERE id = ?").run(now, a.task_id);
      this.db.prepare("UPDATE attempt SET phase = 'executing', phase_since = ? WHERE id = ?").run(now, guard.attemptId);
      this.db
        .prepare(
          "INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, 'kernel', 'rework', ?)",
        )
        .run(now, a.task_id, guard.attemptId, JSON.stringify({ signature, phase: guard.expectedPhase }));
      return true;
    }, ["checking", "reviewing"]);
  }

  hardTimeout(guard: Guard, step: string): boolean {
    return this.guardedTransaction(guard, () => {
      const count = this.db
        .prepare(
          "SELECT COUNT(*) AS n FROM event WHERE attempt_id = ? AND type = 'hard_timeout' AND json_extract(data_json, '$.step') = ?",
        )
        .get(guard.attemptId, step) as { n: number };
      this.db
        .prepare(
          "INSERT INTO event (ts, attempt_id, source, type, data_json) VALUES (?, ?, 'watchdog', 'hard_timeout', ?)",
        )
        .run(this.clock.now(), guard.attemptId, JSON.stringify({ step }));
      return count.n === 0;
    });
  }
  failInfra(guard: Guard, reason: string, maximum: number): void {
    this.guardedTransaction(guard, () => {
      const a = this.db.prepare("SELECT task_id FROM attempt WHERE id = ?").get(guard.attemptId) as { task_id: string };
      const t = this.db.prepare("SELECT infra_retries_used FROM task WHERE id = ?").get(a.task_id) as {
        infra_retries_used: number;
      };
      const retry = t.infra_retries_used < maximum;
      const now = this.clock.now();
      this.db
        .prepare("UPDATE attempt SET phase = 'failed', phase_since = ?, ended_at = ?, end_reason = ? WHERE id = ?")
        .run(now, now, `infra:${reason}`, guard.attemptId);
      this.db
        .prepare("UPDATE task SET state = ?, infra_retries_used = infra_retries_used + ?, updated_at = ? WHERE id = ?")
        .run(retry ? "queued" : "parked", retry ? 1 : 0, now, a.task_id);
      this.db
        .prepare(
          "INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, 'kernel', 'infra_failure', ?)",
        )
        .run(now, a.task_id, guard.attemptId, JSON.stringify({ reason, retry }));
    });
  }

  private guarded(guard: Guard): boolean {
    const row = this.db
      .prepare(
        "SELECT a.lease AS attempt_lease, a.phase, t.lease AS task_lease FROM attempt a JOIN task t ON t.id = a.task_id WHERE a.id = ?",
      )
      .get(guard.attemptId) as { attempt_lease: number; task_lease: number; phase: string } | undefined;
    return (
      !!row && row.attempt_lease === guard.lease && row.task_lease === guard.lease && row.phase === guard.expectedPhase
    );
  }
  private terminalTransaction<T>(guard: Guard, change: () => T): T {
    return transaction(this.db, () => {
      const a = this.db.prepare("SELECT phase, lease FROM attempt WHERE id = ?").get(guard.attemptId) as
        { phase: string; lease: number } | undefined;
      if (!a || a.lease !== guard.lease || a.phase !== guard.expectedPhase || !["done", "failed"].includes(a.phase))
        throw new Error("Stale terminal cleanup");
      return change();
    });
  }
  endTerminalSession(guard: Guard, id: string): void {
    this.terminalTransaction(guard, () => {
      this.db
        .prepare("UPDATE session SET state = 'ended', ended_at = ? WHERE id = ? AND attempt_id = ?")
        .run(this.clock.now(), id, guard.attemptId);
    });
  }
  releaseTerminal(guard: Guard): void {
    this.terminalTransaction(guard, () => {
      this.db.prepare("UPDATE slot SET attempt_id = NULL WHERE attempt_id = ?").run(guard.attemptId);
    });
  }
  private guardedTransaction<T>(guard: Guard, change: () => T, phases?: Phase[]): T {
    const result = transaction(this.db, () => {
      if (!this.guarded(guard) || (phases && !phases.includes(guard.expectedPhase))) {
        this.db
          .prepare(
            "INSERT INTO event (ts, attempt_id, source, type, data_json) VALUES (?, ?, 'kernel', 'transition_rejected', ?)",
          )
          .run(this.clock.now(), guard.attemptId, JSON.stringify({ guard }));
        return { ok: false as const };
      }
      return { ok: true as const, value: change() };
    });
    if (!result.ok) throw new Error("Stale transition guard");
    return result.value;
  }

  sessionIntent(
    guard: Guard,
    role: "executor" | "reviewer",
    engine: string,
    model?: string,
  ): { id: string; handle: string; anycodeSessionId: string | null; state: string } {
    return this.guardedTransaction(guard, () => {
      const id = createHash("sha256").update(`${guard.attemptId}\0${guard.lease}\0${role}`).digest("hex").slice(0, 40);
      const handle = `${this.handlePrefix}${id}`;
      this.db
        .prepare(
          "INSERT OR IGNORE INTO session (id, attempt_id, role, engine, model, state, created_at) VALUES (?, ?, ?, ?, ?, 'prepared', ?)",
        )
        .run(id, guard.attemptId, role, engine, model ?? null, this.clock.now());
      const row = this.db.prepare("SELECT anycode_session_id, state FROM session WHERE id = ?").get(id) as {
        anycode_session_id: string | null;
        state: string;
      };
      return { id, handle, anycodeSessionId: row.anycode_session_id, state: row.state };
    });
  }

  markCreating(guard: Guard, id: string): void {
    this.guardedTransaction(guard, () => {
      const result = this.db
        .prepare("UPDATE session SET state = 'creating' WHERE id = ? AND attempt_id = ? AND state = 'prepared'")
        .run(id, guard.attemptId);
      if (result.changes !== 1) throw new Error("Session creation already in progress");
    });
  }

  bindSession(guard: Guard, id: string, sessionId: string): void {
    this.guardedTransaction(guard, () => {
      const result = this.db
        .prepare(
          "UPDATE session SET anycode_session_id = ?, state = 'idle' WHERE id = ? AND attempt_id = ? AND (anycode_session_id IS NULL OR anycode_session_id = ?)",
        )
        .run(sessionId, id, guard.attemptId, sessionId);
      if (result.changes !== 1) throw new Error("Session intent mismatch");
    });
  }
  sessionState(guard: Guard, id: string, state: "running" | "idle" | "ended"): void {
    this.guardedTransaction(guard, () => {
      const result = this.db
        .prepare(
          "UPDATE session SET state = ?, ended_at = ? WHERE id = ? AND attempt_id = ? AND anycode_session_id IS NOT NULL",
        )
        .run(state, state === "ended" ? this.clock.now() : null, id, guard.attemptId);
      if (result.changes !== 1) throw new Error("Session state mismatch");
    });
  }

  messageIntent(
    guard: Guard,
    sessionId: string,
    step: string,
    payload: string,
    mode: "next_turn" | "steer",
  ): { key: string; state: string; messageId: string | null } {
    return this.guardedTransaction(guard, () => {
      const key = createHash("sha256").update(`${guard.attemptId}\0${guard.lease}\0${step}`).digest("hex");
      const session = this.db
        .prepare("SELECT id FROM session WHERE id = ? AND attempt_id = ? AND anycode_session_id IS NOT NULL")
        .get(sessionId, guard.attemptId);
      if (!session) throw new Error("Unknown bound session");
      this.db
        .prepare(
          "INSERT OR IGNORE INTO message_intent (key, session_id, attempt_id, lease, step, payload, mode, state, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, 'prepared', ?)",
        )
        .run(key, sessionId, guard.attemptId, guard.lease, step, payload, mode, this.clock.now());
      const row = this.db
        .prepare("SELECT session_id, payload, mode, state, message_id FROM message_intent WHERE key = ?")
        .get(key) as { session_id: string; payload: string; mode: string; state: string; message_id: string | null };
      if (row.session_id !== sessionId || row.payload !== payload || row.mode !== mode)
        throw new Error("Message step reused with different content");
      return { key, state: row.state, messageId: row.message_id };
    });
  }

  completedStep(guard: Guard, step: string, payload: string): string | undefined {
    return this.guardedTransaction(guard, () => {
      const row = this.db
        .prepare(
          "SELECT payload, mode, state, public_answer FROM message_intent WHERE attempt_id = ? AND lease = ? AND step = ?",
        )
        .get(guard.attemptId, guard.lease, step) as
        { payload: string; mode: string; state: string; public_answer: string | null } | undefined;
      if (!row || row.state !== "completed") return undefined;
      if (row.payload !== payload || row.mode !== "next_turn" || row.public_answer === null)
        throw new Error("Completed message step mismatch");
      return row.public_answer;
    });
  }
  completeStep(guard: Guard, originalStep: string, actualStep: string, answer: string): void {
    this.guardedTransaction(guard, () => {
      const update = this.db.prepare(
        "UPDATE message_intent SET state = 'completed', public_answer = ? WHERE attempt_id = ? AND lease = ? AND step = ? AND mode = 'next_turn' AND state IN ('delivered', 'completed')",
      );
      for (const step of new Set([originalStep, actualStep])) {
        if (update.run(answer, guard.attemptId, guard.lease, step).changes !== 1)
          throw new Error("Cannot complete message step");
      }
    });
  }

  markMessage(
    guard: Guard,
    key: string,
    from: "prepared" | "sending",
    to: "sending" | "delivered",
    messageId?: string,
  ): void {
    this.guardedTransaction(guard, () => {
      if ((from === "prepared" && to !== "sending") || (from === "sending" && (to !== "delivered" || !messageId)))
        throw new Error("Invalid message transition");
      const result = this.db
        .prepare(
          "UPDATE message_intent SET state = ?, message_id = ? WHERE key = ? AND attempt_id = ? AND lease = ? AND state = ?",
        )
        .run(to, messageId ?? null, key, guard.attemptId, guard.lease, from);
      if (result.changes !== 1) throw new Error("Message transition rejected");
    });
  }

  replaceMessage(guard: Guard, key: string, messageId: string): void {
    this.guardedTransaction(guard, () => {
      const result = this.db
        .prepare(
          "UPDATE message_intent SET state = 'delivered', message_id = ? WHERE key = ? AND attempt_id = ? AND lease = ? AND state IN ('sending','delivered')",
        )
        .run(messageId, key, guard.attemptId, guard.lease);
      if (result.changes !== 1) throw new Error("Message reconciliation rejected");
    });
  }
  reconcileDelivery(guard: Guard, step: string): boolean {
    return this.guardedTransaction(guard, () => {
      const count = this.db
        .prepare(
          "SELECT COUNT(*) AS n FROM event WHERE attempt_id = ? AND type = 'delivery_reconcile' AND json_extract(data_json, '$.step') = ?",
        )
        .get(guard.attemptId, step) as { n: number };
      if (count.n >= 3) return false;
      this.db
        .prepare(
          "INSERT INTO event (ts, attempt_id, source, type, data_json) VALUES (?, ?, 'kernel', 'delivery_reconcile', ?)",
        )
        .run(this.clock.now(), guard.attemptId, JSON.stringify({ step }));
      return true;
    });
  }
  transition(guard: Guard, next: Phase, reason: string, step?: string): boolean {
    return transaction(this.db, () => {
      const row = this.db
        .prepare("SELECT task_id, lease, phase, head_sha FROM attempt WHERE id = ?")
        .get(guard.attemptId) as { task_id: string; lease: number; phase: Phase; head_sha: string | null } | undefined;
      const task =
        row &&
        (this.db.prepare("SELECT lease FROM task WHERE id = ?").get(row.task_id) as { lease: number } | undefined);
      const valid =
        row &&
        task &&
        row.lease === guard.lease &&
        task.lease === guard.lease &&
        row.phase === guard.expectedPhase &&
        allowed[row.phase].includes(next);
      const now = this.clock.now();
      // Completion remains disabled until the pipeline can establish the full trusted check set.
      if (!valid || next === "done") {
        this.db
          .prepare("INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, ?, ?, ?)")
          .run(
            now,
            row?.task_id ?? null,
            guard.attemptId,
            "kernel",
            "transition_rejected",
            JSON.stringify({ guard, next, reason }),
          );
        return false;
      }
      const terminal = next === "failed";
      this.db
        .prepare("UPDATE attempt SET phase = ?, phase_since = ?, ended_at = ?, end_reason = ? WHERE id = ?")
        .run(next, now, terminal ? now : null, terminal ? reason : null, guard.attemptId);
      this.db
        .prepare("INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, ?, ?, ?)")
        .run(
          now,
          row.task_id,
          guard.attemptId,
          "kernel",
          "transition",
          JSON.stringify({ from: row.phase, to: next, reason, ...(step ? { step } : {}) }),
        );
      return true;
    });
  }
}
