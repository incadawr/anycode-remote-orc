import type { DatabaseSync } from "node:sqlite";
import { execFile } from "node:child_process";
import { lstat, mkdir, readFile, writeFile } from "node:fs/promises";
import { createHash } from "node:crypto";
import { join } from "node:path";
import { promisify } from "node:util";
import { providerAuthEnvNames, type Config } from "../config.js";
import { Kernel, type Guard, type Phase } from "../kernel/index.js";
import type { Clock } from "../util/clock.js";
import { SessionsClient } from "../anycode/client.js";
import { Slots } from "../slots/index.js";
import { approvePending, NeedsHumanError } from "../approver/index.js";
import { assertCleanHead, protectedChanges, runCheck } from "./checks.js";
import { parseReview } from "./review.js";
import { ensureSession, sendStep, DeliveryFailure } from "./session.js";
import { Doctor } from "../doctor/index.js";

const exec = promisify(execFile);
async function git(cwd: string, ...args: string[]) {
  return (await exec("git", args, { cwd, maxBuffer: 8 * 1024 * 1024 })).stdout.trim();
}
export function failureSignature(name: string, exitCode: number | null, log: string): string {
  const line = log.split("\n").find((line) => /\b(error|failed|failure|exception|fatal|assertion)\b/i.test(line));
  const detail = line?.trim() || createHash("sha256").update(log.slice(-8192)).digest("hex").slice(0, 16);
  return `${name}: exit ${exitCode ?? "signal"}: ${detail}`;
}
async function progressFingerprint(cwd: string): Promise<string> {
  const hash = createHash("sha256");
  hash.update(await git(cwd, "rev-parse", "HEAD"));
  hash.update(await git(cwd, "diff", "--binary", "HEAD"));
  const files = await git(cwd, "ls-files", "--others", "--exclude-standard", "-z");
  for (const file of files.split("\0").filter(Boolean).sort()) {
    hash.update(file);
    try {
      const stat = await lstat(join(cwd, file));
      hash.update(`${stat.size}:${stat.mtimeMs}:${stat.ctimeMs}`);
    } catch {
      hash.update("missing");
    }
  }
  return hash.digest("hex");
}
type Attempt = {
  end_reason: string | null;
  id: string;
  task_id: string;
  n: number;
  lease: number;
  phase: Phase;
  base_sha: string | null;
  start_sha: string | null;
  head_sha: string | null;
  branch: string | null;
  path: string;
  title: string;
  body_md: string;
  checks_profile: string;
  rework_used: number;
};
export class TurnFailure extends Error {}

export class Pipeline {
  readonly db: DatabaseSync;
  readonly kernel: Kernel;
  readonly client: SessionsClient;
  readonly slots: Slots;
  readonly config: Config;
  readonly clock: Clock;
  private nextRevive = 0;
  private readonly doctor: Doctor;
  private readonly stopping = new AbortController();
  stop(): void {
    this.stopping.abort();
  }
  private readonly attemptSignals = new Map<string, AbortController>();
  private readonly roleActive = { executor: 0, reviewer: 0 };
  private readonly roleWaiters: Record<"executor" | "reviewer", Array<() => void>> = { executor: [], reviewer: [] };
  constructor(
    db: DatabaseSync,
    kernel: Kernel,
    client: SessionsClient,
    slots: Slots,
    config: Config,
    clock: Clock,
    doctor?: Doctor,
  ) {
    this.db = db;
    this.kernel = kernel;
    this.client = client;
    this.slots = slots;
    this.config = config;
    this.clock = clock;
    this.doctor = doctor ?? new Doctor(db, clock, config);
  }
  private attempt(id: string): Attempt {
    const row = this.db
      .prepare(
        "SELECT a.*, s.path, t.title, t.body_md, t.checks_profile, t.rework_used FROM attempt a JOIN task t ON t.id = a.task_id JOIN slot s ON s.id = a.slot WHERE a.id = ?",
      )
      .get(id) as unknown as Attempt | undefined;
    if (!row) throw new Error("Attempt unavailable");
    return row;
  }
  private guard(a: Attempt): Guard {
    return { attemptId: a.id, lease: a.lease, expectedPhase: a.phase };
  }
  private move(a: Attempt, phase: Phase, reason: string, step?: string): void {
    if (!this.kernel.transition(this.guard(a), phase, reason, step)) throw new Error("Rejected transition");
  }
  private async prompt(
    name: "executor" | "reviewer" | "rework" | "nudge",
    values: Record<string, string> = {},
  ): Promise<string> {
    const path = this.config.prompts[name] ?? new URL(`../../prompts/${name}.md`, import.meta.url);
    const template = await readFile(path, "utf8");
    return template.replace(/\{\{([A-Za-z]+)\}\}/g, (_match, key: string) => values[key] ?? "").trimEnd();
  }
  private async turn(a: Attempt, role: "executor" | "reviewer", step: string, prompt: string): Promise<string> {
    const limit = this.config.run.roleConcurrency?.[role] ?? this.config.slots.count;
    if (this.roleActive[role] >= limit) await new Promise<void>((resolve) => this.roleWaiters[role].push(resolve));
    else this.roleActive[role]++;
    try {
      return await this.doTurn(a, role, step, prompt);
    } finally {
      const next = this.roleWaiters[role].shift();
      if (next) next();
      else this.roleActive[role]--;
    }
  }
  private async doTurn(a: Attempt, role: "executor" | "reviewer", step: string, prompt: string): Promise<string> {
    if (this.stopping.signal.aborted || this.attemptSignals.get(a.id)?.signal.aborted)
      throw new Error("run stopped or fenced");
    const guard = this.guard(a);
    const config = this.config.roles[role];
    const originalStep = step;
    const completed = this.kernel.completedStep(guard, originalStep, prompt);
    if (completed !== undefined) return completed;
    const health = this.db.prepare("SELECT state FROM provider WHERE id = ?").get(config.provider) as
      { state: string } | undefined;
    if (health?.state === "down") {
      this.move(a, "suspended", "provider down", originalStep);
      this.kernel.incidentAttempt(config.provider, a.id, false);
      throw new Error("provider suspended");
    }
    const remote = await ensureSession(this.kernel, this.client, guard, role, config, a.path);
    const local = this.kernel.sessionIntent(guard, role, config.engine, config.model).id;
    const revivals = this.db
      .prepare(
        "SELECT COUNT(*) AS n FROM event WHERE attempt_id = ? AND type = 'transition' AND json_extract(data_json, '$.to') = 'suspended' AND json_extract(data_json, '$.step') = ?",
      )
      .get(a.id, originalStep) as { n: number };
    if (
      revivals.n &&
      this.db.prepare("SELECT key FROM message_intent WHERE attempt_id = ? AND step = ?").get(a.id, step)
    ) {
      step = `${step}-revive-${revivals.n}`;
      prompt = `Continue the previous task.\n\n${prompt}`;
    }
    let messageStep = step;
    let messagePrompt = prompt;
    let message = await sendStep(
      this.kernel,
      this.client,
      guard,
      local,
      remote,
      messageStep,
      messagePrompt,
      "next_turn",
    );
    const continued = this.db
      .prepare("SELECT key FROM message_intent WHERE attempt_id = ? AND step = ?")
      .get(a.id, `${step}-continue`);
    if (continued) {
      messageStep = `${step}-continue`;
      messagePrompt = "Continue the previous task and finish.";
      message = await sendStep(this.kernel, this.client, guard, local, remote, messageStep, messagePrompt, "next_turn");
    }
    this.kernel.sessionState(guard, local, "running");
    const messageTime = this.db.prepare("SELECT created_at FROM message_intent WHERE message_id = ?").get(message) as
      { created_at: number } | undefined;
    let since = messageTime?.created_at ?? this.clock.now();
    let hardSince = since;
    let nudgeCount = (
      this.db
        .prepare("SELECT COUNT(*) AS n FROM message_intent WHERE attempt_id = ? AND step LIKE ?")
        .get(a.id, `${step}-nudge-%`) as { n: number }
    ).n;
    let soft = nudgeCount > 0;
    let fingerprint = await progressFingerprint(a.path);
    for (;;) {
      if (this.stopping.signal.aborted || this.attemptSignals.get(a.id)?.signal.aborted)
        throw new Error("run stopped or fenced");
      let approvals: number;
      try {
        approvals = await approvePending(
          this.client,
          this.kernel,
          remote,
          role,
          this.config.approvals,
          providerAuthEnvNames(this.config),
        );
      } catch (error) {
        if (error instanceof NeedsHumanError) this.kernel.park(guard, "needs_human");
        throw error;
      }
      type TurnResult = {
        status: string;
        latestResult?: {
          publicAnswer?: string;
          terminalReason?: string;
          usage?: { totalTokens?: number; usd?: number };
          source?: string;
          requestId?: string;
          deliveredMessageIds?: string[];
        };
      };
      let result: TurnResult;
      let unavailable = false;
      try {
        result = await this.client.call<TurnResult>("wait_for_result", {
          sessionId: remote,
          messageId: message,
          timeoutMs: 1000,
        });
      } catch (error) {
        if (!/Message unavailable|not_found/i.test(String(error))) throw error;
        result = { status: "unknown" };
        unavailable = true;
      }
      if (result.status === "unknown") {
        await this.client.call("get_session_status", { sessionId: remote });
        let delivery: { state?: string } | undefined;
        try {
          delivery = await this.client.call<{ state?: string }>("get_message_status", { messageId: message });
        } catch (error) {
          if (!/Message unavailable|not_found/i.test(String(error))) throw error;
        }
        const latest = await this.client.call<{ latestResult?: TurnResult["latestResult"] }>("get_session_result", {
          sessionId: remote,
        });
        const correlated =
          latest.latestResult?.source === "live_turn" &&
          (latest.latestResult.requestId === message || latest.latestResult.deliveredMessageIds?.includes(message));
        if (correlated) result = { status: "done", latestResult: latest.latestResult };
        else if (delivery?.state === "rejected") result = { status: "rejected" };
        else if (unavailable) {
          message = await sendStep(
            this.kernel,
            this.client,
            guard,
            local,
            remote,
            messageStep,
            messagePrompt,
            "next_turn",
            true,
          );
          continue;
        } else {
          if (!this.kernel.reconcileDelivery(guard, messageStep)) throw new DeliveryFailure("delivery_unknown");
          throw new Error("Message delivery remains unknown");
        }
      }
      if (result.status === "pending") {
        const next = await progressFingerprint(a.path);
        if (next !== fingerprint || approvals) {
          since = this.clock.now();
          soft = false;
          fingerprint = next;
        }
        const provider = this.db.prepare("SELECT state FROM provider WHERE id = ?").get(config.provider) as
          { state: string } | undefined;
        if (provider?.state === "down") {
          since = this.clock.now();
          hardSince = since;
          await this.clock.sleep(1000);
          continue;
        }
        const elapsed = this.clock.now() - since;
        if (this.clock.now() - hardSince >= this.config.limits.turnHardMin * 60_000) {
          await this.client.call("cancel_turn", { sessionId: remote });
          if (!this.kernel.hardTimeout(guard, originalStep)) {
            this.kernel.park(guard, "hard_timeout");
            throw new Error("hard_timeout");
          }
          messageStep = `${step}-continue`;
          messagePrompt = "Continue the previous task and finish.";
          message = await sendStep(
            this.kernel,
            this.client,
            guard,
            local,
            remote,
            messageStep,
            messagePrompt,
            "next_turn",
          );
          since = this.clock.now();
          hardSince = since;
          soft = false;
        } else if (!soft && elapsed >= this.config.limits.turnSoftMin * 60_000) {
          await sendStep(
            this.kernel,
            this.client,
            guard,
            local,
            remote,
            `${step}-nudge-${nudgeCount++}`,
            await this.prompt("nudge"),
            "steer",
          );
          soft = true;
        }
        await this.clock.sleep(100);
        continue;
      }
      if (result.status !== "done" || result.latestResult?.terminalReason !== "completed") {
        if (this.stopping.signal.aborted || this.attemptSignals.get(a.id)?.signal.aborted)
          throw new Error("run stopped or fenced");
        if (result.status === "unknown" || result.latestResult?.terminalReason === "unknown")
          throw new Error("Message result remains unknown");
        this.kernel.sessionState(guard, local, "idle");
        const health = this.doctor.observeFailure(config.provider, remote, result.latestResult?.publicAnswer ?? "");
        if (health === "down" || health === "throttled" || health === "needs_owner") {
          this.move(a, "suspended", `provider ${health}`, originalStep);
          this.kernel.incidentAttempt(config.provider, a.id, false);
          throw new Error("provider suspended");
        }
        throw new TurnFailure(`Turn ended: ${result.status}/${result.latestResult?.terminalReason ?? "unknown"}`);
      }
      const answer = result.latestResult.publicAnswer ?? "";
      this.kernel.completeStep(guard, originalStep, messageStep, answer);
      this.kernel.sessionState(guard, local, "idle");
      const usage = result.latestResult?.usage;
      if (usage && (typeof usage.totalTokens === "number" || typeof usage.usd === "number"))
        this.kernel.recordUsage(guard, message, usage.totalTokens ?? 0, usage.usd ?? 0);
      return answer;
    }
  }
  async run(id: string): Promise<void> {
    const controller = new AbortController();
    this.attemptSignals.set(id, controller);
    const onStop = () => controller.abort();
    this.stopping.signal.addEventListener("abort", onStop);
    const timer = setInterval(() => {
      const a = this.db
        .prepare(
          "SELECT a.phase, a.lease, t.lease AS task_lease FROM attempt a JOIN task t ON t.id = a.task_id WHERE a.id = ?",
        )
        .get(id) as { phase: string; lease: number; task_lease: number } | undefined;
      if (!a || a.lease !== a.task_lease || a.phase === "failed") controller.abort();
    }, 100);
    try {
      await this.execute(id);
    } finally {
      clearInterval(timer);
      this.stopping.signal.removeEventListener("abort", onStop);
      this.attemptSignals.delete(id);
      await this.cleanTerminal(id);
    }
  }
  async cleanTerminal(id: string): Promise<void> {
    const a = this.attempt(id);
    if (a.phase !== "done" && a.phase !== "failed") return;
    const sessions = this.db
      .prepare(
        "SELECT id, anycode_session_id FROM session WHERE attempt_id = ? AND anycode_session_id IS NOT NULL AND state != 'ended'",
      )
      .all(id) as Array<{ id: string; anycode_session_id: string }>;
    let safe = true;
    for (const session of sessions) {
      try {
        if (["park", "cancel", "requeue"].includes(a.end_reason ?? ""))
          await this.client.call("cancel_turn", { sessionId: session.anycode_session_id }).catch(() => {});
        await this.client.call("close_session", { sessionId: session.anycode_session_id });
        this.kernel.endTerminalSession(this.guard(a), session.id);
      } catch (error) {
        if (/not_found|Session unavailable|Session closed/.test(String(error)))
          this.kernel.endTerminalSession(this.guard(a), session.id);
        else {
          safe = false;
          this.kernel.journal("session_close_failed", { sessionId: session.anycode_session_id, error: String(error) });
        }
      }
    }
    if (safe) this.kernel.releaseTerminal(this.guard(a));
  }
  private async execute(id: string): Promise<void> {
    for (;;) {
      if (this.stopping.signal.aborted) return;
      const a = this.attempt(id);
      const g = this.guard(a);
      const profile = this.config.checks[a.checks_profile];
      if (!profile) {
        this.kernel.park(g, "unknown_checks_profile");
        return;
      }
      if (a.phase === "slot_wait") {
        this.move(a, "preparing", "slot allocated");
        continue;
      }
      if (a.phase === "suspended") {
        const event = this.db
          .prepare(
            "SELECT data_json FROM event WHERE attempt_id = ? AND type = 'transition' AND json_extract(data_json, '$.to') = 'suspended' ORDER BY id DESC LIMIT 1",
          )
          .get(a.id) as { data_json: string } | undefined;
        const previous = event ? (JSON.parse(event.data_json) as { from: Phase }).from : undefined;
        if (previous !== "executing" && previous !== "reviewing") throw new Error("Unknown suspended phase");
        const provider = this.config.roles[previous === "executing" ? "executor" : "reviewer"].provider;
        const health = this.db.prepare("SELECT state FROM provider WHERE id = ?").get(provider) as
          { state: string } | undefined;
        if (health?.state !== "up") return;
        if (this.clock.now() < this.nextRevive) return;
        this.nextRevive = this.clock.now() + 60_000 / this.config.limits.revivePerMin;
        this.move(a, previous, "provider recovered");
        this.kernel.incidentAttempt(provider, a.id, true);
        continue;
      }
      if (a.phase === "preparing") {
        if (!a.base_sha || !a.branch) {
          const plan = await this.slots.plan(a.task_id, a.n, a.start_sha ?? undefined);
          this.kernel.setPrepared(g, a.base_sha ?? plan.baseSha, plan.branch, plan.baseSha);
          continue;
        }
        await this.slots.prepare(a.path, a.task_id, a.n, { baseSha: a.start_sha ?? a.base_sha, branch: a.branch });
        this.move(a, "executing", "slot prepared");
        continue;
      }
      if (a.phase === "executing") {
        const last = this.db
          .prepare("SELECT data_json FROM event WHERE task_id = ? AND type = 'rework' ORDER BY id DESC LIMIT 1")
          .get(a.task_id) as { data_json: string } | undefined;
        const rework = last ? (JSON.parse(last.data_json) as { phase?: string }) : undefined;
        const failed =
          rework?.phase === "checking"
            ? (this.db
                .prepare(
                  "SELECT log_path FROM check_run WHERE attempt_id = ? AND sha = ? AND state = 'failed' ORDER BY rowid DESC LIMIT 1",
                )
                .get(a.id, a.head_sha) as { log_path: string | null } | undefined)
            : undefined;
        const checkOutput = failed?.log_path
          ? await readFile(failed.log_path, "utf8")
              .then((text) => text.slice(0, 16000))
              .catch(() => "")
          : "";
        const taskPrompt = a.rework_used
          ? await this.prompt("rework", { findings: last?.data_json ?? "", checkOutput })
          : await this.prompt("executor", {
              protectedPaths: JSON.stringify(profile.protectedPaths),
              title: a.title,
              body: a.body_md,
            });
        await this.turn(a, "executor", `execute-${a.rework_used}`, taskPrompt);
        if (await git(a.path, "status", "--porcelain", "--untracked-files=all"))
          await this.turn(a, "executor", `commit-${a.rework_used}`, "Commit all your work now.");
        const sha = await git(a.path, "rev-parse", "HEAD");
        try {
          await assertCleanHead(a.path, sha);
          if (a.rework_used && sha === a.head_sha) throw new Error("No rework commit");
          this.kernel.setHead(g, sha);
        } catch {
          this.kernel.park(g, "no_commit");
          return;
        }
        this.move(a, "checking", "executor complete");
        continue;
      }
      if (a.phase === "checking") {
        if (!a.head_sha || !a.base_sha) throw new Error("Missing SHA");
        const dir = join(this.config.dataDir, "logs", a.id, a.head_sha);
        await mkdir(dir, { recursive: true });
        const changed = await protectedChanges(a.path, a.base_sha, a.head_sha, profile.protectedPaths);
        const protectedCheck = this.db
          .prepare(
            "SELECT id FROM check_run WHERE attempt_id = ? AND sha = ? AND name = '@protected' AND cmd = ? AND state = 'passed'",
          )
          .get(a.id, a.head_sha, JSON.stringify(profile.protectedPaths));
        if (!protectedCheck || changed.length) {
          await writeFile(join(dir, "protected.log"), changed.join("\n"));
          this.kernel.recordCheck(g, {
            sha: a.head_sha,
            name: "@protected",
            cmd: JSON.stringify(profile.protectedPaths),
            exitCode: changed.length ? 1 : 0,
            durationMs: 0,
            logPath: join(dir, "protected.log"),
            timedOut: false,
          });
        }
        if (changed.length) {
          this.kernel.park(g, "protected_path");
          return;
        }
        let failure = "";
        for (const check of profile.commands) {
          const previous = this.db
            .prepare(
              "SELECT id FROM check_run WHERE attempt_id = ? AND sha = ? AND name = ? AND cmd = ? AND state = 'passed' ORDER BY rowid DESC LIMIT 1",
            )
            .get(a.id, a.head_sha, check.name, check.cmd);
          if (previous) continue;
          let result;
          try {
            result = await runCheck(
              a.path,
              a.head_sha,
              check,
              dir,
              this.clock,
              this.attemptSignals.get(id)?.signal ?? this.stopping.signal,
              profile.env,
            );
          } catch (error) {
            this.kernel.park(g, `check_invalid: ${String(error)}`);
            return;
          }
          if (this.stopping.signal.aborted || this.attemptSignals.get(id)?.signal.aborted) return;
          this.kernel.recordCheck(g, { ...result, sha: a.head_sha });
          if (result.exitCode !== 0 || result.timedOut) {
            const log = await readFile(result.logPath, "utf8");
            failure = failureSignature(check.name, result.exitCode, log);
            break;
          }
        }
        if (failure) {
          if (!this.kernel.rework(g, failure, this.config.limits.maxRework)) {
            this.kernel.park(g, failure);
            return;
          }
          continue;
        }
        this.move(a, "reviewing", "checks passed");
        continue;
      }
      if (a.phase === "reviewing") {
        if (!a.head_sha || !a.base_sha) throw new Error("Missing SHA");
        const prompt = await this.prompt("reviewer", { head: a.head_sha, base: a.base_sha });
        let answer = await this.turn(a, "reviewer", `review-${a.head_sha}`, prompt);
        let review = parseReview(answer);
        if (!review) {
          answer = await this.turn(a, "reviewer", `format-${a.head_sha}`, "Answer in the required fenced JSON format.");
          review = parseReview(answer);
        }
        try {
          await assertCleanHead(a.path, a.head_sha);
        } catch {
          this.kernel.park(g, "review_modified_tree");
          return;
        }
        if (!review) {
          this.kernel.park(g, "review_unparseable");
          return;
        }
        const dir = join(this.config.dataDir, "logs", a.id, a.head_sha);
        await mkdir(dir, { recursive: true });
        const rawPath = join(dir, "review.md");
        await writeFile(rawPath, answer);
        this.kernel.recordReview(g, { sha: a.head_sha, ...review, rawPath });
        if (review.verdict === "APPROVE") {
          if (!this.kernel.finish(g)) throw new Error("Acceptance evidence incomplete");
          return;
        }
        if (!this.kernel.rework(g, JSON.stringify(review.findings), this.config.limits.maxRework)) {
          this.kernel.park(g, "review_changes");
          return;
        }
        continue;
      }
      return;
    }
  }
}
