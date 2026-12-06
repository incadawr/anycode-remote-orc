import type { DatabaseSync } from "node:sqlite";
import { randomUUID } from "node:crypto";
import { providerAuthEnvNames, type Config } from "../config.js";
import { Kernel, type Guard, type Phase } from "../kernel/index.js";
import type { Clock } from "../util/clock.js";
import type { Slots } from "../slots/index.js";
import type { SessionsClient } from "../anycode/client.js";
import { Pipeline, TurnFailure } from "../pipeline/index.js";
import { closeOrphans, sendStep, DeliveryFailure } from "../pipeline/session.js";
import { Doctor } from "../doctor/index.js";
import { writeReport } from "../report/index.js";
import { runWindow } from "./window.js";
import { acquireRunLock } from "./lock.js";

async function runQueueLocked(
  db: DatabaseSync,
  kernel: Kernel,
  client: SessionsClient,
  slots: Slots,
  config: Config,
  clock: Clock,
  deadline: number,
): Promise<string> {
  const runId = randomUUID();
  db.prepare("INSERT INTO run (id, started_at, until) VALUES (?, ?, ?)").run(runId, clock.now(), deadline);
  const paths = await slots.init();
  paths.forEach((p, i) => kernel.registerSlot(`slot-${i + 1}`, p));
  try {
    await closeOrphans(kernel, client);
  } catch (error) {
    kernel.journal("server_unreachable", { error: String(error) });
  }
  const doctor = new Doctor(db, clock, config);
  const pipeline = new Pipeline(db, kernel, client, slots, config, clock, doctor);
  const active = new Map<string, Promise<void>>();
  const terminal = db
    .prepare("SELECT a.id FROM attempt a JOIN slot s ON s.attempt_id = a.id WHERE a.phase IN ('done','failed')")
    .all() as Array<{ id: string }>;
  for (const attempt of terminal) await pipeline.cleanTerminal(attempt.id);
  const nextEligible = new Map<string, number>();
  let nextProbe = 0;
  const start = (id: string) => {
    if (!active.has(id) && (nextEligible.get(id) ?? 0) <= clock.now()) {
      const promise = pipeline
        .run(id)
        .catch(async (e) => {
          kernel.journal("pipeline_error", { attemptId: id, error: String(e) });
          if (e instanceof TurnFailure || e instanceof DeliveryFailure) {
            const attempt = db.prepare("SELECT phase, lease FROM attempt WHERE id = ? AND ended_at IS NULL").get(id) as
              { phase: Phase; lease: number } | undefined;
            if (attempt)
              try {
                kernel.failInfra(
                  { attemptId: id, lease: attempt.lease, expectedPhase: attempt.phase },
                  e instanceof DeliveryFailure ? "delivery_unknown" : "turn_failed",
                  config.limits.maxInfraRetries,
                );
                await pipeline.cleanTerminal(id);
              } catch {
                /* A concurrent owner action fenced this result. */
              }
            return;
          }
          if (!/Session unavailable|Session closed|not_found/.test(String(e))) return;
          try {
            const attempt = db.prepare("SELECT phase, lease FROM attempt WHERE id = ? AND ended_at IS NULL").get(id) as
              { phase: Phase; lease: number } | undefined;
            if (!attempt || !["executing", "reviewing"].includes(attempt.phase)) return;
            const role = attempt.phase === "executing" ? "executor" : "reviewer";
            const health = db.prepare("SELECT state FROM provider WHERE id = ?").get(config.roles[role].provider) as
              { state: string } | undefined;
            if (health?.state !== "up") return;
            const stored = db
              .prepare("SELECT anycode_session_id FROM session WHERE attempt_id = ? AND role = ?")
              .get(id, role) as { anycode_session_id: string | null } | undefined;
            if (!stored?.anycode_session_id) return;
            const list = await client.call<{ sessions: Array<{ sessionId: string }> }>("list_sessions");
            if (!list.sessions.some((s) => s.sessionId === stored.anycode_session_id)) {
              kernel.failInfra(
                { attemptId: id, lease: attempt.lease, expectedPhase: attempt.phase },
                "session_lost",
                config.limits.maxInfraRetries,
              );
              await pipeline.cleanTerminal(id);
            }
          } catch {
            /* Leave state unknown until the server can be reconciled. */
          }
        })
        .finally(() => {
          active.delete(id);
          nextEligible.set(id, clock.now() + 1000);
        });
      active.set(id, promise);
    }
  };
  await runWindow(clock, deadline, async () => {
    if (clock.now() >= nextProbe) {
      await doctor.probeAll();
      nextProbe = clock.now() + config.limits.probeIntervalSec * 1000;
    }
    const cleanup = db
      .prepare("SELECT a.id FROM attempt a JOIN slot s ON s.attempt_id = a.id WHERE a.phase IN ('done','failed')")
      .all() as Array<{ id: string }>;
    for (const item of cleanup) if (!active.has(item.id)) await pipeline.cleanTerminal(item.id);
    const outstanding = db
      .prepare("SELECT id FROM attempt WHERE phase NOT IN ('done','failed') ORDER BY started_at")
      .all() as Array<{ id: string }>;
    for (const attempt of outstanding)
      if (active.size < Math.min(config.run.maxParallel, config.slots.count)) start(attempt.id);
    const queued = db
      .prepare("SELECT id FROM task WHERE state = 'queued' ORDER BY priority DESC, created_at")
      .all() as Array<{ id: string }>;
    const unhealthy = db
      .prepare("SELECT id FROM provider WHERE state IN ('down', 'throttled', 'needs_owner')")
      .all() as Array<{ id: string }>;
    const used = db.prepare("SELECT tokens_used, usd_used FROM run WHERE id = ?").get(runId) as {
      tokens_used: number;
      usd_used: number;
    };
    const capped =
      (config.run.tokensCap !== undefined && used.tokens_used >= config.run.tokensCap) ||
      (config.run.usdCap !== undefined && used.usd_used >= config.run.usdCap);
    for (const task of queued) {
      if (
        capped ||
        clock.now() >= deadline ||
        active.size >= Math.min(config.run.maxParallel, config.slots.count) ||
        unhealthy.some((p) => p.id === config.roles.executor.provider)
      )
        break;
      const attempt = kernel.startAttempt(task.id, runId);
      if (attempt) start(attempt.attemptId);
    }
    if (!active.size && !outstanding.length && (!queued.length || capped)) return false;
    if (!active.size && !outstanding.length && !unhealthy.some((p) => p.id === config.roles.executor.provider))
      return false;
    const timer = new AbortController();
    try {
      await Promise.race([...active.values(), clock.sleep(1000, timer.signal)]);
    } finally {
      timer.abort();
    }
    return true;
  });
  if (active.size) {
    const sessions = db
      .prepare(
        "SELECT s.id, s.anycode_session_id, a.id AS attempt_id, a.lease, a.phase FROM session s JOIN attempt a ON a.id = s.attempt_id WHERE ((a.phase = 'executing' AND s.role = 'executor') OR (a.phase = 'reviewing' AND s.role = 'reviewer')) AND s.anycode_session_id IS NOT NULL",
      )
      .all() as Array<{ id: string; anycode_session_id: string; attempt_id: string; lease: number; phase: Phase }>;
    for (const s of sessions) {
      const guard: Guard = { attemptId: s.attempt_id, lease: s.lease, expectedPhase: s.phase };
      try {
        await sendStep(
          kernel,
          client,
          guard,
          s.id,
          s.anycode_session_id,
          `window-wrap-${runId}`,
          "Wrap up and commit now.",
          "steer",
        );
      } catch (e) {
        kernel.journal("wrap_failed", { error: String(e) });
      }
    }
    const grace = new AbortController();
    try {
      await Promise.race([Promise.all([...active.values()]), clock.sleep(config.run.graceMin * 60_000, grace.signal)]);
    } finally {
      grace.abort();
    }
    pipeline.stop();
    for (const s of sessions)
      if (active.has(s.attempt_id))
        await client.call("cancel_turn", { sessionId: s.anycode_session_id }).catch(() => {});
    await client.close().catch(() => {});
    await Promise.all([...active.values()]);
  }
  db.prepare("UPDATE run SET ended_at = ? WHERE id = ?").run(clock.now(), runId);
  await writeReport(db, config.dataDir, undefined, providerAuthEnvNames(config));
  return runId;
}

export async function runQueue(
  db: DatabaseSync,
  kernel: Kernel,
  client: SessionsClient,
  slots: Slots,
  config: Config,
  clock: Clock,
  deadline: number,
): Promise<string> {
  const release = await acquireRunLock(config.dataDir);
  try {
    return await runQueueLocked(db, kernel, client, slots, config, clock, deadline);
  } finally {
    await release();
  }
}
