import { describe, expect, it } from "vitest";
import { openDb } from "../src/kernel/db.js";
import { Kernel } from "../src/kernel/index.js";

describe("kernel transition fencing", () => {
  it("reserves one slot atomically and waits for dependencies", () => {
    const db = openDb(":memory:");
    const kernel = new Kernel(db, { now: () => 1, sleep: async () => {} });
    kernel.registerSlot("slot-1", "/slot-1");
    kernel.importTask({ id: "a", title: "A", body: "", priority: 0, deps: [], checksProfile: "default" });
    kernel.importTask({ id: "b", title: "B", body: "", priority: 0, deps: ["a"], checksProfile: "default" });
    expect(kernel.startAttempt("b")).toBeUndefined();
    expect(kernel.startAttempt("a")).toMatchObject({ lease: 1, expectedPhase: "slot_wait" });
    expect(kernel.startAttempt("a")).toBeUndefined();
    db.close();
  });
  it("rejects stale leases, wrong phases and unverified completion while journalling them", () => {
    const db = openDb(":memory:");
    db.prepare(
      "INSERT INTO task (id, title, body_md, lease, state, created_at, updated_at) VALUES ('t', 'T', '', 2, 'running', 0, 0)",
    ).run();
    db.prepare(
      "INSERT INTO attempt (id, task_id, n, lease, phase, started_at, phase_since) VALUES ('a', 't', 1, 2, 'executing', 0, 0)",
    ).run();
    const kernel = new Kernel(db, { now: () => 42, sleep: async () => {} });
    expect(kernel.transition({ attemptId: "a", lease: 1, expectedPhase: "executing" }, "checking", "late")).toBe(false);
    expect(kernel.transition({ attemptId: "a", lease: 2, expectedPhase: "reviewing" }, "done", "approve")).toBe(false);
    expect(kernel.transition({ attemptId: "a", lease: 2, expectedPhase: "executing" }, "checking", "finished")).toBe(
      true,
    );
    expect(db.prepare("SELECT phase FROM attempt WHERE id = ?").get("a")).toMatchObject({ phase: "checking" });
    expect(db.prepare("SELECT count(*) AS n FROM event").get()).toMatchObject({ n: 3 });
    db.close();
  });
  it("counts turn usage once and journals stale evidence requests", () => {
    const db = openDb(":memory:");
    const kernel = new Kernel(db, { now: () => 10, sleep: async () => {} });
    db.prepare("INSERT INTO run (id, started_at, until) VALUES ('r', 0, 100)").run();
    db.prepare(
      "INSERT INTO task (id, title, body_md, lease, state, created_at, updated_at) VALUES ('t', 'T', '', 2, 'running', 0, 0)",
    ).run();
    db.prepare(
      "INSERT INTO attempt (id, task_id, n, lease, phase, run_id, started_at, phase_since) VALUES ('a', 't', 1, 2, 'executing', 'r', 0, 0)",
    ).run();
    const guard = { attemptId: "a", lease: 2, expectedPhase: "executing" as const };
    kernel.recordUsage(guard, "message", 10, 0.1);
    kernel.recordUsage(guard, "message", 10, 0.1);
    expect(db.prepare("SELECT tokens_used, usd_used FROM run WHERE id = ?").get("r")).toMatchObject({
      tokens_used: 10,
      usd_used: 0.1,
    });
    expect(() => kernel.setHead({ ...guard, lease: 1 }, "a".repeat(40))).toThrow("Stale transition guard");
    expect(db.prepare("SELECT count(*) AS n FROM event WHERE type = 'transition_rejected'").get()).toMatchObject({
      n: 1,
    });
    db.close();
  });
  it("retries an infrastructure failure from the last recorded head while preserving the original base", () => {
    const db = openDb(":memory:");
    const kernel = new Kernel(db, { now: () => 10, sleep: async () => {} });
    kernel.registerSlot("slot-1", "/slot-1");
    kernel.importTask({ id: "a", title: "A", body: "", priority: 1, deps: [], checksProfile: "default" });
    const start = kernel.startAttempt("a")!;
    kernel.transition(start, "preparing", "allocated");
    const preparing = { ...start, expectedPhase: "preparing" as const };
    kernel.setPrepared(preparing, "a".repeat(40), "orc/a-a1");
    kernel.transition(preparing, "executing", "prepared");
    const executing = { ...start, expectedPhase: "executing" as const };
    kernel.setHead(executing, "b".repeat(40));
    kernel.failInfra(executing, "session_lost", 1);
    kernel.releaseTerminal({ ...start, expectedPhase: "failed" });
    const retry = kernel.startAttempt("a")!;
    expect(db.prepare("SELECT base_sha, start_sha FROM attempt WHERE id = ?").get(retry.attemptId)).toMatchObject({
      base_sha: "a".repeat(40),
      start_sha: "b".repeat(40),
    });
    expect(db.prepare("SELECT infra_retries_used FROM task WHERE id = ?").get("a")).toMatchObject({
      infra_retries_used: 1,
    });
    db.close();
  });
});

it("stores completed answers under the attempt fence, including empty answers", () => {
  const db = openDb(":memory:");
  const kernel = new Kernel(db, { now: () => 1, sleep: async () => {} });
  try {
    db.prepare(
      "INSERT INTO task (id, title, body_md, lease, state, created_at, updated_at) VALUES ('t','T','',1,'running',0,0)",
    ).run();
    db.prepare(
      "INSERT INTO attempt (id, task_id, n, lease, phase, started_at, phase_since) VALUES ('a','t',1,1,'executing',0,0)",
    ).run();
    const guard = { attemptId: "a", lease: 1, expectedPhase: "executing" as const };
    const session = kernel.sessionIntent(guard, "executor", "core");
    kernel.bindSession(guard, session.id, "remote");
    const intent = kernel.messageIntent(guard, session.id, "execute", "work", "next_turn");
    kernel.markMessage(guard, intent.key, "prepared", "sending");
    kernel.markMessage(guard, intent.key, "sending", "delivered", "message");
    expect(() => kernel.completeStep({ ...guard, lease: 2 }, "execute", "execute", "bad")).toThrow(
      "Stale transition guard",
    );
    kernel.completeStep(guard, "execute", "execute", "");
    expect(kernel.completedStep(guard, "execute", "work")).toBe("");
    expect(() => kernel.completedStep(guard, "execute", "different")).toThrow("mismatch");
  } finally {
    db.close();
  }
});
