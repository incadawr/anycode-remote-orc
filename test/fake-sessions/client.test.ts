import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { SessionsClient } from "../../src/anycode/client.js";
import { FakeSessions } from "./index.js";
import { openDb } from "../../src/kernel/db.js";
import { Kernel } from "../../src/kernel/index.js";
import { closeOrphans, ensureSession, sendStep } from "../../src/pipeline/session.js";
import { approvePending } from "../../src/approver/index.js";

it("uses MCP, deduplicates messages and reconnects after server restart with a rotated token", async () => {
  const dir = await mkdtemp(join(tmpdir(), "orc-fake-"));
  const discovery = join(dir, "discovery.json");
  const fake = new FakeSessions(discovery, async () => "ok", ["/slot"]);
  const client = new SessionsClient(discovery);
  try {
    await fake.start();
    const session = await client.call<{ sessionId: string }>("create_session", { workspace: "/slot", handle: "t" });
    const args = { sessionId: session.sessionId, payload: "work", mode: "next_turn", idempotencyKey: "key" };
    const first = await client.call<{ envelope: { messageId: string } }>("send_message", args);
    const second = await client.call<{ envelope: { messageId: string } }>("send_message", args);
    expect(second.envelope.messageId).toBe(first.envelope.messageId);
    expect(fake.deliveries).toEqual(["key"]);
    await fake.restart();
    expect((await client.call<{ sessions: unknown[] }>("list_sessions")).sessions).toHaveLength(1);
    expect(
      await client.call<{ status: string }>("wait_for_result", {
        sessionId: session.sessionId,
        messageId: first.envelope.messageId,
        timeoutMs: 1,
      }),
    ).toMatchObject({ status: "done" });
    await client.call("send_message", { ...args, payload: "continue", idempotencyKey: "next" });
    expect(fake.deliveries).toEqual(["key", "next"]);
  } finally {
    await client.close();
    await fake.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("retries unresolved creation and closes idle unreferenced instance sessions", async () => {
  const dir = await mkdtemp(join(tmpdir(), "orc-orphans-"));
  const discovery = join(dir, "discovery");
  const fake = new FakeSessions(discovery, async () => "ok", ["/slot"]);
  const client = new SessionsClient(discovery);
  const db = openDb(":memory:");
  const kernel = new Kernel(db, { now: () => 1, sleep: async () => {} }, "test-instance");
  try {
    db.prepare(
      "INSERT INTO task (id, title, body_md, lease, state, created_at, updated_at) VALUES ('t', 'T', '', 1, 'running', 0, 0)",
    ).run();
    db.prepare(
      "INSERT INTO attempt (id, task_id, n, lease, phase, started_at, phase_since) VALUES ('a', 't', 1, 1, 'executing', 0, 0)",
    ).run();
    const guard = { attemptId: "a", lease: 1, expectedPhase: "executing" as const };
    const intent = kernel.sessionIntent(guard, "executor", "core");
    kernel.markCreating(guard, intent.id);
    await fake.start();
    await client.call("create_session", { workspace: "/slot", handle: `${kernel.handlePrefix}orphan` });
    const sessionId = await ensureSession(kernel, client, guard, "executor", { engine: "core" }, "/slot");
    await closeOrphans(kernel, client);
    const sessions = (await client.call<{ sessions: Array<{ sessionId: string }> }>("list_sessions")).sessions;
    expect(sessions.map((s) => s.sessionId)).toEqual([sessionId]);
    expect(db.prepare("SELECT count(*) AS n FROM event WHERE type = 'orphan_closed'").get()).toMatchObject({ n: 1 });
  } finally {
    db.close();
    await client.close();
    await fake.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("denies unmatched and human-only approvals and journals the outcomes", async () => {
  const dir = await mkdtemp(join(tmpdir(), "orc-approvals-"));
  const discovery = join(dir, "discovery");
  const fake = new FakeSessions(discovery, async () => undefined, ["/slot"]);
  const client = new SessionsClient(discovery);
  const db = openDb(":memory:");
  const kernel = new Kernel(db, { now: () => 1, sleep: async () => {} });
  try {
    await fake.start();
    const session = await client.call<{ sessionId: string }>("create_session", { workspace: "/slot" });
    fake.approvals.push({
      sessionId: session.sessionId,
      approvalId: "one",
      tool: "Bash",
      description: "command",
      answerable: true,
    });
    await approvePending(client, kernel, session.sessionId, "reviewer", []);
    fake.approvals.push({
      sessionId: session.sessionId,
      approvalId: "two",
      tool: "AskUserQuestion",
      description: "question",
      answerable: false,
    });
    await expect(approvePending(client, kernel, session.sessionId, "reviewer", [])).rejects.toThrow(
      "human intervention",
    );
    expect(fake.approvals).toHaveLength(0);
    const rows = db.prepare("SELECT data_json FROM event WHERE type = 'approval'").all() as Array<{
      data_json: string;
    }>;
    expect(rows.map((row) => JSON.parse(row.data_json).decision)).toEqual(["deny", "deny"]);
  } finally {
    db.close();
    await client.close();
    await fake.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("reconciles an existing session by deterministic handle after a lost response", async () => {
  const dir = await mkdtemp(join(tmpdir(), "orc-reconcile-"));
  const fake = new FakeSessions(join(dir, "discovery.json"), async () => "ok", ["/slot"]);
  const client = new SessionsClient(join(dir, "discovery.json"));
  const db = openDb(":memory:");
  try {
    db.prepare(
      "INSERT INTO task (id, title, body_md, lease, state, created_at, updated_at) VALUES ('t', 'T', '', 1, 'running', 0, 0)",
    ).run();
    db.prepare(
      "INSERT INTO attempt (id, task_id, n, lease, phase, started_at, phase_since) VALUES ('a', 't', 1, 1, 'executing', 0, 0)",
    ).run();
    const kernel = new Kernel(db, { now: () => 1, sleep: async () => {} });
    const guard = { attemptId: "a", lease: 1, expectedPhase: "executing" as const };
    const intent = kernel.sessionIntent(guard, "executor", "core");
    kernel.markCreating(guard, intent.id);
    await fake.start();
    const created = await client.call<{ sessionId: string }>("create_session", {
      workspace: "/slot",
      handle: intent.handle,
    });
    expect(await ensureSession(kernel, client, guard, "executor", { engine: "core" }, "/slot")).toBe(created.sessionId);
    const first = await sendStep(kernel, client, guard, intent.id, created.sessionId, "execute", "work", "next_turn");
    expect(await sendStep(kernel, client, guard, intent.id, created.sessionId, "execute", "work", "next_turn")).toBe(
      first,
    );
    expect(fake.deliveries).toHaveLength(1);
    const pending = kernel.messageIntent(guard, intent.id, "rework", "fix", "next_turn");
    kernel.markMessage(guard, pending.key, "prepared", "sending");
    const delivered = await client.call<{ envelope: { messageId: string } }>("send_message", {
      sessionId: created.sessionId,
      payload: "fix",
      mode: "next_turn",
      correlationId: pending.key,
      idempotencyKey: pending.key,
    });
    expect(await sendStep(kernel, client, guard, intent.id, created.sessionId, "rework", "fix", "next_turn")).toBe(
      delivered.envelope.messageId,
    );
    expect(fake.deliveries).toHaveLength(2);
    expect((await client.call<{ sessions: unknown[] }>("list_sessions")).sessions).toHaveLength(1);
  } finally {
    db.close();
    await client.close();
    await fake.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("resends a lost ledger entry with the original idempotency key and bounds reconciliation", async () => {
  const db = openDb(":memory:");
  const kernel = new Kernel(db, { now: () => 1, sleep: async () => {} });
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
  const sent: string[] = [];
  const mock = {
    call: async (name: string, args: Record<string, unknown>) => {
      if (name === "wait_for_result") throw new Error("Message unavailable");
      if (name === "send_message") {
        sent.push(String(args.idempotencyKey));
        return { state: "acknowledged", envelope: { messageId: "new" } };
      }
      throw new Error(name);
    },
  } as unknown as SessionsClient;
  try {
    expect(await sendStep(kernel, mock, guard, session.id, "remote", "execute", "work", "next_turn")).toBe("new");
    expect(sent).toEqual([intent.key]);
    await sendStep(kernel, mock, guard, session.id, "remote", "execute", "work", "next_turn", true);
    await sendStep(kernel, mock, guard, session.id, "remote", "execute", "work", "next_turn", true);
    await expect(
      sendStep(kernel, mock, guard, session.id, "remote", "execute", "work", "next_turn", true),
    ).rejects.toThrow("delivery_unknown");
    expect(sent).toEqual([intent.key, intent.key, intent.key]);
  } finally {
    db.close();
  }
});
