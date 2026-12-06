import { execFileSync } from "node:child_process";
import { createServer } from "node:http";
import { mkdtemp, mkdir, readFile, writeFile, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { expect, it } from "vitest";
import { FakeSessions } from "./fake-sessions/index.js";
import { openDb } from "../src/kernel/db.js";
import { Kernel } from "../src/kernel/index.js";
import { SessionsClient } from "../src/anycode/client.js";
import { Slots } from "../src/slots/index.js";
import { Pipeline } from "../src/pipeline/index.js";
import { configSchema } from "../src/config.js";
import { systemClock } from "../src/util/clock.js";
import { ensureSession, sendStep } from "../src/pipeline/session.js";
import { Doctor } from "../src/doctor/index.js";

it("executes a task, verifies checks and accepts a review on the commit", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-pipeline-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      await writeFile(join(session.workspace, "result"), "done");
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Implement task");
      return "done";
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const guard = kernel.startAttempt("a")!;
    await new Pipeline(db, kernel, client, slots, config, systemClock).run(guard.attemptId);
    expect(db.prepare("SELECT state FROM task WHERE id = ?").get("a")).toMatchObject({ state: "ready" });
    const attempt = db.prepare("SELECT head_sha FROM attempt WHERE id = ?").get(guard.attemptId) as {
      head_sha: string;
    };
    expect(db.prepare("SELECT sha, verdict FROM review").get()).toMatchObject({
      sha: attempt.head_sha,
      verdict: "APPROVE",
    });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("reworks in the same executor session after review findings", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-rework-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  let reviewCount = 0;
  const executors: string[] = [];
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit"))
        return ++reviewCount === 1
          ? '```json\n{"verdict":"CHANGES","findings":[{"severity":"major","file":"result","line":1,"text":"fix it"}]}\n```'
          : '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      executors.push(session.sessionId);
      await writeFile(join(session.workspace, "result"), `revision ${executors.length}`);
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Update result");
      return "done";
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const guard = kernel.startAttempt("a")!;
    await new Pipeline(db, kernel, client, slots, config, systemClock).run(guard.attemptId);
    expect(db.prepare("SELECT state, rework_used FROM task WHERE id = ?").get("a")).toMatchObject({
      state: "ready",
      rework_used: 1,
    });
    expect(executors).toHaveLength(2);
    expect(executors[0]).toBe(executors[1]);
    expect(reviewCount).toBe(2);
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("parks a repeated check failure while an independent task can complete", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-failure-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: {
      bad: { commands: [{ name: "check", cmd: "echo broken; exit 1" }] },
      good: { commands: [{ name: "check", cmd: "test -f result" }] },
    },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  let executions = 0;
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      await writeFile(join(session.workspace, "result"), `revision ${++executions}`);
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Update result");
      return "done";
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "bad", title: "Bad", body: "work", priority: 1, deps: [], checksProfile: "bad" });
    kernel.importTask({ id: "good", title: "Good", body: "work", priority: 0, deps: [], checksProfile: "good" });
    const pipeline = new Pipeline(db, kernel, client, slots, config, systemClock);
    await pipeline.run(kernel.startAttempt("bad")!.attemptId);
    await pipeline.run(kernel.startAttempt("good")!.attemptId);
    expect(db.prepare("SELECT state, rework_used FROM task WHERE id = ?").get("bad")).toMatchObject({
      state: "parked",
      rework_used: 1,
    });
    expect(db.prepare("SELECT state FROM task WHERE id = ?").get("good")).toMatchObject({ state: "ready" });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("suspends work during provider outage and resumes without an infra retry", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-outage-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  let status = 503;
  const probeServer = createServer((_req, res) => res.writeHead(status).end());
  await new Promise<void>((ok, fail) => probeServer.once("error", fail).listen(0, "127.0.0.1", ok));
  const port = (probeServer.address() as { port: number }).port;
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    providers: [{ id: "p", probe: { url: `http://127.0.0.1:${port}/models` } }],
    limits: { healthyProbes: 2 },
    checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  const doctor = new Doctor(db, systemClock, config);
  let failed = false;
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      if (!failed) {
        failed = true;
        await doctor.probe(config.providers[0]!);
        throw new Error("503 provider outage");
      }
      await writeFile(join(session.workspace, "result"), "done");
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Implement");
      return "done";
    },
    [path!],
  );
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const guard = kernel.startAttempt("a")!;
    const pipeline = new Pipeline(db, kernel, client, slots, config, systemClock, doctor);
    await expect(pipeline.run(guard.attemptId)).rejects.toThrow("provider suspended");
    expect(db.prepare("SELECT phase FROM attempt WHERE id = ?").get(guard.attemptId)).toMatchObject({
      phase: "suspended",
    });
    status = 200;
    expect(await doctor.probe(config.providers[0]!)).toBe("down");
    expect(await doctor.probe(config.providers[0]!)).toBe("up");
    await pipeline.run(guard.attemptId);
    expect(db.prepare("SELECT state, infra_retries_used FROM task WHERE id = ?").get("a")).toMatchObject({
      state: "ready",
      infra_retries_used: 0,
    });
    const incident = db.prepare("SELECT affected_attempts, revived FROM incident").get() as {
      affected_attempts: string;
      revived: string;
    };
    expect(JSON.parse(incident.affected_attempts)).toContain(guard.attemptId);
    expect(JSON.parse(incident.revived)).toContain(guard.attemptId);
    const steps = db
      .prepare("SELECT step FROM message_intent WHERE attempt_id = ? AND mode = 'next_turn' ORDER BY rowid")
      .all(guard.attemptId) as Array<{ step: string }>;
    expect(steps.map((s) => s.step).filter((s) => s.startsWith("execute-"))).toEqual([
      "execute-0",
      "execute-0-revive-1",
    ]);
    expect(steps.map((s) => s.step).filter((s) => s.startsWith("review-"))).toHaveLength(1);
  } finally {
    await client.close();
    await fake.close();
    probeServer.closeAllConnections();
    await new Promise<void>((ok) => probeServer.close(() => ok()));
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("steers a hanging turn, cancels and parks on a second hard timeout", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-timeout-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    limits: { turnSoftMin: 0.001, turnHardMin: 0.003 },
    checks: { default: { commands: [] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const fake = new FakeSessions(config.anycode.discoveryFile, async () => undefined, [path!]);
  let now = 0;
  const clock = {
    now: () => now,
    sleep: async (ms: number) => {
      now += ms;
    },
  };
  const db = openDb(":memory:");
  const kernel = new Kernel(db, clock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const guard = kernel.startAttempt("a")!;
    await expect(new Pipeline(db, kernel, client, slots, config, clock).run(guard.attemptId)).rejects.toThrow(
      "hard_timeout",
    );
    expect(db.prepare("SELECT state, infra_retries_used FROM task WHERE id = ?").get("a")).toMatchObject({
      state: "parked",
      infra_retries_used: 0,
    });
    expect(
      (db.prepare("SELECT COUNT(*) AS n FROM message_intent WHERE mode = 'steer'").get() as { n: number }).n,
    ).toBeGreaterThanOrEqual(1);
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("rejects a commit that changes a protected path", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-protected-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [], protectedPaths: ["seed"] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session) => {
      await writeFile(join(session.workspace, "seed"), "changed");
      git(session.workspace, "add", "seed");
      git(session.workspace, "commit", "-m", "Change seed");
      return "done";
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const guard = kernel.startAttempt("a")!;
    await new Pipeline(db, kernel, client, slots, config, systemClock).run(guard.attemptId);
    expect(db.prepare("SELECT state FROM task WHERE id = ?").get("a")).toMatchObject({ state: "parked" });
    expect(db.prepare("SELECT end_reason FROM attempt WHERE id = ?").get(guard.attemptId)).toMatchObject({
      end_reason: "protected_path",
    });
    expect(db.prepare("SELECT count(*) AS n FROM review").get()).toMatchObject({ n: 0 });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("runs three independent tasks concurrently on separate slots", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-parallel-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 3 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 3,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const paths = await slots.init();
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      await writeFile(join(session.workspace, "result"), "done");
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Implement");
      return "done";
    },
    paths,
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    paths.forEach((path, i) => kernel.registerSlot(`slot-${i + 1}`, path));
    for (const id of ["a", "b", "c"])
      kernel.importTask({ id, title: id, body: "work", priority: 1, deps: [], checksProfile: "default" });
    const attempts = ["a", "b", "c"].map((id) => kernel.startAttempt(id)!);
    const pipeline = new Pipeline(db, kernel, client, slots, config, systemClock);
    await Promise.all(attempts.map((a) => pipeline.run(a.attemptId)));
    expect(db.prepare("SELECT count(*) AS n FROM task WHERE state = 'ready'").get()).toMatchObject({ n: 3 });
    expect(
      db
        .prepare(
          "SELECT count(*) AS n FROM review r JOIN attempt a ON a.id = r.attempt_id WHERE r.verdict = 'APPROVE' AND r.sha = a.head_sha",
        )
        .get(),
    ).toMatchObject({ n: 3 });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it.each(["unknown", "lost"])(
  "reconciles an in-flight turn after reopening the database with a %s ledger",
  async (ledger) => {
    const root = await mkdtemp(join(tmpdir(), "orc-restart-"));
    const repo = join(root, "repo");
    await mkdir(repo);
    const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
    git(repo, "init", "-b", "main");
    git(repo, "config", "user.name", "Test");
    git(repo, "config", "user.email", "test@example.invalid");
    await writeFile(join(repo, "seed"), "seed");
    git(repo, "add", ".");
    git(repo, "commit", "-m", "seed");
    const config = configSchema.parse({
      repo: { path: repo },
      slots: { dir: join(root, "slots"), count: 1 },
      anycode: { discoveryFile: join(root, "discovery") },
      roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
      checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
      dataDir: join(root, "data"),
    });
    const slots = new Slots({
      repoPath: repo,
      slotsDir: config.slots.dir,
      count: 1,
      baseBranch: "main",
      branchPrefix: "orc/",
      keepPaths: [],
    });
    const [path] = await slots.init();
    const fake = new FakeSessions(
      config.anycode.discoveryFile,
      async (session, prompt) => {
        if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
        try {
          await readFile(join(session.workspace, "result"));
          return "done";
        } catch {
          await writeFile(join(session.workspace, "result"), "done");
          git(session.workspace, "add", "result");
          git(session.workspace, "commit", "-m", "Implement");
          return "done";
        }
      },
      [path!],
    );
    let db = openDb(join(root, "state.db"));
    let kernel = new Kernel(db, systemClock, config.instance, config.checks);
    const client = new SessionsClient(config.anycode.discoveryFile);
    try {
      await fake.start();
      kernel.registerSlot("slot-1", path!);
      kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
      const start = kernel.startAttempt("a")!;
      expect(kernel.transition(start, "preparing", "allocated")).toBe(true);
      const preparing = { ...start, expectedPhase: "preparing" as const };
      const prepared = await slots.prepare(path!, "a", 1);
      kernel.setPrepared(preparing, prepared.baseSha, prepared.branch);
      kernel.transition(preparing, "executing", "prepared");
      const executing = { ...start, expectedPhase: "executing" as const };
      const remote = await ensureSession(kernel, client, executing, "executor", config.roles.executor, path!);
      const local = kernel.sessionIntent(executing, "executor", "core").id;
      const prompt =
        "Work only in this directory. Do not modify protected paths: []. Commit the work with a clear message.\n\nA\n\nwork";
      const message = await sendStep(kernel, client, executing, local, remote, "execute-0", prompt, "next_turn");
      for (;;) {
        const result = await client.call<{ status: string }>("wait_for_result", {
          sessionId: remote,
          messageId: message,
          timeoutMs: 1,
        });
        if (result.status === "done") break;
        await systemClock.sleep(10);
      }
      if (ledger === "unknown") fake.makeResultUnknown(message);
      else fake.forgetLedger();
      db.close();
      db = openDb(join(root, "state.db"));
      kernel = new Kernel(db, systemClock, config.instance, config.checks);
      await new Pipeline(db, kernel, client, slots, config, systemClock).run(start.attemptId);
      expect(db.prepare("SELECT state FROM task WHERE id = ?").get("a")).toMatchObject({ state: "ready" });
      expect(fake.deliveries).toHaveLength(ledger === "unknown" ? 2 : 3);
      if (ledger === "lost") expect(fake.deliveries[0]).toBe(fake.deliveries[1]);
    } finally {
      await client.close();
      await fake.close();
      db.close();
      await rm(root, { recursive: true, force: true });
    }
  },
);

it("resumes interrupted checks without rerunning a completed check on the same SHA", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-check-resume-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, encoding: "utf8" }).trim();
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async () => '```json\n{"verdict":"APPROVE","findings":[]}\n```',
    [path!],
  );
  let db = openDb(join(root, "state.db"));
  let kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const start = kernel.startAttempt("a")!;
    kernel.transition(start, "preparing", "allocated");
    const prep = { ...start, expectedPhase: "preparing" as const };
    const prepared = await slots.prepare(path!, "a", 1);
    kernel.setPrepared(prep, prepared.baseSha, prepared.branch);
    kernel.transition(prep, "executing", "prepared");
    await writeFile(join(path!, "result"), "done");
    git(path!, "add", "result");
    git(path!, "commit", "-m", "Implement");
    const sha = git(path!, "rev-parse", "HEAD");
    const execution = { ...start, expectedPhase: "executing" as const };
    kernel.setHead(execution, sha);
    kernel.transition(execution, "checking", "executor complete");
    kernel.recordCheck(
      { ...start, expectedPhase: "checking" },
      {
        sha,
        name: "check",
        cmd: "test -f result",
        exitCode: 0,
        durationMs: 1,
        logPath: join(root, "check.log"),
        timedOut: false,
      },
    );
    db.close();
    db = openDb(join(root, "state.db"));
    kernel = new Kernel(db, systemClock, config.instance, config.checks);
    await new Pipeline(db, kernel, client, slots, config, systemClock).run(start.attemptId);
    expect(db.prepare("SELECT state FROM task WHERE id = ?").get("a")).toMatchObject({ state: "ready" });
    expect(db.prepare("SELECT count(*) AS n FROM check_run WHERE name = 'check'").get()).toMatchObject({ n: 1 });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("kills an owner-cancelled check before allowing another task to use the slot", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-owner-check-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const marker = join(root, "started");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [{ name: "slow", cmd: 'touch "$MARKER"; sleep 30' }], env: { MARKER: marker } } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session) => {
      await writeFile(join(session.workspace, "result"), "done");
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Implement");
      return "done";
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    for (const id of ["a", "b"])
      kernel.importTask({ id, title: id, body: "work", priority: 1, deps: [], checksProfile: "default" });
    const a = kernel.startAttempt("a")!;
    const running = new Pipeline(db, kernel, client, slots, config, systemClock).run(a.attemptId).catch(() => {});
    for (let i = 0; i < 100; i++) {
      try {
        await readFile(marker);
        break;
      } catch {
        await systemClock.sleep(25);
      }
    }
    await readFile(marker);
    kernel.ownerAction("a", "cancel");
    expect(kernel.startAttempt("b")).toBeUndefined();
    await running;
    expect(kernel.startAttempt("b")).toBeDefined();
    expect(db.prepare("SELECT state FROM session WHERE attempt_id = ?").get(a.attemptId)).toMatchObject({
      state: "ended",
    });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}, 15_000);

it("omits old check output when rework follows a later review", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-rework-context-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: {
      default: { commands: [{ name: "check", cmd: "test -f pass || { echo Error: old-check-failure; exit 1; }" }] },
    },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const prompts: string[] = [];
  let reviews = 0;
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit"))
        return ++reviews === 1
          ? '```json\n{"verdict":"CHANGES","findings":[{"severity":"major","file":"result","line":1,"text":"review-finding"}]}\n```'
          : '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      prompts.push(prompt);
      await writeFile(join(session.workspace, "result"), String(prompts.length));
      if (prompts.length > 1) await writeFile(join(session.workspace, "pass"), "yes");
      git(session.workspace, "add", ".");
      git(session.workspace, "commit", "-m", "Update");
      return "done";
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    await new Pipeline(db, kernel, client, slots, config, systemClock).run(kernel.startAttempt("a")!.attemptId);
    expect(prompts[1]).toContain("old-check-failure");
    expect(prompts[2]).toContain("review-finding");
    expect(prompts[2]).not.toContain("old-check-failure");
    expect(db.prepare("SELECT state FROM task").get()).toMatchObject({ state: "ready" });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("parks a human-only approval without spending infrastructure retries", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-human-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session) => {
      fake.approvals.push({
        sessionId: session.sessionId,
        approvalId: "human",
        tool: "AskUserQuestion",
        description: "question",
        answerable: false,
      });
      return undefined;
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const a = kernel.startAttempt("a")!;
    await expect(new Pipeline(db, kernel, client, slots, config, systemClock).run(a.attemptId)).rejects.toThrow(
      "human intervention",
    );
    expect(db.prepare("SELECT state, infra_retries_used FROM task").get()).toMatchObject({
      state: "parked",
      infra_retries_used: 0,
    });
    expect(db.prepare("SELECT end_reason FROM attempt").get()).toMatchObject({ end_reason: "needs_human" });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

it("does not resend a completed execution when the server ledger is lost during its commit step", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-completed-step-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  let executions = 0;
  let commits = 0;
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      if (prompt === "Commit all your work now.") {
        if (++commits === 1) return undefined;
        git(session.workspace, "add", "result");
        git(session.workspace, "commit", "-m", "Implement");
        return "committed";
      }
      executions++;
      await writeFile(join(session.workspace, "result"), "work");
      return "execution completed";
    },
    [path!],
  );
  const db = openDb(join(root, "state.db"));
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const attempt = kernel.startAttempt("a")!;
    const first = new Pipeline(db, kernel, client, slots, config, systemClock);
    const running = first.run(attempt.attemptId).catch(() => {});
    for (let i = 0; i < 200 && commits === 0; i++) await systemClock.sleep(10);
    expect(commits).toBe(1);
    expect(db.prepare("SELECT state, public_answer FROM message_intent WHERE step = 'execute-0'").get()).toMatchObject({
      state: "completed",
      public_answer: "execution completed",
    });
    first.stop();
    await running;
    fake.forgetLedger();
    await new Pipeline(db, kernel, client, slots, config, systemClock).run(attempt.attemptId);
    expect(executions).toBe(1);
    expect(commits).toBe(2);
    expect(db.prepare("SELECT state FROM task WHERE id = 'a'").get()).toMatchObject({ state: "ready" });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}, 15_000);

it("parks an approved attempt when trusted acceptance evidence is incomplete", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-incomplete-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [] } },
    dataDir: join(root, "data"),
  });
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [path] = await slots.init();
  const fake = new FakeSessions(
    config.anycode.discoveryFile,
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      await writeFile(join(session.workspace, "result"), "done");
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Implement");
      return "done";
    },
    [path!],
  );
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock, config.instance, {});
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start();
    kernel.registerSlot("slot-1", path!);
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const attempt = kernel.startAttempt("a")!;
    await new Pipeline(db, kernel, client, slots, config, systemClock).run(attempt.attemptId);
    expect(db.prepare("SELECT state FROM task WHERE id = 'a'").get()).toMatchObject({ state: "parked" });
    expect(db.prepare("SELECT phase, end_reason FROM attempt WHERE id = ?").get(attempt.attemptId)).toMatchObject({
      phase: "failed",
      end_reason: "acceptance_incomplete",
    });
    expect(db.prepare("SELECT verdict FROM review WHERE attempt_id = ?").get(attempt.attemptId)).toMatchObject({
      verdict: "APPROVE",
    });
  } finally {
    await client.close();
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
