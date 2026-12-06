import { DatabaseSync } from "node:sqlite";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { createServer } from "node:net";
import { mkdtemp, mkdir, writeFile, rm } from "node:fs/promises";
import { existsSync, readFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { tmpdir } from "node:os";
import { expect, it } from "vitest";
import { FakeSessions } from "../fake-sessions/index.js";
import { openDb } from "../../src/kernel/db.js";
import { Kernel } from "../../src/kernel/index.js";
import { systemClock } from "../../src/util/clock.js";
import { Slots } from "../../src/slots/index.js";

it("recovers after the orchestrator process is killed mid-turn without a duplicate delivery", async () => {
  execFileSync(process.execPath, ["node_modules/typescript/bin/tsc", "-p", "tsconfig.build.json"], {
    cwd: resolve("."),
    stdio: "pipe",
  });
  const cli = resolve("dist/cli.js");
  const root = await mkdtemp(join(tmpdir(), "orc-killed-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const slots = new Slots({
    repoPath: repo,
    slotsDir: join(root, "slots"),
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [slot] = await slots.init();
  let release!: () => void;
  const blocked = new Promise<void>((resolve) => {
    release = resolve;
  });
  const fake = new FakeSessions(
    join(root, "discovery"),
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      await blocked;
      await writeFile(join(session.workspace, "result"), "done");
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Implement");
      return "done";
    },
    [slot!],
  );
  const net = createServer();
  await new Promise<void>((ok, fail) => net.once("error", fail).listen(0, "127.0.0.1", ok));
  const port = (net.address() as { port: number }).port;
  await new Promise<void>((ok) => net.close(() => ok()));
  const data = join(root, "data");
  await mkdir(data);
  await writeFile(
    join(root, "orc.config.json"),
    JSON.stringify({
      repo: { path: repo },
      slots: { dir: join(root, "slots"), count: 1 },
      anycode: { discoveryFile: join(root, "discovery") },
      roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
      checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
      dataDir: data,
      web: { port },
    }),
  );
  const db = openDb(join(data, "orc.db"));
  const kernel = new Kernel(db, systemClock);
  kernel.registerSlot("slot-1", slot!);
  kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
  db.close();
  let child: ChildProcess | undefined;
  let output = "";
  const start = () => {
    const p = spawn(process.execPath, [cli, "run"], { cwd: root, stdio: ["ignore", "pipe", "pipe"] });
    p.stdout!.on("data", (chunk) => {
      output += chunk;
    });
    p.stderr!.on("data", (chunk) => {
      output += chunk;
    });
    return p;
  };
  const waitFor = async (predicate: () => boolean) => {
    const end = Date.now() + 20000;
    while (!predicate()) {
      if (child?.exitCode !== null) throw new Error(`child exited: ${output}`);
      if (Date.now() > end) throw new Error(`timed out: ${output}`);
      await new Promise((resolve) => setTimeout(resolve, 50));
    }
  };
  try {
    await fake.start();
    child = start();
    await waitFor(() => fake.deliveries.length === 1);
    child.kill("SIGKILL");
    await new Promise<void>((ok) => child!.once("exit", () => ok()));
    release();
    child = start();
    await new Promise<void>((ok, fail) => {
      child!.once("exit", (code) => (code === 0 ? ok() : fail(new Error(`child exited ${code}: ${output}`))));
    });
    const result = openDb(join(data, "orc.db"));
    expect(result.prepare("SELECT state FROM task WHERE id = ?").get("a")).toMatchObject({ state: "ready" });
    result.close();
    expect(fake.deliveries).toHaveLength(2);
  } finally {
    release();
    if (child && child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await fake.close();
    await rm(root, { recursive: true, force: true, maxRetries: 5 });
  }
}, 60_000);

it("kills an interrupted check with its owner and reruns it after restart", async () => {
  execFileSync(process.execPath, ["node_modules/typescript/bin/tsc", "-p", "tsconfig.build.json"], {
    cwd: resolve("."),
    stdio: "pipe",
  });
  const cli = resolve("dist/cli.js");
  const root = await mkdtemp(join(tmpdir(), "orc-check-killed-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync("git", args, { cwd, stdio: "pipe" });
  git(repo, "init", "-b", "main");
  git(repo, "config", "user.name", "Test");
  git(repo, "config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git(repo, "add", ".");
  git(repo, "commit", "-m", "seed");
  const slots = new Slots({
    repoPath: repo,
    slotsDir: join(root, "slots"),
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const [slot] = await slots.init();
  const fake = new FakeSessions(
    join(root, "discovery"),
    async (session, prompt) => {
      if (prompt.startsWith("Review commit")) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
      await writeFile(join(session.workspace, "result"), "done");
      git(session.workspace, "add", "result");
      git(session.workspace, "commit", "-m", "Implement");
      return "done";
    },
    [slot!],
  );
  const net = createServer();
  await new Promise<void>((ok, fail) => net.once("error", fail).listen(0, "127.0.0.1", ok));
  const port = (net.address() as { port: number }).port;
  await new Promise<void>((ok) => net.close(() => ok()));
  const data = join(root, "data");
  await mkdir(data);
  const marker = join(root, "started");
  const finished = join(root, "finished");
  const cmd = `printf start > '${marker}'; sleep 1; printf done >> '${finished}'`;
  await writeFile(
    join(root, "orc.config.json"),
    JSON.stringify({
      repo: { path: repo },
      slots: { dir: join(root, "slots"), count: 1 },
      anycode: { discoveryFile: join(root, "discovery") },
      roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
      checks: { default: { commands: [{ name: "check", cmd }] } },
      dataDir: data,
      web: { port },
    }),
  );
  const db = openDb(join(data, "orc.db"));
  const kernel = new Kernel(db, systemClock);
  kernel.registerSlot("slot-1", slot!);
  kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
  db.close();
  let child: ChildProcess | undefined;
  let output = "";
  const start = () => {
    const p = spawn(process.execPath, [cli, "run"], { cwd: root, stdio: ["ignore", "pipe", "pipe"] });
    p.stdout!.on("data", (chunk) => {
      output += chunk;
    });
    p.stderr!.on("data", (chunk) => {
      output += chunk;
    });
    return p;
  };
  try {
    await fake.start();
    child = start();
    const end = Date.now() + 20000;
    while (!existsSync(marker)) {
      if (child.exitCode !== null || Date.now() > end) throw new Error(`check did not start: ${output}`);
      await new Promise((resolve) => setTimeout(resolve, 25));
    }
    child.kill("SIGKILL");
    await new Promise<void>((ok) => child!.once("exit", () => ok()));
    await new Promise((resolve) => setTimeout(resolve, 1200));
    expect(existsSync(finished)).toBe(false);
    child = start();
    await new Promise<void>((ok, fail) => {
      child!.once("exit", (code) => (code === 0 ? ok() : fail(new Error(`child exited ${code}: ${output}`))));
    });
    expect(readFileSync(finished, "utf8")).toBe("done");
    const result = openDb(join(data, "orc.db"));
    expect(result.prepare("SELECT state FROM task WHERE id = ?").get("a")).toMatchObject({ state: "ready" });
    expect(result.prepare("SELECT count(*) AS n FROM check_run WHERE name = 'check'").get()).toMatchObject({ n: 1 });
    result.close();
  } finally {
    if (child && child.exitCode === null && child.signalCode === null) child.kill("SIGKILL");
    await fake.close();
    await rm(root, { recursive: true, force: true, maxRetries: 5 });
  }
}, 60_000);

it("shows help without config, writes reports, and parks when the session server is gone", async () => {
  execFileSync(process.execPath, ["node_modules/typescript/bin/tsc", "-p", "tsconfig.build.json"], {
    cwd: resolve("."),
    stdio: "pipe",
  });
  const cli = resolve("dist/cli.js");
  const root = await mkdtemp(join(tmpdir(), "orc-cli-"));
  const data = join(root, "data");
  await mkdir(data);
  try {
    expect(execFileSync(process.execPath, [cli, "--help"], { cwd: root, encoding: "utf8" })).toContain("Usage:");
    await writeFile(
      join(root, "orc.config.json"),
      JSON.stringify({
        repo: { path: root },
        slots: { dir: join(root, "slots"), count: 1 },
        anycode: { discoveryFile: join(root, "missing") },
        roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
        checks: { default: { commands: [] } },
        dataDir: data,
      }),
    );
    const db = openDb(join(data, "orc.db"));
    const kernel = new Kernel(db, systemClock);
    kernel.registerSlot("s", join(root, "slot"));
    kernel.importTask({ id: "a", title: "A", body: "work", priority: 1, deps: [], checksProfile: "default" });
    const a = kernel.startAttempt("a")!;
    kernel.transition(a, "preparing", "allocated");
    kernel.transition({ ...a, expectedPhase: "preparing" }, "executing", "prepared");
    const guard = { ...a, expectedPhase: "executing" as const };
    const session = kernel.sessionIntent(guard, "executor", "core");
    kernel.bindSession(guard, session.id, "gone");
    db.close();
    execFileSync(process.execPath, [cli, "park", "a"], { cwd: root, stdio: "pipe" });
    execFileSync(process.execPath, [cli, "report"], { cwd: root, stdio: "pipe" });
    expect(readFileSync(join(data, "report.md"), "utf8")).toContain("State: **parked**");
    const result = openDb(join(data, "orc.db"));
    expect(result.prepare("SELECT count(*) AS n FROM event WHERE type = 'session_cancel_failed'").get()).toMatchObject({
      n: 1,
    });
    result.close();
  } finally {
    await rm(root, { recursive: true, force: true, maxRetries: 5 });
  }
}, 30_000);

it("migrates existing message intents to retain public answers", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-migration-"));
  const path = join(root, "old.db");
  try {
    const old = new DatabaseSync(path);
    old.exec(
      "CREATE TABLE message_intent (key TEXT PRIMARY KEY, session_id TEXT NOT NULL, attempt_id TEXT NOT NULL, lease INTEGER NOT NULL, step TEXT NOT NULL, payload TEXT NOT NULL, mode TEXT NOT NULL, state TEXT NOT NULL, message_id TEXT, created_at INTEGER NOT NULL)",
    );
    old.exec(
      "INSERT INTO message_intent VALUES ('key','session','attempt',1,'execute','work','next_turn','delivered','message',0)",
    );
    old.close();
    const migrated = openDb(path);
    expect(migrated.prepare("SELECT state, public_answer FROM message_intent WHERE key = 'key'").get()).toMatchObject({
      state: "delivered",
      public_answer: null,
    });
    migrated.close();
    const reopened = openDb(path);
    reopened.close();
  } finally {
    await rm(root, { recursive: true, force: true, maxRetries: 5 });
  }
});
