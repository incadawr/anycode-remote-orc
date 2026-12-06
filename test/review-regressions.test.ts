import { execFileSync } from "node:child_process";
import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { request } from "node:http";
import { expect, it } from "vitest";
import { scrubSummary } from "../src/approver/index.js";
import { configSchema, providerAuthEnvNames } from "../src/config.js";
import { report } from "../src/report/index.js";
import { runCheck } from "../src/pipeline/checks.js";
import { systemClock } from "../src/util/clock.js";
import { Slots } from "../src/slots/index.js";
import { dashboard } from "../src/web/index.js";
import { Kernel } from "../src/kernel/index.js";
import { acquireRunLock } from "../src/runner/lock.js";
import { failureSignature } from "../src/pipeline/index.js";
import { openDb } from "../src/kernel/db.js";

it("redacts environment secrets and token-shaped strings and truncates approval summaries", () => {
  process.env.ORC_TEST_SECRET = "private-value-abc123";
  try {
    const s = scrubSummary("private-value-abc123 sk-abcdefghijklmnop " + "x".repeat(2000));
    expect(s).not.toContain("private-value-abc123");
    expect(s).not.toContain("sk-abcdefghijklmnop");
    expect(s.length).toBeLessThanOrEqual(1000);
  } finally {
    delete process.env.ORC_TEST_SECRET;
  }
});

it("runs checks with an allowlisted environment and configured additions", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-env-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (...args: string[]) => execFileSync("git", args, { cwd: repo, encoding: "utf8" }).trim();
  try {
    git("init", "-b", "main");
    git("config", "user.name", "Test");
    git("config", "user.email", "test@example.invalid");
    await writeFile(join(repo, "seed"), "seed");
    git("add", ".");
    git("commit", "-m", "seed");
    process.env.ORC_PROVIDER_SECRET = "do-not-leak";
    const result = await runCheck(
      repo,
      git("rev-parse", "HEAD"),
      { name: "env", cmd: 'test -z "$ORC_PROVIDER_SECRET" && test "$CUSTOM" = yes', timeoutMin: 1 },
      join(root, "logs"),
      systemClock,
      undefined,
      { CUSTOM: "yes" },
    );
    expect(result.exitCode).toBe(0);
    expect(await readFile(result.logPath, "utf8")).not.toContain("do-not-leak");
  } finally {
    delete process.env.ORC_PROVIDER_SECRET;
    await rm(root, { recursive: true, force: true });
  }
});

it("rejects nested slots and refuses to prepare a directory within the main checkout", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-slots-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (...args: string[]) => execFileSync("git", args, { cwd: repo, encoding: "utf8" }).trim();
  try {
    git("init", "-b", "main");
    git("config", "user.name", "Test");
    git("config", "user.email", "test@example.invalid");
    await writeFile(join(repo, "seed"), "seed");
    git("add", ".");
    git("commit", "-m", "seed");
    const nested = new Slots({
      repoPath: repo,
      slotsDir: join(repo, "slots"),
      count: 1,
      baseBranch: "main",
      branchPrefix: "orc/",
      keepPaths: [],
    });
    await expect(nested.init()).rejects.toThrow();
    const dotted = new Slots({
      repoPath: repo,
      slotsDir: join(repo, "..hidden"),
      count: 1,
      baseBranch: "main",
      branchPrefix: "orc/",
      keepPaths: [],
    });
    await expect(dotted.init()).rejects.toThrow();
    const slots = new Slots({
      repoPath: repo,
      slotsDir: repo,
      count: 1,
      baseBranch: "main",
      branchPrefix: "orc/",
      keepPaths: [],
    });
    await mkdir(join(repo, "slot-1"));
    await expect(slots.prepare(join(repo, "slot-1"), "t", 1)).rejects.toThrow();
    expect(await readFile(join(repo, "seed"), "utf8")).toBe("seed");
  } finally {
    await rm(root, { recursive: true, force: true });
  }
});

it("rejects hostile Host headers on the loopback dashboard", async () => {
  const db = openDb(":memory:");
  const server = dashboard(db, 0);
  await new Promise<void>((resolve) => server.once("listening", resolve));
  const port = (server.address() as { port: number }).port;
  const status = (host: string) =>
    new Promise<number>((resolve, reject) => {
      const req = request({ host: "127.0.0.1", port, headers: { Host: host } }, (res) => {
        res.resume();
        resolve(res.statusCode!);
      });
      req.on("error", reject);
      req.end();
    });
  try {
    expect(await status(`localhost:${port}`)).toBe(200);
    expect(await status(`evil.example:${port}`)).toBe(403);
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    db.close();
  }
});

it("keeps an owner-fenced slot reserved until terminal cleanup", () => {
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock);
  try {
    kernel.registerSlot("s", "/slot");
    for (const id of ["a", "b"])
      kernel.importTask({ id, title: id, body: "", priority: 0, deps: [], checksProfile: "default" });
    const a = kernel.startAttempt("a")!;
    kernel.ownerAction("a", "park");
    expect(kernel.startAttempt("b")).toBeUndefined();
    expect(kernel.transition(a, "preparing", "stale")).toBe(false);
    kernel.releaseTerminal({ ...a, expectedPhase: "failed" });
    expect(kernel.startAttempt("b")).toBeDefined();
  } finally {
    db.close();
  }
});

it("enforces a crash-released exclusive runner lock for the same data directory", async () => {
  const dir = await mkdtemp(join(tmpdir(), "orc-lock-"));
  try {
    const release = await acquireRunLock(dir);
    await expect(acquireRunLock(dir)).rejects.toThrow("exclusive run lock");
    await release();
    const again = await acquireRunLock(dir);
    await again();
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

it("distinguishes check failures behind identical command banners", () => {
  expect(failureSignature("test", 1, "> pkg test\nError: first")).not.toBe(
    failureSignature("test", 1, "> pkg test\nError: second"),
  );
  expect(failureSignature("test", 1, "banner\none")).not.toBe(failureSignature("test", 1, "banner\ntwo"));
  expect(failureSignature("test", 1, "Error: same")).not.toBe(failureSignature("test", 2, "Error: same"));
});

it("tracks hard timeouts per step independently of infrastructure retries", () => {
  const db = openDb(":memory:");
  const kernel = new Kernel(db, systemClock);
  try {
    db.prepare(
      "INSERT INTO task (id, title, body_md, lease, state, infra_retries_used, created_at, updated_at) VALUES ('t','T','',1,'running',1,0,0)",
    ).run();
    db.prepare(
      "INSERT INTO attempt (id, task_id, n, lease, phase, started_at, phase_since) VALUES ('a','t',1,1,'executing',0,0)",
    ).run();
    const guard = { attemptId: "a", lease: 1, expectedPhase: "executing" as const };
    expect(kernel.hardTimeout(guard, "execute")).toBe(true);
    expect(kernel.hardTimeout(guard, "execute")).toBe(false);
    expect(kernel.hardTimeout(guard, "commit")).toBe(true);
    expect(db.prepare("SELECT infra_retries_used FROM task").get()).toMatchObject({ infra_retries_used: 1 });
  } finally {
    db.close();
  }
});

it("redacts secret-named and configured credential variables without hiding ordinary environment values", () => {
  process.env.ORC_DISPLAY_VALUE = "ordinary-visible-value";
  process.env.ORC_API_KEY = "sensitive-key-material";
  process.env.ORC_CREDENTIAL = "configured-private-value";
  try {
    const config = configSchema.parse({
      repo: { path: "/repo" },
      slots: { dir: "/slots", count: 1 },
      anycode: { discoveryFile: "/discovery" },
      roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
      providers: [{ id: "p", probe: { url: "http://localhost:1234", authEnv: "ORC_CREDENTIAL" } }],
      checks: { default: { commands: [] } },
    });
    const names = providerAuthEnvNames(config);
    const text = scrubSummary("ordinary-visible-value sensitive-key-material configured-private-value", names);
    expect(text).toContain("ordinary-visible-value");
    expect(text).not.toContain("sensitive-key-material");
    expect(text).not.toContain("configured-private-value");
    expect(scrubSummary("true /home/example", [])).toBe("true /home/example");
    const db = openDb(":memory:");
    try {
      db.prepare("INSERT INTO event (ts, source, type, data_json) VALUES (0, 'test', 'approval', ?)").run(
        JSON.stringify({ decision: "deny", summary: "ordinary-visible-value configured-private-value" }),
      );
      const rendered = report(db, undefined, names);
      expect(rendered).toContain("ordinary-visible-value");
      expect(rendered).not.toContain("configured-private-value");
    } finally {
      db.close();
    }
  } finally {
    delete process.env.ORC_DISPLAY_VALUE;
    delete process.env.ORC_API_KEY;
    delete process.env.ORC_CREDENTIAL;
  }
});
