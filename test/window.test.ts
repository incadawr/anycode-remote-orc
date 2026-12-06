import { mkdtemp, mkdir, readFile, rm, writeFile } from "node:fs/promises";
import { execFileSync } from "node:child_process";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it } from "vitest";
import { runWindow } from "../src/runner/window.js";
import { SessionsClient } from "../src/anycode/client.js";
import { FakeSessions } from "./fake-sessions/index.js";
import { openDb } from "../src/kernel/db.js";
import { writeReport } from "../src/report/index.js";
import { Kernel } from "../src/kernel/index.js";
import { configSchema } from "../src/config.js";
import { Slots } from "../src/slots/index.js";
import { runQueue } from "../src/runner/index.js";

it("stops scheduling at the deadline and sends wrap-up to the active session", async () => {
  const dir = await mkdtemp(join(tmpdir(), "orc-window-"));
  const discovery = join(dir, "discovery");
  const fake = new FakeSessions(discovery, async () => undefined, ["/slot"]);
  const client = new SessionsClient(discovery);
  const db = openDb(":memory:");
  let time = 0;
  const clock = {
    now: () => time,
    sleep: async (ms: number) => {
      time += ms;
    },
  };
  let started = 0;
  let sessionId = "";
  try {
    await fake.start();
    const outcome = await runWindow(clock, 100, async () => {
      if (!started) {
        sessionId = (await client.call<{ sessionId: string }>("create_session", { workspace: "/slot" })).sessionId;
        await client.call("send_message", { sessionId, payload: "work", mode: "next_turn", idempotencyKey: "work" });
        started++;
      }
      await clock.sleep(100);
      return true;
    });
    expect(outcome).toBe("deadline");
    await client.call("send_message", { sessionId, payload: "wrap up", mode: "steer", idempotencyKey: "wrap" });
    expect(await readFile(await writeReport(db, dir), "utf8")).toContain("# Orchestrator report");
    expect(started).toBe(1);
    expect(fake.deliveries).toEqual(["work", "wrap"]);
  } finally {
    db.close();
    await client.close();
    await fake.close();
    await rm(dir, { recursive: true, force: true });
  }
});

it("ends the real queue at the injected deadline, wraps up and writes a report", async () => {
  const root = await mkdtemp(join(tmpdir(), "orc-deadline-"));
  const repo = join(root, "repo");
  await mkdir(repo);
  const git = (...args: string[]) => execFileSync("git", args, { cwd: repo, stdio: "pipe" });
  git("init", "-b", "main");
  git("config", "user.name", "Test");
  git("config", "user.email", "test@example.invalid");
  await writeFile(join(repo, "seed"), "seed");
  git("add", ".");
  git("commit", "-m", "seed");
  const config = configSchema.parse({
    repo: { path: repo },
    slots: { dir: join(root, "slots"), count: 1 },
    anycode: { discoveryFile: join(root, "discovery") },
    roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
    checks: { default: { commands: [] } },
    dataDir: join(root, "data"),
    run: { graceMin: 0 },
  });
  await mkdir(config.dataDir);
  const slots = new Slots({
    repoPath: repo,
    slotsDir: config.slots.dir,
    count: 1,
    baseBranch: "main",
    branchPrefix: "orc/",
    keepPaths: [],
  });
  const paths = await slots.init();
  const fake = new FakeSessions(config.anycode.discoveryFile, async () => undefined, paths);
  const client = new SessionsClient(config.anycode.discoveryFile);
  const db = openDb(":memory:");
  let time = 0;
  const clock = {
    now: () => time,
    sleep: async (ms: number) => {
      await new Promise((resolve) => setTimeout(resolve, ms === 1000 ? 100 : 5));
      if (ms === 1000) time += 1000;
    },
  };
  const kernel = new Kernel(db, clock, config.instance, config.checks);
  try {
    await fake.start();
    for (const id of ["a", "b"])
      kernel.importTask({
        id,
        title: id,
        body: "work",
        priority: id === "a" ? 1 : 0,
        deps: [],
        checksProfile: "default",
      });
    await runQueue(db, kernel, client, slots, config, clock, 5000);
    expect(db.prepare("SELECT state FROM task WHERE id = ?").get("b")).toMatchObject({ state: "queued" });
    expect(db.prepare("SELECT count(*) AS n FROM message_intent WHERE step LIKE 'window-wrap-%'").get()).toMatchObject({
      n: 1,
    });
    expect(await readFile(join(config.dataDir, "report.md"), "utf8")).toContain("# Orchestrator report");
  } finally {
    await client.close().catch(() => {});
    await fake.close();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}, 20_000);
