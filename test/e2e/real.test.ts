import { execFileSync, spawn } from "node:child_process";
import { createServer } from "node:net";
import { mkdtemp, mkdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { expect, it } from "vitest";
import { fakeModel, type Step } from "./fake-model.js";
import { configSchema } from "../../src/config.js";
import { openDb } from "../../src/kernel/db.js";
import { Kernel } from "../../src/kernel/index.js";
import { Slots } from "../../src/slots/index.js";
import { SessionsClient } from "../../src/anycode/client.js";
import { Pipeline } from "../../src/pipeline/index.js";
import { systemClock } from "../../src/util/clock.js";

const serverFile = process.env.ORC_E2E_ANYCODE_SERVER;
it.skipIf(!serverFile)(
  "runs an executor and reviewer on a real AnyCode server",
  async () => {
    const root = await realpath(await mkdtemp(join(tmpdir(), "orc-real-")));
    const repo = join(root, "repo");
    await mkdir(repo);
    const git = (...args: string[]) => execFileSync("git", args, { cwd: repo, stdio: "pipe" });
    git("init", "-b", "main");
    git("config", "user.name", "Test");
    git("config", "user.email", "test@example.invalid");
    await writeFile(join(repo, "seed"), "seed");
    git("add", ".");
    git("commit", "-m", "seed");
    const slots = new Slots({
      repoPath: repo,
      slotsDir: join(root, "slots"),
      count: 1,
      baseBranch: "main",
      branchPrefix: "orc/",
      keepPaths: [],
    });
    const [slot] = await slots.init();
    const steps: Step[] = [
      { tool: "Write", args: { file_path: join(slot!, "result"), content: "done\n" } },
      { tool: "Bash", args: { command: 'git add result && git commit -m "Implement task"' } },
      { content: "Committed." },
      { content: '```json\n{"verdict":"APPROVE","findings":[]}\n```' },
    ];
    const model = fakeModel(steps);
    await new Promise<void>((ok, fail) => model.once("error", fail).listen(0, "127.0.0.1", ok));
    const modelPort = (model.address() as { port: number }).port;
    const portServer = createServer();
    await new Promise<void>((ok, fail) => portServer.once("error", fail).listen(0, "127.0.0.1", ok));
    const port = (portServer.address() as { port: number }).port;
    await new Promise<void>((ok) => portServer.close(() => ok()));
    const data = join(root, "server-data");
    await mkdir(data);
    const settings = join(root, "settings.json");
    const discovery = join(data, "communication.json");
    await writeFile(
      settings,
      JSON.stringify({
        version: 2,
        provider: {
          activeConnectionId: "conn-e2e",
          connections: [
            {
              id: "conn-e2e",
              providerId: "custom",
              model: "fake",
              baseUrl: `http://127.0.0.1:${modelPort}/v1`,
              transport: "openai-chat-completions",
              authOptional: true,
            },
          ],
        },
        tools: {},
        permissions: { alwaysAllow: [] },
        ui: { theme: "system" },
        security: { allowWeakSecretStorage: false },
      }),
    );
    await writeFile(join(data, "session-peer-policy.json"), JSON.stringify({ version: 1, off: [], grants: [[slot]] }));
    const serverConfig = join(root, "server.json");
    await writeFile(
      serverConfig,
      JSON.stringify({
        dataDir: data,
        settingsPath: settings,
        dbPath: join(data, "sessions.db"),
        communication: { port, discoveryFile: discovery },
        projects: [{ path: slot, trusted: true, agentsMayOpen: true }],
        approvals: { externalByDefault: true },
        logFile: join(data, "server.log"),
      }),
    );
    const child = spawn(process.execPath, [serverFile!, "--config", serverConfig], {
      cwd: root,
      env: { ...process.env, HOME: root, ANYCODE_NATIVE_SESSIONS_ENABLED: "1" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let output = "";
    child.stdout.on("data", (data) => {
      output += data;
    });
    child.stderr.on("data", (data) => {
      output += data;
    });
    const config = configSchema.parse({
      repo: { path: repo },
      slots: { dir: join(root, "slots"), count: 1 },
      anycode: { discoveryFile: discovery },
      roles: { executor: { engine: "core", provider: "p" }, reviewer: { engine: "core", provider: "p" } },
      approvals: [{ match: { role: "executor" }, decision: "allow" }],
      checks: { default: { commands: [{ name: "check", cmd: "test -f result" }] } },
      dataDir: join(root, "orc"),
    });
    const db = openDb(":memory:");
    const kernel = new Kernel(db, systemClock, config.instance, config.checks);
    const client = new SessionsClient(discovery);
    try {
      let ready = false;
      for (let n = 0; n < 300; n++) {
        if (child.exitCode !== null) throw new Error(`server exited: ${output}`);
        try {
          await readFile(discovery);
          ready = true;
          break;
        } catch {
          await systemClock.sleep(100);
        }
      }
      if (!ready) throw new Error(`server did not start: ${output}`);
      kernel.registerSlot("slot-1", slot!);
      kernel.importTask({
        id: "a",
        title: "A",
        body: "Create result",
        priority: 1,
        deps: [],
        checksProfile: "default",
      });
      const guard = kernel.startAttempt("a")!;
      await new Pipeline(db, kernel, client, slots, config, systemClock).run(guard.attemptId);
      expect(db.prepare("SELECT state FROM task WHERE id = ?").get("a")).toMatchObject({ state: "ready" });
      expect(db.prepare("SELECT count(*) AS n FROM session WHERE state != 'ended'").get()).toMatchObject({ n: 0 });
    } finally {
      await client.close().catch(() => {});
      db.close();
      child.kill("SIGTERM");
      await new Promise<void>((ok) => {
        if (child.exitCode !== null) ok();
        else child.once("exit", () => ok());
      });
      model.closeAllConnections();
      await new Promise<void>((ok) => model.close(() => ok()));
      await rm(root, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
    }
  },
  120_000,
);
