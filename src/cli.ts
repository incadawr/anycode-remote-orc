#!/usr/bin/env node
import { mkdir, readFile, readdir, realpath } from "node:fs/promises";
import { resolve, join } from "node:path";
import { parse as parseYaml } from "yaml";
import { z } from "zod";
import { loadConfig, providerAuthEnvNames } from "./config.js";
import { openDb } from "./kernel/db.js";
import { Kernel } from "./kernel/index.js";
import { systemClock } from "./util/clock.js";
import { Slots } from "./slots/index.js";
import { SessionsClient } from "./anycode/client.js";
import { Doctor, inspectSetup } from "./doctor/index.js";
import { report, writeReport } from "./report/index.js";
import { dashboard } from "./web/index.js";
import { runQueue } from "./runner/index.js";

const taskSchema = z.object({
  id: z.string(),
  title: z.string(),
  priority: z.number().int().default(0),
  deps: z.array(z.string()).default([]),
  checks: z.string().default("default"),
});
async function main() {
  const [command, arg, ...options] = process.argv.slice(2);
  if (!command || command === "--help" || command === "-h" || command === "help") {
    console.log("Usage: orc init-slots|server-projects|import|run|status|report|requeue|park|cancel|doctor");
    return;
  }
  const config = loadConfig();
  await mkdir(config.dataDir, { recursive: true });
  const db = openDb(join(config.dataDir, "orc.db"));
  const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const slots = new Slots({
    repoPath: config.repo.path,
    slotsDir: config.slots.dir,
    count: config.slots.count,
    baseBranch: config.repo.baseBranch,
    branchPrefix: config.repo.branchPrefix,
    keepPaths: config.slots.keepPaths,
  });
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    if (command === "init-slots") {
      const paths = await slots.init();
      paths.forEach((path, i) => kernel.registerSlot(`slot-${i + 1}`, path));
      console.log(paths.join("\n"));
    } else if (command === "server-projects")
      console.log(
        JSON.stringify(
          await Promise.all(
            slots.paths().map(async (path) => ({ path: await realpath(path), trusted: true, agentsMayOpen: true })),
          ),
          null,
          2,
        ),
      );
    else if (command === "import") {
      if (!arg) throw new Error("import requires a file or directory");
      const path = resolve(arg);
      let files: string[];
      try {
        files = (await readdir(path))
          .filter((f) => f.endsWith(".md"))
          .sort()
          .map((f) => join(path, f));
      } catch (e) {
        if ((e as NodeJS.ErrnoException).code !== "ENOTDIR") throw e;
        files = [path];
      }
      for (const file of files) {
        const content = await readFile(file, "utf8");
        const match = content.match(/^---\s*\r?\n([\s\S]*?)\r?\n---\s*\r?\n?([\s\S]*)$/);
        if (!match) throw new Error(`Missing front matter: ${file}`);
        const task = taskSchema.parse(parseYaml(match[1]!));
        if (!config.checks[task.checks]) throw new Error(`Unknown checks profile: ${task.checks}`);
        kernel.importTask({
          id: task.id,
          title: task.title,
          priority: task.priority,
          deps: task.deps,
          checksProfile: task.checks,
          body: match[2]!,
        });
        console.log(`Imported ${task.id}`);
      }
    } else if (command === "status")
      console.log(
        JSON.stringify(db.prepare("SELECT state, COUNT(*) AS count FROM task GROUP BY state").all(), null, 2),
      );
    else if (command === "report") {
      if (arg && (arg !== "--run" || !options[0])) throw new Error("Usage: orc report [--run id]");
      const runId = arg === "--run" ? options[0] : undefined;
      await writeReport(db, config.dataDir, runId, providerAuthEnvNames(config));
      console.log(report(db, runId, providerAuthEnvNames(config)));
    } else if (command === "requeue" || command === "park" || command === "cancel") {
      if (!arg) throw new Error(`${command} requires a task id`);
      const sessions =
        command === "requeue"
          ? []
          : (db
              .prepare(
                "SELECT s.anycode_session_id FROM session s JOIN attempt a ON a.id = s.attempt_id WHERE a.task_id = ? AND a.ended_at IS NULL AND s.anycode_session_id IS NOT NULL",
              )
              .all(arg) as Array<{ anycode_session_id: string }>);
      kernel.ownerAction(arg, command);
      for (const session of sessions)
        try {
          await client.call("cancel_turn", { sessionId: session.anycode_session_id });
        } catch (error) {
          kernel.journal("session_cancel_failed", { sessionId: session.anycode_session_id, error: String(error) });
        }
      console.log(`${arg}: ${command}`);
    } else if (command === "doctor") {
      const issues = await inspectSetup(config, slots, client);
      const health = await new Doctor(db, systemClock, config).probeAll();
      console.log(JSON.stringify({ slots: slots.paths(), issues, providers: health }, null, 2));
      if (issues.length || Object.values(health).some((state) => state === "down" || state === "needs_owner"))
        process.exitCode = 1;
    } else if (command === "run") {
      const argList = [arg, ...options].filter((x): x is string => !!x);
      const index = argList.indexOf("--until");
      const until = index >= 0 ? argList[index + 1] : config.run.until;
      if (!until || !/^([01]\d|2[0-3]):[0-5]\d$/.test(until)) throw new Error("Invalid --until time");
      const [hour, minute] = until.split(":").map(Number);
      const deadline = new Date(systemClock.now());
      deadline.setHours(hour!, minute!, 0, 0);
      if (deadline.getTime() <= systemClock.now()) deadline.setDate(deadline.getDate() + 1);
      const server = dashboard(db, config.web.port, providerAuthEnvNames(config));
      try {
        await runQueue(db, kernel, client, slots, config, systemClock, deadline.getTime());
      } finally {
        server.close();
      }
    } else throw new Error("Usage: orc init-slots|server-projects|import|run|status|report|requeue|park|cancel|doctor");
  } finally {
    await client.close().catch(() => {});
    db.close();
  }
}
main().catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
