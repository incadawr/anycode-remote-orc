#!/usr/bin/env node
import { mkdir, readFile, readdir, realpath } from 'node:fs/promises';
import { resolve, join } from 'node:path';
import { parse as parseYaml } from 'yaml';
import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { loadConfig } from './config.js';
import { openDb } from './kernel/db.js';
import { Kernel, type Guard, type Phase } from './kernel/index.js';
import { systemClock } from './util/clock.js';
import { Slots } from './slots/index.js';
import { SessionsClient } from './anycode/client.js';
import { Pipeline } from './pipeline/index.js';
import { closeOrphans, sendStep } from './pipeline/session.js';
import { Doctor } from './doctor/index.js';
import { report, writeReport } from './report/index.js';
import { dashboard } from './web/index.js';
import { runWindow } from './runner/window.js';

const taskSchema = z.object({ id: z.string(), title: z.string(), priority: z.number().int().default(0), deps: z.array(z.string()).default([]), checks: z.string().default('default') });
async function main() {
  const [command, arg, ...options] = process.argv.slice(2);
  const config = loadConfig(); await mkdir(config.dataDir, { recursive: true });
  const db = openDb(join(config.dataDir, 'orc.db')); const kernel = new Kernel(db, systemClock, config.instance, config.checks);
  const slots = new Slots({ repoPath: config.repo.path, slotsDir: config.slots.dir, count: config.slots.count, baseBranch: config.repo.baseBranch, branchPrefix: config.repo.branchPrefix, keepPaths: config.slots.keepPaths });
  const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    if (command === 'init-slots') { const paths = await slots.init(); paths.forEach((path, i) => kernel.registerSlot(`slot-${i + 1}`, path)); console.log(paths.join('\n')); }
    else if (command === 'server-projects') console.log(JSON.stringify(await Promise.all(slots.paths().map(async path => ({ path: await realpath(path), trusted: true, agentsMayOpen: true }))), null, 2));
    else if (command === 'import') {
      if (!arg) throw new Error('import requires a file or directory');
      const path = resolve(arg); let files: string[];
      try { files = (await readdir(path)).filter(f => f.endsWith('.md')).sort().map(f => join(path, f)); } catch (e) { if ((e as NodeJS.ErrnoException).code !== 'ENOTDIR') throw e; files = [path]; }
      for (const file of files) {
        const content = await readFile(file, 'utf8'); const match = content.match(/^---\s*\r?\n([\s\S]*?)\r?\n---\s*\r?\n?([\s\S]*)$/);
        if (!match) throw new Error(`Missing front matter: ${file}`);
        const task = taskSchema.parse(parseYaml(match[1]!)); if (!config.checks[task.checks]) throw new Error(`Unknown checks profile: ${task.checks}`);
        kernel.importTask({ id: task.id, title: task.title, priority: task.priority, deps: task.deps, checksProfile: task.checks, body: match[2]! }); console.log(`Imported ${task.id}`);
      }
    } else if (command === 'status') console.log(JSON.stringify(db.prepare('SELECT state, COUNT(*) AS count FROM task GROUP BY state').all(), null, 2));
    else if (command === 'report') { if (arg && (arg !== '--run' || !options[0])) throw new Error('Usage: orc report [--run id]'); console.log(report(db, arg === '--run' ? options[0] : undefined)); }
    else if (command === 'requeue' || command === 'park' || command === 'cancel') {
      if (!arg) throw new Error(`${command} requires a task id`);
      const sessions = db.prepare('SELECT s.anycode_session_id FROM session s JOIN attempt a ON a.id = s.attempt_id WHERE a.task_id = ? AND a.ended_at IS NULL AND s.anycode_session_id IS NOT NULL').all(arg) as Array<{ anycode_session_id: string }>;
      if (command !== 'requeue') for (const session of sessions) await client.call('cancel_turn', { sessionId: session.anycode_session_id });
      kernel.ownerAction(arg, command); console.log(`${arg}: ${command}`);
    } else if (command === 'doctor') {
      const projects = await client.call('list_agent_projects'); const health = await new Doctor(db, systemClock, config).probeAll();
      console.log(JSON.stringify({ slots: slots.paths(), projects, providers: health }, null, 2));
    } else if (command === 'run') {
      const argList = [arg, ...options].filter((x): x is string => !!x); const index = argList.indexOf('--until'); const until = index >= 0 ? argList[index + 1] : config.run.until;
      if (!until || !/^([01]\d|2[0-3]):[0-5]\d$/.test(until)) throw new Error('Invalid --until time');
      const [hour, minute] = until.split(':').map(Number); const deadline = new Date(systemClock.now()); deadline.setHours(hour!, minute!, 0, 0); if (deadline.getTime() <= systemClock.now()) deadline.setDate(deadline.getDate() + 1);
      const runId = randomUUID(); db.prepare('INSERT INTO run (id, started_at, until) VALUES (?, ?, ?)').run(runId, systemClock.now(), deadline.getTime());
      const paths = await slots.init(); paths.forEach((p, i) => kernel.registerSlot(`slot-${i + 1}`, p));
      await closeOrphans(kernel, client); const server = dashboard(db, config.web.port);
      const pipeline = new Pipeline(db, kernel, client, slots, config, systemClock); const active = new Map<string, Promise<void>>();
      const nextEligible = new Map<string, number>(); const doctor = new Doctor(db, systemClock, config); let nextProbe = 0;
      const start = (id: string) => { if (!active.has(id) && (nextEligible.get(id) ?? 0) <= systemClock.now()) { const promise = pipeline.run(id).catch(e => kernel.journal('pipeline_error', { attemptId: id, error: String(e) })).finally(() => { active.delete(id); nextEligible.set(id, systemClock.now() + 1000); }); active.set(id, promise); } };
      const recovered = db.prepare("SELECT id FROM attempt WHERE phase NOT IN ('done','failed')").all() as Array<{ id: string }>;
      for (const attempt of recovered) start(attempt.id);
      try {
        await runWindow(systemClock, deadline.getTime(), async () => {
          if (systemClock.now() >= nextProbe) { await doctor.probeAll(); nextProbe = systemClock.now() + config.limits.probeIntervalSec * 1000; }
          const outstanding = db.prepare("SELECT id FROM attempt WHERE phase NOT IN ('done','failed') ORDER BY started_at").all() as Array<{ id: string }>;
          for (const attempt of outstanding) if (active.size < Math.min(config.run.maxParallel, config.slots.count)) start(attempt.id);
          const queued = db.prepare("SELECT id FROM task WHERE state = 'queued' ORDER BY priority DESC, created_at").all() as Array<{ id: string }>;
          const unhealthy = db.prepare("SELECT id FROM provider WHERE state = 'down'").all() as Array<{ id: string }>;
          for (const task of queued) { if (systemClock.now() >= deadline.getTime() || active.size >= Math.min(config.run.maxParallel, config.slots.count) || unhealthy.some(p => p.id === config.roles.executor.provider)) break; const attempt = kernel.startAttempt(task.id, runId); if (attempt) start(attempt.attemptId); }
          if (!active.size && !outstanding.length) return false;
          await Promise.race([...active.values(), systemClock.sleep(1000)]);
          return true;
        });
        if (active.size) {
          const sessions = db.prepare("SELECT s.id, s.anycode_session_id, a.id AS attempt_id, a.lease, a.phase FROM session s JOIN attempt a ON a.id = s.attempt_id WHERE a.phase IN ('executing','reviewing') AND s.anycode_session_id IS NOT NULL").all() as Array<{ id: string; anycode_session_id: string; attempt_id: string; lease: number; phase: Phase }>;
          for (const s of sessions) { const g: Guard = { attemptId: s.attempt_id, lease: s.lease, expectedPhase: s.phase }; try { await sendStep(kernel, client, g, s.id, s.anycode_session_id, 'window-wrap', 'Wrap up and commit now.', 'steer'); } catch (e) { kernel.journal('wrap_failed', { error: String(e) }); } }
          await Promise.race([Promise.all([...active.values()]), systemClock.sleep(config.run.graceMin * 60_000)]);
          for (const s of sessions) if (active.has(s.attempt_id)) await client.call('cancel_turn', { sessionId: s.anycode_session_id }).catch(() => {});
        }
        db.prepare('UPDATE run SET ended_at = ? WHERE id = ?').run(systemClock.now(), runId);
        await writeReport(db, config.dataDir);
      } finally { server.close(); }
    } else throw new Error('Usage: orc init-slots|server-projects|import|run|status|report|requeue|park|cancel|doctor');
  } finally { await client.close().catch(() => {}); db.close(); }
}
main().catch(error => { console.error(error instanceof Error ? error.message : String(error)); process.exitCode = 1; });
