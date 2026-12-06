import type { DatabaseSync } from "node:sqlite";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { scrubApprovalEvent } from "../approver/index.js";

export async function writeReport(
  db: DatabaseSync,
  dataDir: string,
  runId?: string,
  authEnvNames: readonly string[] = [],
): Promise<string> {
  const path = join(dataDir, "report.md");
  await writeFile(path, report(db, runId, authEnvNames));
  return path;
}

export function report(db: DatabaseSync, runId?: string, authEnvNames: readonly string[] = []): string {
  const tasks = (
    runId
      ? db
          .prepare(
            "SELECT * FROM task WHERE id IN (SELECT task_id FROM attempt WHERE run_id = ?) ORDER BY CASE state WHEN 'ready' THEN 0 WHEN 'parked' THEN 1 ELSE 2 END, priority DESC, id",
          )
          .all(runId)
      : db
          .prepare(
            "SELECT * FROM task ORDER BY CASE state WHEN 'ready' THEN 0 WHEN 'parked' THEN 1 ELSE 2 END, priority DESC, id",
          )
          .all()
  ) as Array<Record<string, unknown>>;
  const lines = ["# Orchestrator report", ""];
  if (runId) {
    const run = db.prepare("SELECT * FROM run WHERE id = ?").get(runId) as Record<string, unknown> | undefined;
    if (!run) throw new Error("Run not found");
    lines.push(
      `Run: ${run.id}; started: ${run.started_at}; ended: ${run.ended_at ?? "ongoing"}; tokens: ${run.tokens_used}; USD: ${run.usd_used}`,
      "",
    );
  }
  for (const task of tasks) {
    lines.push(`## ${task.id}: ${task.title}`, "", `State: **${task.state}**`, "");
    const attempts = (
      runId
        ? db.prepare("SELECT * FROM attempt WHERE task_id = ? AND run_id = ? ORDER BY n").all(String(task.id), runId)
        : db.prepare("SELECT * FROM attempt WHERE task_id = ? ORDER BY n").all(String(task.id))
    ) as Array<Record<string, unknown>>;
    for (const a of attempts) {
      const duration =
        typeof a.ended_at === "number" && typeof a.started_at === "number"
          ? `${a.ended_at - a.started_at} ms`
          : "ongoing";
      lines.push(
        `- Attempt ${a.n}: ${a.phase}; branch: ${a.branch ?? "—"}; commit: ${a.head_sha ?? "—"}; duration: ${duration}; reason: ${a.end_reason ?? "—"}`,
      );
      for (const c of db
        .prepare("SELECT * FROM check_run WHERE attempt_id = ? ORDER BY rowid")
        .all(String(a.id)) as Array<Record<string, unknown>>)
        lines.push(
          `  - Check ${c.name}: ${c.state}, exit ${c.exit_code ?? "—"}, ${c.duration_ms ?? "—"} ms; command: \`${c.cmd}\`; log: ${c.log_path ?? "—"}`,
        );
      for (const r of db.prepare("SELECT * FROM review WHERE attempt_id = ? ORDER BY rowid").all(String(a.id)) as Array<
        Record<string, unknown>
      >)
        lines.push(`  - Review ${r.verdict} on ${r.sha}: ${r.findings_json}; raw: ${r.raw_path ?? "—"}`);
    }
    lines.push("");
  }
  const incidents = db.prepare("SELECT * FROM incident ORDER BY started_at").all() as Array<Record<string, unknown>>;
  lines.push(
    "## Incidents",
    "",
    ...(incidents.length
      ? incidents.map(
          (i) =>
            `- ${i.provider}: ${i.started_at}–${i.ended_at ?? "ongoing"}; affected: ${i.affected_attempts}; revived: ${i.revived}`,
        )
      : ["None."]),
    "",
  );
  const denied = (
    runId
      ? db
          .prepare(
            "SELECT e.data_json FROM event e JOIN session s ON s.anycode_session_id = json_extract(e.data_json, '$.sessionId') JOIN attempt a ON a.id = s.attempt_id WHERE e.type = 'approval' AND json_extract(e.data_json, '$.decision') = 'deny' AND a.run_id = ? ORDER BY e.id",
          )
          .all(runId)
      : db
          .prepare(
            "SELECT data_json FROM event WHERE type = 'approval' AND json_extract(data_json, '$.decision') = 'deny' ORDER BY id",
          )
          .all()
  ) as Array<{ data_json: string }>;
  lines.push(
    "## Denied approvals",
    "",
    ...(denied.length ? denied.map((d) => `- ${scrubApprovalEvent(d.data_json, authEnvNames)}`) : ["None."]),
    "",
  );
  return lines.join("\n");
}
