import { createServer, type Server } from "node:http";
import { readFile } from "node:fs/promises";
import type { DatabaseSync } from "node:sqlite";
import { scrubApprovalEvent } from "../approver/index.js";
import { report } from "../report/index.js";

function events(rows: Array<Record<string, unknown>>, authEnvNames: readonly string[]): Array<Record<string, unknown>> {
  return rows.map((row) =>
    row.type === "approval" && typeof row.data_json === "string"
      ? { ...row, data_json: scrubApprovalEvent(row.data_json, authEnvNames) }
      : row,
  );
}

export function dashboard(db: DatabaseSync, port: number, authEnvNames: readonly string[] = []): Server {
  const server = createServer(async (req, res) => {
    const address = server.address();
    const actualPort = typeof address === "object" && address ? address.port : port;
    if (![`127.0.0.1:${actualPort}`, `localhost:${actualPort}`].includes(req.headers.host ?? "")) {
      res.writeHead(403).end();
      return;
    }
    if (req.method !== "GET") {
      res.writeHead(405, { Allow: "GET" }).end();
      return;
    }
    const url = new URL(req.url ?? "/", "http://localhost");
    res.setHeader("X-Content-Type-Options", "nosniff");
    if (url.pathname === "/api/status") {
      res.setHeader("Content-Type", "application/json");
      res.end(
        JSON.stringify({
          tasks: db.prepare("SELECT * FROM task ORDER BY priority DESC").all(),
          attempts: db.prepare("SELECT * FROM attempt ORDER BY started_at DESC").all(),
          slots: db.prepare("SELECT * FROM slot").all(),
          providers: db.prepare("SELECT * FROM provider").all(),
          events: events(db.prepare("SELECT * FROM event ORDER BY id DESC LIMIT 100").all(), authEnvNames),
        }),
      );
      return;
    }
    if (url.pathname === "/report") {
      res.setHeader("Content-Type", "text/plain; charset=utf-8");
      res.end(report(db, undefined, authEnvNames));
      return;
    }
    if (url.pathname === "/log") {
      const path = url.searchParams.get("path");
      if (!path || !db.prepare("SELECT id FROM check_run WHERE log_path = ?").get(path)) {
        res.writeHead(404).end();
        return;
      }
      try {
        const data = await readFile(path);
        res.setHeader("Content-Type", "text/plain; charset=utf-8");
        res.end(data);
      } catch {
        res.writeHead(404).end();
      }
      return;
    }
    if (url.pathname === "/api/task") {
      const id = url.searchParams.get("id");
      const task = id && db.prepare("SELECT * FROM task WHERE id = ?").get(id);
      if (!task || !id) {
        res.writeHead(404).end();
        return;
      }
      res.setHeader("Content-Type", "application/json");
      res.end(
        JSON.stringify({
          task,
          attempts: db.prepare("SELECT * FROM attempt WHERE task_id = ? ORDER BY n").all(id),
          checks: db
            .prepare(
              "SELECT c.* FROM check_run c JOIN attempt a ON a.id = c.attempt_id WHERE a.task_id = ? ORDER BY c.rowid",
            )
            .all(id),
          reviews: db
            .prepare(
              "SELECT r.* FROM review r JOIN attempt a ON a.id = r.attempt_id WHERE a.task_id = ? ORDER BY r.rowid",
            )
            .all(id),
          events: events(db.prepare("SELECT * FROM event WHERE task_id = ? ORDER BY id").all(id), authEnvNames),
        }),
      );
      return;
    }
    if (url.pathname === "/task") {
      res.setHeader("Content-Type", "text/html; charset=utf-8");
      res.setHeader("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'");
      res.end(
        `<!doctype html><meta charset="utf-8"><title>Task</title><a href="/">Tasks</a><h1>Task</h1><pre id="task"></pre><div id="logs"></div><script>fetch('/api/task?id='+encodeURIComponent(new URLSearchParams(location.search).get('id'))).then(r=>r.json()).then(data=>{document.getElementById('task').textContent=JSON.stringify(data,null,2);for(const c of data.checks){if(c.log_path){const a=document.createElement('a');a.textContent=c.name+' log';a.href='/log?path='+encodeURIComponent(c.log_path);document.getElementById('logs').append(a,document.createElement('br'));}}})</script>`,
      );
      return;
    }
    if (url.pathname !== "/") {
      res.writeHead(404).end();
      return;
    }
    res.setHeader("Content-Type", "text/html; charset=utf-8");
    res.setHeader("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'");
    res.end(
      `<!doctype html><meta charset="utf-8"><title>Orchestrator</title><h1>Orchestrator</h1><a href="/report">Report</a><div id="tasks"></div><pre id="status"></pre><script>async function refresh(){const data=await(await fetch('/api/status')).json();document.getElementById('status').textContent=JSON.stringify(data,null,2);const list=document.getElementById('tasks');list.replaceChildren();for(const t of data.tasks){const a=document.createElement('a');a.textContent=t.id+' '+t.title+' ('+t.state+')';a.href='/task?id='+encodeURIComponent(t.id);list.append(a,document.createElement('br'));}}refresh();setInterval(refresh,5000)</script>`,
    );
  });
  server.listen(port, "127.0.0.1");
  return server;
}
