import { createServer, type Server } from 'node:http';
import type { DatabaseSync } from 'node:sqlite';
import { report } from '../report/index.js';

export function dashboard(db: DatabaseSync, port: number): Server {
  const server = createServer((req, res) => {
    if (req.method !== 'GET') { res.writeHead(405, { Allow: 'GET' }).end(); return; }
    const url = new URL(req.url ?? '/', 'http://localhost');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    if (url.pathname === '/api/status') {
      res.setHeader('Content-Type', 'application/json');
      res.end(JSON.stringify({ tasks: db.prepare('SELECT * FROM task ORDER BY priority DESC').all(), attempts: db.prepare('SELECT * FROM attempt ORDER BY started_at DESC').all(), slots: db.prepare('SELECT * FROM slot').all(), providers: db.prepare('SELECT * FROM provider').all(), events: db.prepare('SELECT * FROM event ORDER BY id DESC LIMIT 100').all() })); return;
    }
    if (url.pathname === '/report') { res.setHeader('Content-Type', 'text/plain; charset=utf-8'); res.end(report(db)); return; }
    if (url.pathname !== '/') { res.writeHead(404).end(); return; }
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    res.setHeader('Content-Security-Policy', "default-src 'self'; script-src 'unsafe-inline'");
    res.end(`<!doctype html><meta charset="utf-8"><title>Orchestrator</title><h1>Orchestrator</h1><a href="/report">Report</a><pre id="status"></pre><script>async function refresh(){document.getElementById('status').textContent=JSON.stringify(await (await fetch('/api/status')).json(),null,2)}refresh();setInterval(refresh,5000)</script>`);
  });
  server.listen(port, '127.0.0.1'); return server;
}
