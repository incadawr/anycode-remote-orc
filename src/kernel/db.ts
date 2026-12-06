import { DatabaseSync } from "node:sqlite";

export function openDb(path: string): DatabaseSync {
  const db = new DatabaseSync(path);
  db.exec("PRAGMA foreign_keys = ON; PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 5000;");
  db.exec(`
    CREATE TABLE IF NOT EXISTS task (
      id TEXT PRIMARY KEY, title TEXT NOT NULL, body_md TEXT NOT NULL,
      priority INTEGER NOT NULL DEFAULT 0, deps TEXT NOT NULL DEFAULT '[]',
      checks_profile TEXT NOT NULL DEFAULT 'default', state TEXT NOT NULL DEFAULT 'queued',
      lease INTEGER NOT NULL DEFAULT 0, rework_used INTEGER NOT NULL DEFAULT 0,
      infra_retries_used INTEGER NOT NULL DEFAULT 0, created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS attempt (
      id TEXT PRIMARY KEY, task_id TEXT NOT NULL REFERENCES task(id), n INTEGER NOT NULL,
      lease INTEGER NOT NULL, phase TEXT NOT NULL, base_sha TEXT, start_sha TEXT, head_sha TEXT,
      slot TEXT, branch TEXT, run_id TEXT, started_at INTEGER NOT NULL, phase_since INTEGER NOT NULL,
      ended_at INTEGER, end_reason TEXT, UNIQUE(task_id, n)
    );
    CREATE TABLE IF NOT EXISTS session (
      id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL REFERENCES attempt(id), role TEXT NOT NULL,
      engine TEXT NOT NULL, model TEXT, anycode_session_id TEXT, last_message_id TEXT,
      last_idempotency_key TEXT, state TEXT NOT NULL, created_at INTEGER NOT NULL, ended_at INTEGER
    );
    CREATE TABLE IF NOT EXISTS check_run (
      id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL REFERENCES attempt(id), sha TEXT NOT NULL,
      name TEXT NOT NULL, cmd TEXT NOT NULL, exit_code INTEGER, duration_ms INTEGER,
      log_path TEXT, state TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS review (
      id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL REFERENCES attempt(id), sha TEXT NOT NULL,
      verdict TEXT NOT NULL, findings_json TEXT NOT NULL, raw_path TEXT, created_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS approval (
      id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES session(id), anycode_approval_id TEXT NOT NULL,
      tool TEXT NOT NULL, summary TEXT NOT NULL, decision TEXT NOT NULL, rule TEXT, created_at INTEGER NOT NULL,
      UNIQUE(session_id, anycode_approval_id)
    );
    CREATE TABLE IF NOT EXISTS provider (
      id TEXT PRIMARY KEY, state TEXT NOT NULL, last_ok_at INTEGER, last_err_at INTEGER,
      err_class TEXT, outage_started_at INTEGER
    );
    CREATE TABLE IF NOT EXISTS incident (
      id TEXT PRIMARY KEY, provider TEXT NOT NULL, started_at INTEGER NOT NULL, ended_at INTEGER,
      affected_attempts TEXT NOT NULL DEFAULT '[]', revived TEXT NOT NULL DEFAULT '[]'
    );
    CREATE TABLE IF NOT EXISTS slot (id TEXT PRIMARY KEY, path TEXT NOT NULL UNIQUE, attempt_id TEXT REFERENCES attempt(id));
    CREATE TABLE IF NOT EXISTS event (
      id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER NOT NULL, task_id TEXT, attempt_id TEXT,
      source TEXT NOT NULL, type TEXT NOT NULL, data_json TEXT NOT NULL DEFAULT '{}'
    );
    CREATE TABLE IF NOT EXISTS run (
      id TEXT PRIMARY KEY, started_at INTEGER NOT NULL, until INTEGER NOT NULL, ended_at INTEGER,
      tokens_used INTEGER NOT NULL DEFAULT 0, usd_used REAL NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS message_intent (
      key TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES session(id), attempt_id TEXT NOT NULL REFERENCES attempt(id),
      lease INTEGER NOT NULL, step TEXT NOT NULL, payload TEXT NOT NULL, mode TEXT NOT NULL,
      state TEXT NOT NULL, message_id TEXT, public_answer TEXT, created_at INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS usage_record (message_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, tokens INTEGER NOT NULL, usd REAL NOT NULL);
  `);
  const columns = db.prepare("PRAGMA table_info(attempt)").all() as Array<{ name: string }>;
  if (!columns.some((column) => column.name === "run_id")) db.exec("ALTER TABLE attempt ADD COLUMN run_id TEXT");
  if (!columns.some((column) => column.name === "start_sha")) db.exec("ALTER TABLE attempt ADD COLUMN start_sha TEXT");
  const messageColumns = db.prepare("PRAGMA table_info(message_intent)").all() as Array<{ name: string }>;
  if (!messageColumns.some((column) => column.name === "public_answer"))
    db.exec("ALTER TABLE message_intent ADD COLUMN public_answer TEXT");
  return db;
}

export function transaction<T>(db: DatabaseSync, f: () => T): T {
  db.exec("BEGIN IMMEDIATE");
  try {
    const result = f();
    db.exec("COMMIT");
    return result;
  } catch (error) {
    db.exec("ROLLBACK");
    throw error;
  }
}
