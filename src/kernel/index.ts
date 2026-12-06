import type { DatabaseSync } from 'node:sqlite';
import type { Clock } from '../util/clock.js';
import { transaction } from './db.js';
import { createHash } from 'node:crypto';

export type Phase = 'slot_wait' | 'preparing' | 'executing' | 'checking' | 'reviewing' | 'suspended' | 'done' | 'failed';
export interface Guard { attemptId: string; lease: number; expectedPhase: Phase }
const allowed: Record<Phase, readonly Phase[]> = {
  slot_wait: ['preparing', 'failed'], preparing: ['executing', 'failed'],
  executing: ['checking', 'suspended', 'failed'], checking: ['reviewing', 'executing', 'failed'],
  reviewing: ['done', 'executing', 'suspended', 'failed'], suspended: ['executing', 'reviewing', 'failed'],
  done: [], failed: [],
};

export class Kernel {
  private readonly db: DatabaseSync;
  private readonly clock: Clock;
  constructor(db: DatabaseSync, clock: Clock) { this.db = db; this.clock = clock; }

  private guarded(guard: Guard): boolean {
    const row = this.db.prepare('SELECT a.lease AS attempt_lease, a.phase, t.lease AS task_lease FROM attempt a JOIN task t ON t.id = a.task_id WHERE a.id = ?').get(guard.attemptId) as { attempt_lease: number; task_lease: number; phase: string } | undefined;
    return !!row && row.attempt_lease === guard.lease && row.task_lease === guard.lease && row.phase === guard.expectedPhase;
  }

  sessionIntent(guard: Guard, role: 'executor' | 'reviewer', engine: string, model?: string): { id: string; handle: string; anycodeSessionId: string | null } {
    return transaction(this.db, () => {
      if (!this.guarded(guard)) throw new Error('Stale session guard');
      const id = createHash('sha256').update(`${guard.attemptId}\0${guard.lease}\0${role}`).digest('hex').slice(0, 40);
      const handle = `orc-${id}`;
      this.db.prepare("INSERT OR IGNORE INTO session (id, attempt_id, role, engine, model, state, created_at) VALUES (?, ?, ?, ?, ?, 'creating', ?)")
        .run(id, guard.attemptId, role, engine, model ?? null, this.clock.now());
      const row = this.db.prepare('SELECT anycode_session_id FROM session WHERE id = ?').get(id) as { anycode_session_id: string | null };
      return { id, handle, anycodeSessionId: row.anycode_session_id };
    });
  }

  bindSession(guard: Guard, id: string, sessionId: string): void {
    transaction(this.db, () => {
      if (!this.guarded(guard)) throw new Error('Stale session guard');
      const result = this.db.prepare("UPDATE session SET anycode_session_id = ?, state = 'idle' WHERE id = ? AND attempt_id = ? AND (anycode_session_id IS NULL OR anycode_session_id = ?)")
        .run(sessionId, id, guard.attemptId, sessionId);
      if (result.changes !== 1) throw new Error('Session intent mismatch');
    });
  }

  messageIntent(guard: Guard, sessionId: string, step: string, payload: string, mode: 'next_turn' | 'steer'): { key: string; state: string; messageId: string | null } {
    return transaction(this.db, () => {
      if (!this.guarded(guard)) throw new Error('Stale message guard');
      const key = createHash('sha256').update(`${guard.attemptId}\0${guard.lease}\0${step}`).digest('hex');
      const session = this.db.prepare('SELECT id FROM session WHERE id = ? AND attempt_id = ? AND anycode_session_id IS NOT NULL').get(sessionId, guard.attemptId);
      if (!session) throw new Error('Unknown bound session');
      this.db.prepare("INSERT OR IGNORE INTO message_intent (key, session_id, attempt_id, lease, step, payload, mode, state, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, 'prepared', ?)")
        .run(key, sessionId, guard.attemptId, guard.lease, step, payload, mode, this.clock.now());
      const row = this.db.prepare('SELECT session_id, payload, mode, state, message_id FROM message_intent WHERE key = ?').get(key) as { session_id: string; payload: string; mode: string; state: string; message_id: string | null };
      if (row.session_id !== sessionId || row.payload !== payload || row.mode !== mode) throw new Error('Message step reused with different content');
      return { key, state: row.state, messageId: row.message_id };
    });
  }

  markMessage(guard: Guard, key: string, from: 'prepared' | 'sending', to: 'sending' | 'delivered', messageId?: string): void {
    transaction(this.db, () => {
      if (!this.guarded(guard)) throw new Error('Stale message guard');
      if ((from === 'prepared' && to !== 'sending') || (from === 'sending' && (to !== 'delivered' || !messageId))) throw new Error('Invalid message transition');
      const result = this.db.prepare('UPDATE message_intent SET state = ?, message_id = ? WHERE key = ? AND attempt_id = ? AND lease = ? AND state = ?')
        .run(to, messageId ?? null, key, guard.attemptId, guard.lease, from);
      if (result.changes !== 1) throw new Error('Message transition rejected');
    });
  }

  transition(guard: Guard, next: Phase, reason: string): boolean {
    return transaction(this.db, () => {
      const row = this.db.prepare('SELECT task_id, lease, phase, head_sha FROM attempt WHERE id = ?').get(guard.attemptId) as
        { task_id: string; lease: number; phase: Phase; head_sha: string | null } | undefined;
      const task = row && this.db.prepare('SELECT lease FROM task WHERE id = ?').get(row.task_id) as { lease: number } | undefined;
      const valid = row && task && row.lease === guard.lease && task.lease === guard.lease &&
        row.phase === guard.expectedPhase && allowed[row.phase].includes(next);
      const now = this.clock.now();
      // Completion remains disabled until the pipeline can establish the full trusted check set.
      if (!valid || next === 'done') {
        this.db.prepare('INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, ?, ?, ?)')
          .run(now, row?.task_id ?? null, guard.attemptId, 'kernel', 'transition_rejected', JSON.stringify({ guard, next, reason }));
        return false;
      }
      const terminal = next === 'failed';
      this.db.prepare('UPDATE attempt SET phase = ?, phase_since = ?, ended_at = ?, end_reason = ? WHERE id = ?')
        .run(next, now, terminal ? now : null, terminal ? reason : null, guard.attemptId);
      this.db.prepare('INSERT INTO event (ts, task_id, attempt_id, source, type, data_json) VALUES (?, ?, ?, ?, ?, ?)')
        .run(now, row.task_id, guard.attemptId, 'kernel', 'transition', JSON.stringify({ from: row.phase, to: next, reason }));
      return true;
    });
  }
}
