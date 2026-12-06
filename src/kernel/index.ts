import type { DatabaseSync } from 'node:sqlite';
import type { Clock } from '../util/clock.js';
import { transaction } from './db.js';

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
