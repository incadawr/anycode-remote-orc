import { describe, expect, it } from 'vitest';
import { openDb } from '../src/kernel/db.js';
import { Kernel } from '../src/kernel/index.js';

describe('kernel transition fencing', () => {
  it('reserves one slot atomically and waits for dependencies', () => {
    const db = openDb(':memory:');
    const kernel = new Kernel(db, { now: () => 1, sleep: async () => {} });
    kernel.registerSlot('slot-1', '/slot-1');
    kernel.importTask({ id: 'a', title: 'A', body: '', priority: 0, deps: [], checksProfile: 'default' });
    kernel.importTask({ id: 'b', title: 'B', body: '', priority: 0, deps: ['a'], checksProfile: 'default' });
    expect(kernel.startAttempt('b')).toBeUndefined();
    expect(kernel.startAttempt('a')).toMatchObject({ lease: 1, expectedPhase: 'slot_wait' });
    expect(kernel.startAttempt('a')).toBeUndefined();
    db.close();
  });
  it('rejects stale leases, wrong phases and unverified completion while journalling them', () => {
    const db = openDb(':memory:');
    db.prepare("INSERT INTO task (id, title, body_md, lease, state, created_at, updated_at) VALUES ('t', 'T', '', 2, 'running', 0, 0)").run();
    db.prepare("INSERT INTO attempt (id, task_id, n, lease, phase, started_at, phase_since) VALUES ('a', 't', 1, 2, 'executing', 0, 0)").run();
    const kernel = new Kernel(db, { now: () => 42, sleep: async () => {} });
    expect(kernel.transition({ attemptId: 'a', lease: 1, expectedPhase: 'executing' }, 'checking', 'late')).toBe(false);
    expect(kernel.transition({ attemptId: 'a', lease: 2, expectedPhase: 'reviewing' }, 'done', 'approve')).toBe(false);
    expect(kernel.transition({ attemptId: 'a', lease: 2, expectedPhase: 'executing' }, 'checking', 'finished')).toBe(true);
    expect(db.prepare('SELECT phase FROM attempt WHERE id = ?').get('a')).toMatchObject({ phase: 'checking' });
    expect(db.prepare('SELECT count(*) AS n FROM event').get()).toMatchObject({ n: 3 });
    db.close();
  });
});
