import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { runWindow } from '../src/runner/window.js';
import { SessionsClient } from '../src/anycode/client.js';
import { FakeSessions } from './fake-sessions/index.js';
import { openDb } from '../src/kernel/db.js';
import { writeReport } from '../src/report/index.js';

it('stops scheduling at the deadline and sends wrap-up to the active session', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'orc-window-')); const discovery = join(dir, 'discovery');
  const fake = new FakeSessions(discovery, async () => undefined, ['/slot']); const client = new SessionsClient(discovery); const db = openDb(':memory:');
  let time = 0; const clock = { now: () => time, sleep: async (ms: number) => { time += ms; } }; let started = 0; let sessionId = '';
  try {
    await fake.start();
    const outcome = await runWindow(clock, 100, async () => {
      if (!started) { sessionId = (await client.call<{sessionId: string}>('create_session', { workspace: '/slot' })).sessionId; await client.call('send_message', { sessionId, payload: 'work', mode: 'next_turn', idempotencyKey: 'work' }); started++; }
      await clock.sleep(100); return true;
    });
    expect(outcome).toBe('deadline');
    await client.call('send_message', { sessionId, payload: 'wrap up', mode: 'steer', idempotencyKey: 'wrap' });
    expect(await readFile(await writeReport(db, dir), 'utf8')).toContain('# Orchestrator report');
    expect(started).toBe(1); expect(fake.deliveries).toEqual(['work', 'wrap']);
  } finally { db.close(); await client.close(); await fake.close(); await rm(dir, { recursive: true, force: true }); }
});
