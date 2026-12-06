import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, it } from 'vitest';
import { SessionsClient } from '../../src/anycode/client.js';
import { FakeSessions } from './index.js';

it('uses MCP, deduplicates messages and refreshes a rotated token', async () => {
  const dir = await mkdtemp(join(tmpdir(), 'orc-fake-'));
  const discovery = join(dir, 'discovery.json');
  const fake = new FakeSessions(discovery, async () => 'ok', ['/slot']);
  const client = new SessionsClient(discovery);
  try {
    await fake.start();
    const session = await client.call<{sessionId: string}>('create_session', { workspace: '/slot', handle: 't' });
    const args = { sessionId: session.sessionId, payload: 'work', mode: 'next_turn', idempotencyKey: 'key' };
    const first = await client.call<{envelope: {messageId: string}}>('send_message', args);
    const second = await client.call<{envelope: {messageId: string}}>('send_message', args);
    expect(second.envelope.messageId).toBe(first.envelope.messageId);
    expect(fake.deliveries).toEqual(['key']);
    await fake.rotate();
    expect((await client.call<{sessions: unknown[]}>('list_sessions')).sessions).toHaveLength(1);
  } finally { await client.close(); await fake.close(); await rm(dir, { recursive: true, force: true }); }
});
