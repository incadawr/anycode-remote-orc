import type { Guard, Kernel } from '../kernel/index.js';
import { DeliveryUnknownError, type SessionsClient } from '../anycode/client.js';

export interface Role { engine: 'core' | 'codex' | 'claude'; model?: string; effort?: string }
export async function ensureSession(kernel: Kernel, client: SessionsClient, guard: Guard, roleName: 'executor' | 'reviewer', role: Role, workspace: string): Promise<string> {
  const intent = kernel.sessionIntent(guard, roleName, role.engine, role.model);
  if (intent.anycodeSessionId) return intent.anycodeSessionId;
  const find = async () => {
    const result = await client.call<{ sessions: Array<{ sessionId: string; workspace: string; handle?: string }> }>('list_sessions');
    const matches = result.sessions.filter(s => s.handle === intent.handle);
    if (matches.length > 1 || matches.some(s => s.workspace !== workspace)) throw new Error('Ambiguous session handle');
    return matches[0]?.sessionId;
  };
  let sessionId = await find();
  if (!sessionId) {
    if (intent.state !== 'prepared') throw new Error('Session creation remains unknown; refusing duplicate creation');
    kernel.markCreating(guard, intent.id);
    try {
      const created = await client.call<{ sessionId: string }>('create_session', { workspace, ...role, handle: intent.handle });
      sessionId = created.sessionId;
    } catch (error) {
      if (!(error instanceof DeliveryUnknownError)) throw error;
      sessionId = await find();
      if (!sessionId) throw error;
    }
  }
  kernel.bindSession(guard, intent.id, sessionId);
  return sessionId;
}

export async function sendStep(kernel: Kernel, client: SessionsClient, guard: Guard, localSessionId: string, remoteSessionId: string, step: string, payload: string, mode: 'next_turn' | 'steer'): Promise<string> {
  const intent = kernel.messageIntent(guard, localSessionId, step, payload, mode);
  if (intent.state === 'delivered' && intent.messageId) return intent.messageId;
  if (intent.state === 'sending') {
    const result = await client.call<{ messageId?: string }>('wait_for_result', { sessionId: remoteSessionId, correlationId: intent.key, timeoutMs: 1 });
    if (!result.messageId) throw new Error('Message delivery remains unknown');
    kernel.markMessage(guard, intent.key, 'sending', 'delivered', result.messageId);
    return result.messageId;
  }
  if (intent.state !== 'prepared') throw new Error('Invalid message intent state');
  kernel.markMessage(guard, intent.key, 'prepared', 'sending');
  const result = await client.call<{ state: string; envelope?: { messageId?: string } }>('send_message', {
    sessionId: remoteSessionId, payload, mode, idempotencyKey: intent.key, correlationId: intent.key,
  });
  if (!['queued', 'acknowledged'].includes(result.state) || !result.envelope?.messageId) throw new Error('Message delivery not confirmed; reconcile before sending');
  kernel.markMessage(guard, intent.key, 'sending', 'delivered', result.envelope.messageId);
  return result.envelope.messageId;
}
