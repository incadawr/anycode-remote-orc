import type { Guard, Kernel } from "../kernel/index.js";
import { DeliveryUnknownError, type SessionsClient } from "../anycode/client.js";

export class DeliveryFailure extends Error {}
export interface Role {
  engine: "core" | "codex" | "claude";
  model?: string;
  effort?: string;
}
export async function ensureSession(
  kernel: Kernel,
  client: SessionsClient,
  guard: Guard,
  roleName: "executor" | "reviewer",
  role: Role,
  workspace: string,
): Promise<string> {
  const intent = kernel.sessionIntent(guard, roleName, role.engine, role.model);
  if (intent.anycodeSessionId) return intent.anycodeSessionId;
  const find = async () => {
    const result = await client.call<{ sessions: Array<{ sessionId: string; workspace: string; handle?: string }> }>(
      "list_sessions",
    );
    const matches = result.sessions.filter((s) => s.handle === intent.handle);
    if (matches.length > 1 || matches.some((s) => s.workspace !== workspace))
      throw new Error("Ambiguous session handle");
    return matches[0]?.sessionId;
  };
  let sessionId = await find();
  if (!sessionId) {
    if (intent.state === "prepared") kernel.markCreating(guard, intent.id);
    else if (intent.state !== "creating") throw new Error("Invalid session creation state");
    try {
      const created = await client.call<{ sessionId: string }>("create_session", {
        workspace,
        engine: role.engine,
        ...(role.model ? { model: role.model } : {}),
        ...(role.effort ? { effort: role.effort } : {}),
        handle: intent.handle,
      });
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

export async function closeOrphans(kernel: Kernel, client: SessionsClient): Promise<void> {
  const known = kernel.referencedSessions();
  const { sessions } = await client.call<{ sessions: Array<{ sessionId: string; handle?: string; state?: string }> }>(
    "list_sessions",
  );
  for (const session of sessions) {
    if (
      !session.handle?.startsWith(kernel.handlePrefix) ||
      known.ids.has(session.sessionId) ||
      known.handles.has(session.handle) ||
      session.state !== "idle"
    )
      continue;
    try {
      await client.call("close_session", { sessionId: session.sessionId });
      kernel.journal("orphan_closed", { sessionId: session.sessionId, handle: session.handle });
    } catch (error) {
      kernel.journal("orphan_close_failed", { sessionId: session.sessionId, error: String(error) });
    }
  }
}

export async function sendStep(
  kernel: Kernel,
  client: SessionsClient,
  guard: Guard,
  localSessionId: string,
  remoteSessionId: string,
  step: string,
  payload: string,
  mode: "next_turn" | "steer",
  force = false,
): Promise<string> {
  const intent = kernel.messageIntent(guard, localSessionId, step, payload, mode);
  if (intent.state === "delivered" && intent.messageId && !force) return intent.messageId;
  if (intent.state === "sending" && !force) {
    try {
      const result = await client.call<{ messageId?: string }>("wait_for_result", {
        sessionId: remoteSessionId,
        correlationId: intent.key,
        timeoutMs: 1,
      });
      if (result.messageId) {
        kernel.markMessage(guard, intent.key, "sending", "delivered", result.messageId);
        return result.messageId;
      }
      throw new Error("Message unavailable");
    } catch (error) {
      if (!/Message unavailable|not_found/i.test(String(error))) throw error;
      force = true;
    }
  }
  if (force && !kernel.reconcileDelivery(guard, step)) throw new DeliveryFailure("delivery_unknown");
  if (intent.state === "prepared") kernel.markMessage(guard, intent.key, "prepared", "sending");
  else if (!force) throw new Error("Invalid message intent state");
  const result = await client.call<{ state: string; envelope?: { messageId?: string } }>("send_message", {
    sessionId: remoteSessionId,
    payload,
    mode,
    idempotencyKey: intent.key,
    correlationId: intent.key,
  });
  if (!["queued", "acknowledged"].includes(result.state) || !result.envelope?.messageId)
    throw new Error("Message delivery not confirmed; reconcile before sending");
  kernel.replaceMessage(guard, intent.key, result.envelope.messageId);
  return result.envelope.messageId;
}
