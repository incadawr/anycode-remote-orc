import type { Config } from "../config.js";
import type { SessionsClient } from "../anycode/client.js";
import type { Kernel } from "../kernel/index.js";

export class NeedsHumanError extends Error {}

export function scrubSummary(input: string): string {
  let value = input;
  for (const secret of Object.values(process.env))
    if (secret && secret.length >= 4) value = value.split(secret).join("[redacted]");
  return value
    .replace(/\b(?:sk|pk|api|token|key|secret)[-_][A-Za-z0-9._-]{8,}\b/gi, "[redacted]")
    .replace(/\bBearer\s+[^\s,;]+/gi, "Bearer [redacted]")
    .replace(/((?:authorization|token|secret|password|api[_-]?key)\s*[:=]\s*)(?:Bearer\s+)?[^\s,;]+/gi, "$1[redacted]")
    .slice(0, 1000);
}

export function scrubApprovalEvent(data: string): string {
  try {
    const event = JSON.parse(data) as Record<string, unknown>;
    if (typeof event.summary === "string") event.summary = scrubSummary(event.summary);
    return JSON.stringify(event);
  } catch {
    return "[invalid approval event]";
  }
}

export async function approvePending(
  client: SessionsClient,
  kernel: Kernel,
  sessionId: string,
  role: "executor" | "reviewer",
  rules: Config["approvals"],
): Promise<number> {
  const { approvals } = await client.call<{
    approvals: Array<{ approvalId: string; tool: string; description: string; answerable: boolean }>;
  }>("list_pending_approvals", { sessionId });
  for (const approval of approvals) {
    const index = rules.findIndex(
      (rule) =>
        (!rule.match.role || rule.match.role === role) &&
        (!rule.match.tool || new RegExp(rule.match.tool).test(approval.tool)) &&
        (!rule.match.descriptionRegex || new RegExp(rule.match.descriptionRegex).test(approval.description)),
    );
    const decision = approval.answerable && index >= 0 ? rules[index]!.decision : "deny";
    if (approval.answerable)
      await client.call("answer_approval", { sessionId, approvalId: approval.approvalId, decision });
    else {
      try {
        await client.call("cancel_turn", { sessionId });
      } catch {
        /* The runner still parks the attempt. */
      }
    }
    const summary = scrubSummary(approval.description);
    kernel.recordApproval(
      sessionId,
      approval.approvalId,
      approval.tool,
      summary,
      decision,
      index >= 0 ? String(index) : null,
    );
    kernel.journal("approval", {
      sessionId,
      approvalId: approval.approvalId,
      tool: approval.tool,
      summary,
      decision,
      rule: index >= 0 ? index : null,
      answerable: approval.answerable,
    });
    if (!approval.answerable) throw new NeedsHumanError("Approval needs human intervention");
  }
  return approvals.length;
}
