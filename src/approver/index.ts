import type { Config } from '../config.js';
import type { SessionsClient } from '../anycode/client.js';
import type { Kernel } from '../kernel/index.js';

export async function approvePending(client: SessionsClient, kernel: Kernel, sessionId: string, role: 'executor' | 'reviewer', rules: Config['approvals']): Promise<number> {
  const { approvals } = await client.call<{ approvals: Array<{ approvalId: string; tool: string; description: string; answerable: boolean }> }>('list_pending_approvals', { sessionId });
  for (const approval of approvals) {
    const index = rules.findIndex(rule => (!rule.match.role || rule.match.role === role) && (!rule.match.tool || new RegExp(rule.match.tool).test(approval.tool)) && (!rule.match.descriptionRegex || new RegExp(rule.match.descriptionRegex).test(approval.description)));
    const decision = approval.answerable && index >= 0 ? rules[index]!.decision : 'deny';
    const result = approval.answerable
      ? await client.call('answer_approval', { sessionId, approvalId: approval.approvalId, decision })
      : await client.call('cancel_turn', { sessionId });
    kernel.recordApproval(sessionId, approval.approvalId, approval.tool, approval.description, decision, index >= 0 ? String(index) : null);
    kernel.journal('approval', { sessionId, approvalId: approval.approvalId, tool: approval.tool, summary: approval.description, decision, rule: index >= 0 ? index : null, answerable: approval.answerable, result });
  }
  return approvals.length;
}
