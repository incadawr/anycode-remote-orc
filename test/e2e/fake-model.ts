import { createServer } from "node:http";

export type Step = { content?: string; tool?: string; args?: Record<string, unknown> };
export function fakeModel(steps: Step[]) {
  return createServer(async (req, res) => {
    try {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(Buffer.from(chunk));
      if (req.method !== "POST" || !req.url?.endsWith("/chat/completions")) {
        res.writeHead(404).end();
        return;
      }
      const body = JSON.parse(Buffer.concat(chunks).toString()) as { messages?: unknown; model?: string };
      const title = JSON.stringify(body.messages).includes("come up with a short title for this coding session");
      const step = title ? { content: "Test session" } : steps.shift();
      if (!step) {
        res.writeHead(500).end("script exhausted");
        return;
      }
      res.writeHead(200, { "content-type": "text/event-stream", "cache-control": "no-cache" });
      const emit = (delta: unknown, finish_reason: string | null = null) =>
        res.write(
          `data: ${JSON.stringify({ id: "fake-completion", object: "chat.completion.chunk", created: 1, model: body.model ?? "fake", choices: [{ index: 0, delta, finish_reason }] })}\n\n`,
        );
      emit({ role: "assistant" });
      if (step.tool) {
        emit({
          tool_calls: [
            {
              index: 0,
              id: "fake-call",
              type: "function",
              function: { name: step.tool, arguments: JSON.stringify(step.args ?? {}) },
            },
          ],
        });
        emit({}, "tool_calls");
      } else {
        emit({ content: step.content ?? "" });
        emit({}, "stop");
      }
      res.end("data: [DONE]\n\n");
    } catch (error) {
      if (!res.headersSent) res.writeHead(500);
      res.end(String(error));
    }
  });
}
