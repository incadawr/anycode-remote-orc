import { createServer, type Server as HttpServer } from "node:http";
import { randomUUID } from "node:crypto";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { CallToolRequestSchema, ListToolsRequestSchema } from "@modelcontextprotocol/sdk/types.js";
import { writeFile } from "node:fs/promises";

type Session = { sessionId: string; workspace: string; handle?: string; running: boolean; latestResult?: unknown };
type Message = { messageId: string; sessionId: string; state: string; result?: unknown };
export type Script = (session: Session, payload: string) => Promise<string | undefined>;
const names = [
  "list_sessions",
  "create_session",
  "send_message",
  "get_message_status",
  "wait_for_result",
  "get_session_status",
  "get_session_result",
  "list_pending_approvals",
  "answer_approval",
  "cancel_turn",
  "close_session",
  "list_agent_projects",
];

export class FakeSessions {
  private http?: HttpServer;
  private token = randomUUID();
  private sessions = new Map<string, Session>();
  private messages = new Map<string, Message>();
  private keys = new Map<string, string>();
  private correlations = new Map<string, string>();
  readonly deliveries: string[] = [];
  readonly approvals: Record<string, unknown>[] = [];
  readonly discovery: string;
  readonly script: Script;
  readonly projects: string[];
  constructor(discovery: string, script: Script, projects: string[]) {
    this.discovery = discovery;
    this.script = script;
    this.projects = projects;
  }

  async start(): Promise<void> {
    this.http = createServer(async (req, res) => {
      if (req.headers.authorization !== `Bearer ${this.token}`) {
        res.writeHead(401).end();
        return;
      }
      if (req.method !== "POST") {
        res.writeHead(405).end();
        return;
      }
      const server = new Server({ name: "fake-sessions", version: "1" }, { capabilities: { tools: {} } });
      server.setRequestHandler(ListToolsRequestSchema, async () => ({
        tools: names.map((name) => ({
          name,
          inputSchema: { type: "object" as const, properties: {}, additionalProperties: true },
        })),
      }));
      server.setRequestHandler(CallToolRequestSchema, async (request) => {
        try {
          return {
            content: [
              {
                type: "text",
                text: JSON.stringify(await this.call(request.params.name, request.params.arguments ?? {})),
              },
            ],
          };
        } catch (error) {
          return { isError: true, content: [{ type: "text", text: String(error) }] };
        }
      });
      const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined });
      await server.connect(transport);
      res.on("close", () => {
        void server.close();
      });
      await transport.handleRequest(req, res);
    });
    await new Promise<void>((resolve, reject) => this.http!.once("error", reject).listen(0, "127.0.0.1", resolve));
    await this.publish();
  }
  private async publish() {
    const port = (this.http!.address() as { port: number }).port;
    await writeFile(this.discovery, JSON.stringify({ url: `http://127.0.0.1:${port}/mcp`, token: this.token }), {
      mode: 0o600,
    });
  }
  async rotate(): Promise<void> {
    this.token = randomUUID();
    await this.publish();
  }
  async restart(): Promise<void> {
    await this.close();
    this.token = randomUUID();
    await this.start();
  }
  forgetLedger(): void {
    this.messages.clear();
    this.keys.clear();
    this.correlations.clear();
    for (const session of this.sessions.values()) delete session.latestResult;
  }
  makeResultUnknown(messageId: string): void {
    const message = this.messages.get(messageId);
    if (!message) throw new Error("Message unavailable");
    message.state = "unknown";
  }
  async close(): Promise<void> {
    if (this.http) await new Promise<void>((resolve, reject) => this.http!.close((e) => (e ? reject(e) : resolve())));
  }
  private async call(name: string, args: Record<string, unknown>): Promise<unknown> {
    const id = String(args.sessionId ?? "");
    const session = this.sessions.get(id);
    switch (name) {
      case "list_sessions":
        return { sessions: [...this.sessions.values()].map((s) => ({ ...s, state: s.running ? "running" : "idle" })) };
      case "list_agent_projects":
        return { projects: this.projects.map((path) => ({ path })) };
      case "create_session": {
        const row: Session = { sessionId: randomUUID(), workspace: String(args.workspace), running: false };
        if (typeof args.handle === "string") row.handle = args.handle;
        this.sessions.set(row.sessionId, row);
        return row;
      }
      case "send_message": {
        if (!session) throw new Error("Session unavailable");
        const key = String(args.idempotencyKey ?? randomUUID());
        const old = this.keys.get(key);
        if (old) return { state: "acknowledged", envelope: { messageId: old } };
        const messageId = randomUUID();
        this.keys.set(key, messageId);
        this.deliveries.push(key);
        if (typeof args.correlationId === "string") this.correlations.set(args.correlationId, messageId);
        const msg: Message = { messageId, sessionId: id, state: "pending" };
        this.messages.set(messageId, msg);
        session.running = true;
        void this.script(session, String(args.payload))
          .then((answer) => {
            if (answer !== undefined) {
              msg.state = "done";
              msg.result = {
                publicAnswer: answer,
                terminalReason: "completed",
                source: "live_turn",
                requestId: messageId,
                deliveredMessageIds: [messageId],
              };
              session.latestResult = msg.result;
              session.running = false;
            }
          })
          .catch((error) => {
            msg.state = "done";
            msg.result = { publicAnswer: String(error), terminalReason: "failed" };
            session.latestResult = msg.result;
            session.running = false;
          });
        return { state: "acknowledged", envelope: { messageId } };
      }
      case "get_message_status":
        return this.messages.get(String(args.messageId)) ?? { state: "unknown" };
      case "wait_for_result": {
        const msg = this.messages.get(String(args.messageId ?? this.correlations.get(String(args.correlationId))));
        if (!msg || msg.sessionId !== id) throw new Error("Message unavailable");
        return msg.state === "done"
          ? { status: "done", sessionId: id, messageId: msg.messageId, latestResult: msg.result }
          : {
              status: msg.state === "rejected" ? "rejected" : msg.state === "unknown" ? "unknown" : "pending",
              sessionId: id,
              messageId: msg.messageId,
            };
      }
      case "get_session_status":
        return session ?? {};
      case "get_session_result":
        return { latestResult: session?.latestResult };
      case "list_pending_approvals":
        return { approvals: this.approvals.filter((a) => a.sessionId === id), truncated: false };
      case "answer_approval": {
        const index = this.approvals.findIndex((a) => a.sessionId === id && a.approvalId === args.approvalId);
        if (index < 0) return { status: "not_found" };
        if (this.approvals[index]!.answerable === false) return { status: "not_answerable" };
        this.approvals.splice(index, 1);
        return { status: "answered", decision: args.decision };
      }
      case "cancel_turn":
        if (session) session.running = false;
        for (const msg of this.messages.values())
          if (msg.sessionId === id && msg.state === "pending") msg.state = "rejected";
        for (let i = this.approvals.length - 1; i >= 0; i--)
          if (this.approvals[i]!.sessionId === id) this.approvals.splice(i, 1);
        return { cancelled: !!session };
      case "close_session":
        this.sessions.delete(id);
        return {};
      default:
        throw new Error("Unknown tool");
    }
  }
}
