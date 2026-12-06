import { readFile } from "node:fs/promises";
import { homedir } from "node:os";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";

export class DeliveryUnknownError extends Error {
  readonly tool: string;
  constructor(tool: string, cause: unknown) {
    super(`${tool}: delivery status unknown; reconcile before retrying`, { cause });
    this.tool = tool;
  }
}

export type ToolName =
  | "list_sessions"
  | "create_session"
  | "send_message"
  | "get_message_status"
  | "wait_for_result"
  | "get_session_status"
  | "get_session_result"
  | "list_pending_approvals"
  | "answer_approval"
  | "cancel_turn"
  | "close_session"
  | "list_agent_projects";
const readOnly = new Set<ToolName>([
  "list_sessions",
  "get_message_status",
  "wait_for_result",
  "get_session_status",
  "get_session_result",
  "list_pending_approvals",
  "list_agent_projects",
]);

export class SessionsClient {
  private client?: Client;
  private connecting?: Promise<Client>;
  private readonly discoveryFile: string;
  constructor(discoveryFile: string) {
    this.discoveryFile = discoveryFile;
  }

  private async connect(): Promise<Client> {
    if (this.client) return this.client;
    if (this.connecting) return this.connecting;
    const connecting = (async () => {
      const path = this.discoveryFile.startsWith("~/")
        ? `${homedir()}/${this.discoveryFile.slice(2)}`
        : this.discoveryFile;
      const discovery: unknown = JSON.parse(await readFile(path, "utf8"));
      if (
        !discovery ||
        typeof discovery !== "object" ||
        !("url" in discovery) ||
        !("token" in discovery) ||
        typeof discovery.url !== "string" ||
        typeof discovery.token !== "string"
      )
        throw new Error("Invalid AnyCode discovery file");
      const url = new URL(discovery.url);
      if (url.protocol !== "http:" || !["127.0.0.1", "localhost", "[::1]"].includes(url.hostname))
        throw new Error("AnyCode discovery URL must use loopback HTTP");
      const client = new Client({ name: "anycode-remote-orc", version: "0.1.0" });
      try {
        await client.connect(
          new StreamableHTTPClientTransport(url, {
            requestInit: { headers: { Authorization: `Bearer ${discovery.token}` } },
          }),
        );
        this.client = client;
        return client;
      } catch (error) {
        await client.close().catch(() => {});
        throw error;
      }
    })();
    this.connecting = connecting;
    try {
      return await connecting;
    } finally {
      this.connecting = undefined;
    }
  }

  async close(): Promise<void> {
    const client = this.client;
    this.client = undefined;
    if (client) await client.close();
  }

  async call<T>(name: ToolName, args: Record<string, unknown> = {}): Promise<T> {
    for (let attempt = 0; ; attempt++) {
      const client = await this.connect();
      let response;
      try {
        response = await client.callTool({ name, arguments: args }, undefined, { timeout: 140000 });
      } catch (error) {
        if (this.client === client) await this.close().catch(() => {});
        if (!readOnly.has(name)) throw new DeliveryUnknownError(name, error);
        if (attempt === 0) continue;
        throw error;
      }
      if (response.isError) throw new Error(`${name}: ${JSON.stringify(response.content)}`);
      const content = response.content;
      if (!Array.isArray(content)) throw new Error(`${name}: invalid MCP content`);
      const part = content.find((item: { type?: string }) => item.type === "text") as { text?: unknown } | undefined;
      if (typeof part?.text !== "string") throw new Error(`${name}: missing text response`);
      return JSON.parse(part.text) as T;
    }
  }
}
