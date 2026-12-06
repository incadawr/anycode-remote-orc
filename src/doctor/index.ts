import type { DatabaseSync } from "node:sqlite";
import { randomUUID } from "node:crypto";
import type { Config } from "../config.js";
import type { Clock } from "../util/clock.js";
import { execFile } from "node:child_process";
import { realpath, stat } from "node:fs/promises";
import { homedir } from "node:os";
import { promisify } from "node:util";
import type { SessionsClient } from "../anycode/client.js";
import type { Slots } from "../slots/index.js";

export type Health = "up" | "down" | "throttled" | "needs_owner" | "unknown";
export class Doctor {
  private readonly successes = new Map<string, number>();
  private readonly failures = new Map<string, Map<string, number>>();
  private readonly db: DatabaseSync;
  private readonly clock: Clock;
  private readonly config: Config;
  constructor(db: DatabaseSync, clock: Clock, config: Config) {
    this.db = db;
    this.clock = clock;
    this.config = config;
  }
  observeFailure(providerId: string, sessionId: string, text: string): Health {
    if (/\b(401|403)\b|unauthori[sz]ed|invalid.api.key/i.test(text)) return this.record(providerId, "needs_owner");
    if (/\b429\b|rate.limit|too many requests/i.test(text)) return this.record(providerId, "throttled");
    if (/\b5\d\d\b|network|unreachable|timeout|timed out|connection (?:refused|reset)/i.test(text)) {
      const failures = this.failures.get(providerId) ?? new Map<string, number>();
      for (const [id, at] of failures) if (this.clock.now() - at > 5 * 60_000) failures.delete(id);
      failures.set(sessionId, this.clock.now());
      this.failures.set(providerId, failures);
      if (failures.size >= 2) return this.record(providerId, "down");
    }
    return (
      (this.db.prepare("SELECT state FROM provider WHERE id = ?").get(providerId) as { state: Health } | undefined)
        ?.state ?? "unknown"
    );
  }
  async probe(provider: Config["providers"][number]): Promise<Health> {
    if (!provider.probe) {
      const previous = this.db.prepare("SELECT state, last_err_at FROM provider WHERE id = ?").get(provider.id) as
        { state: Health; last_err_at: number | null } | undefined;
      if (
        previous &&
        previous.state !== "up" &&
        previous.last_err_at !== null &&
        this.clock.now() - previous.last_err_at >= this.config.limits.probeIntervalSec * 1000
      )
        return this.record(provider.id, "up");
      return previous?.state ?? "unknown";
    }
    let result: Health;
    const request = new AbortController();
    const timer = new AbortController();
    void this.clock.sleep(10_000, timer.signal).then(() => {
      if (!timer.signal.aborted) request.abort();
    });
    try {
      const key = provider.probe.authEnv ? process.env[provider.probe.authEnv] : undefined;
      if (provider.probe.authEnv && !key) {
        timer.abort();
        result = "needs_owner";
        return this.record(provider.id, result);
      }
      const response = await fetch(provider.probe.url, {
        headers: key ? { Authorization: `Bearer ${key}` } : {},
        signal: request.signal,
      });
      result = response.ok
        ? "up"
        : response.status === 401 || response.status === 403
          ? "needs_owner"
          : response.status === 429
            ? "throttled"
            : "down";
    } catch {
      result = "down";
    } finally {
      timer.abort();
    }
    return this.record(provider.id, result);
  }
  private record(providerId: string, initial: Health): Health {
    let result = initial;
    const now = this.clock.now();
    const previous = this.db.prepare("SELECT state FROM provider WHERE id = ?").get(providerId) as
      { state: string } | undefined;
    if (result === "up" && previous?.state === "down") {
      const n = (this.successes.get(providerId) ?? 0) + 1;
      this.successes.set(providerId, n);
      if (n < this.config.limits.healthyProbes) result = "down";
    } else if (result !== "up") this.successes.delete(providerId);
    if (result === "up") this.failures.delete(providerId);
    this.db
      .prepare(
        "INSERT INTO provider (id, state, last_ok_at, last_err_at, err_class, outage_started_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET state = excluded.state, last_ok_at = COALESCE(excluded.last_ok_at, provider.last_ok_at), last_err_at = COALESCE(excluded.last_err_at, provider.last_err_at), err_class = excluded.err_class, outage_started_at = CASE WHEN excluded.state = ? THEN COALESCE(provider.outage_started_at, excluded.outage_started_at) ELSE NULL END",
      )
      .run(
        providerId,
        result,
        result === "up" ? now : null,
        result !== "up" ? now : null,
        result === "up" ? null : result,
        result === "down" ? now : null,
        "down",
      );
    if (result === "down" && previous?.state !== "down")
      this.db
        .prepare("INSERT INTO incident (id, provider, started_at) VALUES (?, ?, ?)")
        .run(randomUUID(), providerId, now);
    if (result === "up")
      this.db.prepare("UPDATE incident SET ended_at = ? WHERE provider = ? AND ended_at IS NULL").run(now, providerId);
    return result;
  }
  async probeAll(): Promise<Record<string, Health>> {
    const providers = [...this.config.providers];
    for (const role of Object.values(this.config.roles))
      if (!providers.some((p) => p.id === role.provider)) providers.push({ id: role.provider });
    return Object.fromEntries(await Promise.all(providers.map(async (p) => [p.id, await this.probe(p)] as const)));
  }
}

export async function inspectSetup(config: Config, slots: Slots, client: SessionsClient): Promise<string[]> {
  const issues: string[] = [];
  try {
    await promisify(execFile)("git", ["rev-parse", "--git-dir"], { cwd: config.repo.path });
  } catch {
    issues.push("Repository is not accessible to git");
  }
  const paths: string[] = [];
  for (const path of slots.paths())
    try {
      paths.push(await realpath(path));
    } catch {
      issues.push(`Slot missing: ${path}`);
    }
  const discovery = config.anycode.discoveryFile.startsWith("~/")
    ? `${homedir()}/${config.anycode.discoveryFile.slice(2)}`
    : config.anycode.discoveryFile;
  try {
    const file = await stat(discovery);
    if ((file.mode & 0o077) !== 0) issues.push("Discovery file permissions allow other users");
  } catch {
    issues.push("Discovery file is unavailable");
  }
  try {
    const result = await client.call<{ projects: Array<{ workspace: string }> }>("list_agent_projects");
    const enabled = new Set(result.projects.map((project) => project.workspace));
    for (const path of paths) if (!enabled.has(path)) issues.push(`Slot not enabled on server: ${path}`);
  } catch (error) {
    issues.push(`Sessions API unavailable: ${String(error)}`);
  }
  for (const role of Object.values(config.roles))
    if (!config.providers.find((p) => p.id === role.provider)?.probe)
      issues.push(`Provider ${role.provider} has no health probe; failures expire after backoff`);
  if (config.run.maxParallel > config.slots.count) issues.push("maxParallel exceeds slot count");
  for (const [name, profile] of Object.entries(config.checks)) {
    if (
      new Set(profile.commands.map((c) => c.name)).size !== profile.commands.length ||
      profile.commands.some((c) => !/^[\w.-]+$/.test(c.name))
    )
      issues.push(`Invalid or duplicate check names in ${name}`);
  }
  try {
    for (const rule of config.approvals) {
      if (rule.match.tool) new RegExp(rule.match.tool);
      if (rule.match.descriptionRegex) new RegExp(rule.match.descriptionRegex);
    }
  } catch {
    issues.push("Invalid approval regular expression");
  }
  return issues;
}
