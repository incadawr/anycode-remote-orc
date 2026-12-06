import { existsSync, readFileSync } from "node:fs";
import { z } from "zod";

const role = z.object({
  engine: z.enum(["core", "codex", "claude"]),
  model: z.string().optional(),
  effort: z.string().optional(),
  provider: z.string(),
});
export const configSchema = z.object({
  instance: z.string().default("orc-1"),
  dataDir: z.string().default("./data"),
  repo: z.object({
    path: z.string(),
    baseBranch: z.string().default("main"),
    branchPrefix: z.string().default("orc/"),
  }),
  slots: z.object({ dir: z.string(), count: z.number().int().positive(), keepPaths: z.array(z.string()).default([]) }),
  anycode: z.object({ discoveryFile: z.string() }),
  roles: z.object({ executor: role, reviewer: role }),
  providers: z
    .array(
      z.object({
        id: z.string(),
        probe: z.object({ url: z.string().url(), authEnv: z.string().optional() }).optional(),
      }),
    )
    .default([]),
  approvals: z
    .array(
      z.object({
        match: z.object({
          role: z.enum(["executor", "reviewer"]).optional(),
          tool: z.string().optional(),
          descriptionRegex: z.string().optional(),
        }),
        decision: z.enum(["allow", "deny"]),
      }),
    )
    .default([]),
  prompts: z
    .object({
      executor: z.string().optional(),
      reviewer: z.string().optional(),
      rework: z.string().optional(),
      nudge: z.string().optional(),
    })
    .prefault({}),
  checks: z.record(
    z.string(),
    z.object({
      commands: z.array(z.object({ name: z.string(), cmd: z.string(), timeoutMin: z.number().positive().default(20) })),
      protectedPaths: z.array(z.string()).default([]),
      env: z.record(z.string(), z.string()).default({}),
    }),
  ),
  limits: z
    .object({
      maxRework: z.number().int().nonnegative().default(2),
      maxInfraRetries: z.number().int().nonnegative().default(1),
      turnSoftMin: z.number().positive().default(30),
      turnHardMin: z.number().positive().default(60),
      probeIntervalSec: z.number().positive().default(30),
      healthyProbes: z.number().int().positive().default(3),
      revivePerMin: z.number().positive().default(1),
    })
    .prefault({}),
  run: z
    .object({
      until: z.string().default("07:30"),
      maxParallel: z.number().int().positive().default(1),
      graceMin: z.number().nonnegative().default(10),
      tokensCap: z.number().nonnegative().optional(),
      usdCap: z.number().nonnegative().optional(),
      roleConcurrency: z
        .object({ executor: z.number().int().positive().optional(), reviewer: z.number().int().positive().optional() })
        .optional(),
    })
    .prefault({}),
  web: z.object({ port: z.number().int().min(1).max(65535).default(8080) }).prefault({}),
});
export type Config = z.infer<typeof configSchema>;
export function providerAuthEnvNames(config: Config): string[] {
  return config.providers.flatMap((provider) => (provider.probe?.authEnv ? [provider.probe.authEnv] : []));
}
function merge(a: unknown, b: unknown): unknown {
  if (!a || !b || typeof a !== "object" || typeof b !== "object" || Array.isArray(a) || Array.isArray(b)) return b;
  const result: Record<string, unknown> = { ...a };
  for (const [key, value] of Object.entries(b)) result[key] = key in result ? merge(result[key], value) : value;
  return result;
}
export function loadConfig(path = "orc.config.json"): Config {
  const base: unknown = JSON.parse(readFileSync(path, "utf8"));
  const localPath = path.replace(/\.json$/, ".local.json");
  const raw =
    localPath !== path && existsSync(localPath) ? merge(base, JSON.parse(readFileSync(localPath, "utf8"))) : base;
  return configSchema.parse(raw);
}
