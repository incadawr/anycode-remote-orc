import { execFile, spawn } from "node:child_process";
import { createWriteStream } from "node:fs";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";
import type { Clock } from "../util/clock.js";

const exec = promisify(execFile);
async function git(cwd: string, ...args: string[]) {
  return (await exec("git", args, { cwd, maxBuffer: 8 * 1024 * 1024 })).stdout.trim();
}
export interface Check {
  name: string;
  cmd: string;
  timeoutMin: number;
}
export interface CheckResult {
  name: string;
  cmd: string;
  exitCode: number | null;
  durationMs: number;
  logPath: string;
  timedOut: boolean;
}
export async function assertCleanHead(cwd: string, sha: string): Promise<void> {
  if (
    (await git(cwd, "rev-parse", "HEAD")) !== sha ||
    (await git(cwd, "status", "--porcelain", "--untracked-files=all"))
  )
    throw new Error("Worktree or HEAD changed");
}
export async function protectedChanges(cwd: string, base: string, head: string, paths: string[]): Promise<string[]> {
  if (!paths.length) return [];
  if (paths.some((p) => !p || p.startsWith("/") || p.split(/[\\/]/).includes("..") || p.startsWith(":")))
    throw new Error("Invalid protected path");
  const result = await git(cwd, "diff", "--name-only", "-z", base, head, "--", ...paths.map((p) => `:(literal)${p}`));
  return result ? result.split("\0") : [];
}
export async function runCheck(
  cwd: string,
  sha: string,
  check: Check,
  logDir: string,
  clock: Clock,
  signal?: AbortSignal,
  configuredEnv: Record<string, string> = {},
): Promise<CheckResult> {
  if (!/^[\w.-]+$/.test(check.name)) throw new Error("Invalid check name");
  await assertCleanHead(cwd, sha);
  await mkdir(logDir, { recursive: true });
  const logPath = join(logDir, `${check.name}.log`);
  const started = clock.now();
  const stream = createWriteStream(logPath, { flags: "w" });
  const result = await new Promise<{ exitCode: number | null; timedOut: boolean }>((resolve, reject) => {
    // The watcher sees EOF if the orchestrator dies and stops the entire check process group.
    // The command is passed as an argument, not interpolated into the wrapper.
    const wrapper =
      '(IFS= read -r _ <&3 || kill -TERM -$$ 2>/dev/null) & watcher=$!; (exec sh -c "$1") 3<&- & worker=$!; wait "$worker"; result=$?; kill "$watcher" 2>/dev/null; wait "$watcher" 2>/dev/null; exit "$result"';
    const env: NodeJS.ProcessEnv = { ...configuredEnv };
    for (const key of ["PATH", "HOME", "LANG"])
      if (process.env[key] !== undefined && env[key] === undefined) env[key] = process.env[key];
    const child = spawn("sh", ["-c", wrapper, "orc-check", check.cmd], {
      cwd,
      env,
      detached: true,
      stdio: ["ignore", "pipe", "pipe", "pipe"],
    });
    let timedOut = false;
    const stop = () => {
      timedOut = true;
      try {
        process.kill(-child.pid!, "SIGKILL");
      } catch {
        child.kill("SIGKILL");
      }
    };
    signal?.addEventListener("abort", stop, { once: true });
    if (signal?.aborted) stop();
    const timer = new AbortController();
    void clock.sleep(check.timeoutMin * 60_000, timer.signal).then(() => {
      if (timer.signal.aborted) return;
      stop();
    });
    child.stdout!.pipe(stream, { end: false });
    child.stderr!.pipe(stream, { end: false });
    child.once("error", (error) => {
      timer.abort();
      signal?.removeEventListener("abort", stop);
      stream.end();
      reject(error);
    });
    child.once("close", (exitCode) => {
      timer.abort();
      signal?.removeEventListener("abort", stop);
      stream.end(() => resolve({ exitCode, timedOut }));
    });
    stream.once("error", reject);
  });
  await assertCleanHead(cwd, sha);
  return { name: check.name, cmd: check.cmd, ...result, logPath, durationMs: Math.max(0, clock.now() - started) };
}
