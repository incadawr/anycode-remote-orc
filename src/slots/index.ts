import { execFile } from "node:child_process";
import { mkdir, realpath } from "node:fs/promises";
import { basename, isAbsolute, join, relative, resolve, sep } from "node:path";
import { promisify } from "node:util";

const exec = promisify(execFile);
function contains(parent: string, child: string): boolean {
  const rel = relative(parent, child);
  return rel === "" || (rel !== ".." && !rel.startsWith(`..${sep}`) && !isAbsolute(rel));
}
async function git(cwd: string, ...args: string[]): Promise<string> {
  return (await exec("git", args, { cwd, maxBuffer: 8 * 1024 * 1024 })).stdout.trim();
}
export interface SlotsConfig {
  repoPath: string;
  slotsDir: string;
  count: number;
  baseBranch: string;
  branchPrefix: string;
  keepPaths: string[];
}
export class Slots {
  private readonly config: SlotsConfig;
  constructor(config: SlotsConfig) {
    if (!Number.isSafeInteger(config.count) || config.count < 1) throw new Error("Invalid slot count");
    for (const p of config.keepPaths)
      if (!p || isAbsolute(p) || p.split(/[\\/]/).includes("..") || p.startsWith("-"))
        throw new Error("Invalid keep path");
    this.config = config;
  }
  paths(): string[] {
    return Array.from({ length: this.config.count }, (_, i) => resolve(this.config.slotsDir, `slot-${i + 1}`));
  }
  async init(): Promise<string[]> {
    const repo = await realpath(this.config.repoPath);
    await mkdir(this.config.slotsDir, { recursive: true });
    const parent = await realpath(this.config.slotsDir);
    if (contains(repo, parent) || contains(parent, repo))
      throw new Error("Slots directory and repository must not contain each other");
    const rows = (await git(repo, "worktree", "list", "--porcelain"))
      .split("\n")
      .filter((line) => line.startsWith("worktree "))
      .map((line) => line.slice(9));
    const result: string[] = [];
    for (const configured of this.paths()) {
      const path = join(parent, basename(configured));
      if (!rows.includes(path)) await git(repo, "worktree", "add", "--detach", path, this.config.baseBranch);
      const actual = await realpath(path);
      if (
        actual !== path ||
        (!rows.includes(path) && (await realpath(await git(path, "rev-parse", "--show-toplevel"))) !== path)
      )
        throw new Error(`Invalid slot: ${path}`);
      result.push(path);
    }
    return result;
  }
  async plan(taskId: string, attempt: number, resumeSha?: string): Promise<{ baseSha: string; branch: string }> {
    if (!/^[A-Za-z0-9._-]+$/.test(taskId) || !Number.isSafeInteger(attempt) || attempt < 1)
      throw new Error("Invalid task or attempt");
    const repo = await realpath(this.config.repoPath);
    const remotes = await git(repo, "remote");
    if (remotes) await git(repo, "fetch", "--all", "--prune");
    if (resumeSha && !/^[0-9a-f]{40,64}$/.test(resumeSha)) throw new Error("Invalid resume SHA");
    const baseSha = await git(repo, "rev-parse", "--verify", `${resumeSha ?? this.config.baseBranch}^{commit}`);
    const branch = `${this.config.branchPrefix}${taskId}-a${attempt}`;
    await git(repo, "check-ref-format", "--branch", branch);
    const branches = await git(repo, "for-each-ref", "--format=%(refname)", `refs/heads/${branch}`);
    if (branches.split("\n").includes(`refs/heads/${branch}`)) throw new Error(`Branch already exists: ${branch}`);
    return { baseSha, branch };
  }
  async prepare(
    slot: string,
    taskId: string,
    attempt: number,
    planned?: { baseSha: string; branch: string },
  ): Promise<{ baseSha: string; branch: string }> {
    if (!/^[A-Za-z0-9._-]+$/.test(taskId) || !Number.isSafeInteger(attempt) || attempt < 1)
      throw new Error("Invalid task or attempt");
    const path = await realpath(slot);
    const parent = await realpath(this.config.slotsDir);
    if (!this.paths().some((p) => join(parent, basename(p)) === path)) throw new Error("Not a configured slot");
    const repo = await realpath(this.config.repoPath);
    if (contains(repo, parent) || contains(parent, repo))
      throw new Error("Slots directory and repository must not contain each other");
    const rows = (await git(repo, "worktree", "list", "--porcelain"))
      .split("\n")
      .filter((line) => line.startsWith("worktree "))
      .map((line) => line.slice(9));
    if (
      !rows.includes(path) ||
      path === rows[0] ||
      (await realpath(await git(path, "rev-parse", "--show-toplevel"))) !== path
    )
      throw new Error("Slot must be a registered non-main worktree");
    const common = await realpath(resolve(path, await git(path, "rev-parse", "--git-common-dir")));
    const expected = await realpath(resolve(repo, await git(repo, "rev-parse", "--git-common-dir")));
    if (common !== expected) throw new Error("Slot belongs to another repository");
    const baseSha = planned?.baseSha ?? (await this.plan(taskId, attempt)).baseSha;
    const branch = `${this.config.branchPrefix}${taskId}-a${attempt}`;
    if (planned && (planned.branch !== branch || !/^[0-9a-f]{40,64}$/.test(baseSha)))
      throw new Error("Invalid preparation plan");
    await git(repo, "check-ref-format", "--branch", branch);
    const branches = await git(repo, "for-each-ref", "--format=%(refname)", `refs/heads/${branch}`);
    const exists = branches.split("\n").includes(`refs/heads/${branch}`);
    if (exists && (!planned || (await git(repo, "rev-parse", `refs/heads/${branch}`)) !== baseSha))
      throw new Error(`Branch already exists: ${branch}`);
    await git(path, "checkout", "--detach", baseSha);
    await git(path, "reset", "--hard", baseSha);
    await git(path, "clean", "-ffdx", ...this.config.keepPaths.flatMap((p) => ["-e", p]));
    if (exists) await git(path, "switch", branch);
    else await git(path, "switch", "-c", branch);
    return { baseSha, branch };
  }
}
