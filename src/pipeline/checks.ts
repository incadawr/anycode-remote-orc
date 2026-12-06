import { execFile, spawn } from 'node:child_process';
import { createWriteStream } from 'node:fs';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { promisify } from 'node:util';
import type { Clock } from '../util/clock.js';

const exec = promisify(execFile);
async function git(cwd: string, ...args: string[]) { return (await exec('git', args, { cwd, maxBuffer: 8 * 1024 * 1024 })).stdout.trim(); }
export interface Check { name: string; cmd: string; timeoutMin: number }
export interface CheckResult { name: string; cmd: string; exitCode: number | null; durationMs: number; logPath: string; timedOut: boolean }
export async function assertCleanHead(cwd: string, sha: string): Promise<void> {
  if (await git(cwd, 'rev-parse', 'HEAD') !== sha || await git(cwd, 'status', '--porcelain', '--untracked-files=all')) throw new Error('Worktree or HEAD changed');
}
export async function protectedChanges(cwd: string, base: string, head: string, paths: string[]): Promise<string[]> {
  if (!paths.length) return [];
  if (paths.some(p => !p || p.startsWith('/') || p.split(/[\\/]/).includes('..') || p.startsWith(':'))) throw new Error('Invalid protected path');
  const result = await git(cwd, 'diff', '--name-only', '-z', base, head, '--', ...paths.map(p => `:(literal)${p}`));
  return result ? result.split('\0') : [];
}
export async function runCheck(cwd: string, sha: string, check: Check, logDir: string, clock: Clock): Promise<CheckResult> {
  if (!/^[\w.-]+$/.test(check.name)) throw new Error('Invalid check name');
  await assertCleanHead(cwd, sha);
  await mkdir(logDir, { recursive: true });
  const logPath = join(logDir, `${check.name}.log`);
  const started = clock.now();
  const stream = createWriteStream(logPath, { flags: 'w' });
  const result = await new Promise<{ exitCode: number | null; timedOut: boolean }>((resolve, reject) => {
    const child = spawn(check.cmd, { cwd, shell: true, detached: process.platform !== 'win32', stdio: ['ignore', 'pipe', 'pipe'] });
    let timedOut = false;
    const timer = new AbortController();
    void clock.sleep(check.timeoutMin * 60_000, timer.signal).then(() => {
      if (timer.signal.aborted) return;
      timedOut = true; try { process.kill(-child.pid!, 'SIGKILL'); } catch { child.kill('SIGKILL'); }
    });
    child.stdout.pipe(stream, { end: false }); child.stderr.pipe(stream, { end: false });
    child.once('error', error => { timer.abort(); stream.end(); reject(error); });
    child.once('close', exitCode => { timer.abort(); stream.end(() => resolve({ exitCode, timedOut })); });
    stream.once('error', reject);
  });
  await assertCleanHead(cwd, sha);
  return { name: check.name, cmd: check.cmd, ...result, logPath, durationMs: Math.max(0, clock.now() - started) };
}
