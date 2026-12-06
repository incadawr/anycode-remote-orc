import { execFileSync } from 'node:child_process';
import { mkdtemp, mkdir, writeFile, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { expect, it } from 'vitest';
import { FakeSessions } from './fake-sessions/index.js';
import { openDb } from '../src/kernel/db.js';
import { Kernel } from '../src/kernel/index.js';
import { SessionsClient } from '../src/anycode/client.js';
import { Slots } from '../src/slots/index.js';
import { Pipeline } from '../src/pipeline/index.js';
import { configSchema } from '../src/config.js';
import { systemClock } from '../src/util/clock.js';

it('executes a task, verifies checks and accepts a review on the commit', async () => {
  const root = await mkdtemp(join(tmpdir(), 'orc-pipeline-')); const repo = join(root, 'repo'); await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync('git', args, { cwd, stdio: 'pipe' });
  git(repo, 'init', '-b', 'main'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.invalid');
  await writeFile(join(repo, 'seed'), 'seed'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'seed');
  const config = configSchema.parse({ repo: { path: repo }, slots: { dir: join(root, 'slots'), count: 1 }, anycode: { discoveryFile: join(root, 'discovery') }, roles: { executor: { engine: 'core', provider: 'p' }, reviewer: { engine: 'core', provider: 'p' } }, checks: { default: { commands: [{ name: 'check', cmd: 'test -f result' }] } }, dataDir: join(root, 'data') });
  const slots = new Slots({ repoPath: repo, slotsDir: config.slots.dir, count: 1, baseBranch: 'main', branchPrefix: 'orc/', keepPaths: [] });
  const [path] = await slots.init();
  const fake = new FakeSessions(config.anycode.discoveryFile, async (session, prompt) => {
    if (prompt.startsWith('Review commit')) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
    await writeFile(join(session.workspace, 'result'), 'done'); git(session.workspace, 'add', 'result'); git(session.workspace, 'commit', '-m', 'Implement task'); return 'done';
  }, [path!]);
  const db = openDb(':memory:'); const kernel = new Kernel(db, systemClock, config.instance, config.checks); const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start(); kernel.registerSlot('slot-1', path!); kernel.importTask({ id: 'a', title: 'A', body: 'work', priority: 1, deps: [], checksProfile: 'default' });
    const guard = kernel.startAttempt('a')!; await new Pipeline(db, kernel, client, slots, config, systemClock).run(guard.attemptId);
    expect(db.prepare('SELECT state FROM task WHERE id = ?').get('a')).toMatchObject({ state: 'ready' });
    const attempt = db.prepare('SELECT head_sha FROM attempt WHERE id = ?').get(guard.attemptId) as { head_sha: string };
    expect(db.prepare('SELECT sha, verdict FROM review').get()).toMatchObject({ sha: attempt.head_sha, verdict: 'APPROVE' });
  } finally { await client.close(); await fake.close(); db.close(); await rm(root, { recursive: true, force: true }); }
});

it('reworks in the same executor session after review findings', async () => {
  const root = await mkdtemp(join(tmpdir(), 'orc-rework-')); const repo = join(root, 'repo'); await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync('git', args, { cwd, stdio: 'pipe' });
  git(repo, 'init', '-b', 'main'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.invalid');
  await writeFile(join(repo, 'seed'), 'seed'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'seed');
  const config = configSchema.parse({ repo: { path: repo }, slots: { dir: join(root, 'slots'), count: 1 }, anycode: { discoveryFile: join(root, 'discovery') }, roles: { executor: { engine: 'core', provider: 'p' }, reviewer: { engine: 'core', provider: 'p' } }, checks: { default: { commands: [{ name: 'check', cmd: 'test -f result' }] } }, dataDir: join(root, 'data') });
  const slots = new Slots({ repoPath: repo, slotsDir: config.slots.dir, count: 1, baseBranch: 'main', branchPrefix: 'orc/', keepPaths: [] }); const [path] = await slots.init();
  let reviewCount = 0; const executors: string[] = [];
  const fake = new FakeSessions(config.anycode.discoveryFile, async (session, prompt) => {
    if (prompt.startsWith('Review commit')) return ++reviewCount === 1 ? '```json\n{"verdict":"CHANGES","findings":[{"severity":"major","file":"result","line":1,"text":"fix it"}]}\n```' : '```json\n{"verdict":"APPROVE","findings":[]}\n```';
    executors.push(session.sessionId); await writeFile(join(session.workspace, 'result'), `revision ${executors.length}`); git(session.workspace, 'add', 'result'); git(session.workspace, 'commit', '-m', 'Update result'); return 'done';
  }, [path!]);
  const db = openDb(':memory:'); const kernel = new Kernel(db, systemClock, config.instance, config.checks); const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start(); kernel.registerSlot('slot-1', path!); kernel.importTask({ id: 'a', title: 'A', body: 'work', priority: 1, deps: [], checksProfile: 'default' });
    const guard = kernel.startAttempt('a')!; await new Pipeline(db, kernel, client, slots, config, systemClock).run(guard.attemptId);
    expect(db.prepare('SELECT state, rework_used FROM task WHERE id = ?').get('a')).toMatchObject({ state: 'ready', rework_used: 1 });
    expect(executors).toHaveLength(2); expect(executors[0]).toBe(executors[1]); expect(reviewCount).toBe(2);
  } finally { await client.close(); await fake.close(); db.close(); await rm(root, { recursive: true, force: true }); }
});

it('parks a repeated check failure while an independent task can complete', async () => {
  const root = await mkdtemp(join(tmpdir(), 'orc-failure-')); const repo = join(root, 'repo'); await mkdir(repo);
  const git = (cwd: string, ...args: string[]) => execFileSync('git', args, { cwd, stdio: 'pipe' });
  git(repo, 'init', '-b', 'main'); git(repo, 'config', 'user.name', 'Test'); git(repo, 'config', 'user.email', 'test@example.invalid');
  await writeFile(join(repo, 'seed'), 'seed'); git(repo, 'add', '.'); git(repo, 'commit', '-m', 'seed');
  const config = configSchema.parse({ repo: { path: repo }, slots: { dir: join(root, 'slots'), count: 1 }, anycode: { discoveryFile: join(root, 'discovery') }, roles: { executor: { engine: 'core', provider: 'p' }, reviewer: { engine: 'core', provider: 'p' } }, checks: { bad: { commands: [{ name: 'check', cmd: 'echo broken; exit 1' }] }, good: { commands: [{ name: 'check', cmd: 'test -f result' }] } }, dataDir: join(root, 'data') });
  const slots = new Slots({ repoPath: repo, slotsDir: config.slots.dir, count: 1, baseBranch: 'main', branchPrefix: 'orc/', keepPaths: [] }); const [path] = await slots.init();
  let executions = 0;
  const fake = new FakeSessions(config.anycode.discoveryFile, async (session, prompt) => {
    if (prompt.startsWith('Review commit')) return '```json\n{"verdict":"APPROVE","findings":[]}\n```';
    await writeFile(join(session.workspace, 'result'), `revision ${++executions}`); git(session.workspace, 'add', 'result'); git(session.workspace, 'commit', '-m', 'Update result'); return 'done';
  }, [path!]);
  const db = openDb(':memory:'); const kernel = new Kernel(db, systemClock, config.instance, config.checks); const client = new SessionsClient(config.anycode.discoveryFile);
  try {
    await fake.start(); kernel.registerSlot('slot-1', path!);
    kernel.importTask({ id: 'bad', title: 'Bad', body: 'work', priority: 1, deps: [], checksProfile: 'bad' });
    kernel.importTask({ id: 'good', title: 'Good', body: 'work', priority: 0, deps: [], checksProfile: 'good' });
    const pipeline = new Pipeline(db, kernel, client, slots, config, systemClock);
    await pipeline.run(kernel.startAttempt('bad')!.attemptId); await pipeline.run(kernel.startAttempt('good')!.attemptId);
    expect(db.prepare('SELECT state, rework_used FROM task WHERE id = ?').get('bad')).toMatchObject({ state: 'parked', rework_used: 1 });
    expect(db.prepare('SELECT state FROM task WHERE id = ?').get('good')).toMatchObject({ state: 'ready' });
  } finally { await client.close(); await fake.close(); db.close(); await rm(root, { recursive: true, force: true }); }
});
