import type { DatabaseSync } from 'node:sqlite';
import { randomUUID } from 'node:crypto';
import type { Config } from '../config.js';
import type { Clock } from '../util/clock.js';

export type Health = 'up' | 'down' | 'throttled' | 'needs_owner' | 'unknown';
export class Doctor {
  private readonly successes = new Map<string, number>();
  private readonly db: DatabaseSync; private readonly clock: Clock; private readonly config: Config;
  constructor(db: DatabaseSync, clock: Clock, config: Config) { this.db = db; this.clock = clock; this.config = config; }
  async probe(provider: Config['providers'][number]): Promise<Health> {
    if (!provider.probe) return 'unknown';
    let result: Health;
    const request = new AbortController(); const timer = new AbortController();
    void this.clock.sleep(10_000, timer.signal).then(() => { if (!timer.signal.aborted) request.abort(); });
    try {
      const key = provider.probe.authEnv ? process.env[provider.probe.authEnv] : undefined;
      const response = await fetch(provider.probe.url, { headers: key ? { Authorization: `Bearer ${key}` } : {}, signal: request.signal });
      result = response.ok ? 'up' : response.status === 401 || response.status === 403 ? 'needs_owner' : response.status === 429 ? 'throttled' : 'down';
    } catch { result = 'down'; } finally { timer.abort(); }
    const now = this.clock.now();
    const previous = this.db.prepare('SELECT state FROM provider WHERE id = ?').get(provider.id) as { state: string } | undefined;
    if (result === 'up' && previous?.state === 'down') {
      const n = (this.successes.get(provider.id) ?? 0) + 1; this.successes.set(provider.id, n);
      if (n < this.config.limits.healthyProbes) result = 'down';
    } else if (result !== 'up') this.successes.delete(provider.id);
    this.db.prepare('INSERT INTO provider (id, state, last_ok_at, last_err_at, err_class, outage_started_at) VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT(id) DO UPDATE SET state = excluded.state, last_ok_at = COALESCE(excluded.last_ok_at, provider.last_ok_at), last_err_at = COALESCE(excluded.last_err_at, provider.last_err_at), err_class = excluded.err_class, outage_started_at = CASE WHEN excluded.state = ? THEN COALESCE(provider.outage_started_at, excluded.outage_started_at) ELSE NULL END')
      .run(provider.id, result, result === 'up' ? now : null, result !== 'up' ? now : null, result === 'up' ? null : result, result === 'down' ? now : null, 'down');
    if (result === 'down' && previous?.state !== 'down') this.db.prepare('INSERT INTO incident (id, provider, started_at) VALUES (?, ?, ?)').run(randomUUID(), provider.id, now);
    if (result === 'up' && previous?.state === 'down') this.db.prepare('UPDATE incident SET ended_at = ? WHERE provider = ? AND ended_at IS NULL').run(now, provider.id);
    return result;
  }
  async probeAll(): Promise<Record<string, Health>> { return Object.fromEntries(await Promise.all(this.config.providers.map(async p => [p.id, await this.probe(p)] as const))); }
}
