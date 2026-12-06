import { createServer } from 'node:http';
import { expect, it } from 'vitest';
import { configSchema } from '../src/config.js';
import { openDb } from '../src/kernel/db.js';
import { Doctor } from '../src/doctor/index.js';
import { systemClock } from '../src/util/clock.js';

it('records an outage and requires healthy probes before recovery', async () => {
  let status = 503; const server = createServer((_req, res) => res.writeHead(status).end());
  await new Promise<void>((ok, fail) => server.once('error', fail).listen(0, '127.0.0.1', ok));
  const port = (server.address() as {port: number}).port;
  const config = configSchema.parse({ repo: { path: '/repo' }, slots: { dir: '/slots', count: 1 }, anycode: { discoveryFile: '/discovery' }, roles: { executor: { engine: 'core', provider: 'p' }, reviewer: { engine: 'core', provider: 'p' } }, providers: [{ id: 'p', probe: { url: `http://127.0.0.1:${port}/models` } }], limits: { healthyProbes: 2 }, checks: { default: { commands: [] } } });
  const db = openDb(':memory:'); const doctor = new Doctor(db, systemClock, config);
  try {
    expect(await doctor.probe(config.providers[0]!)).toBe('down'); status = 200;
    expect(await doctor.probe(config.providers[0]!)).toBe('down'); expect(await doctor.probe(config.providers[0]!)).toBe('up');
    expect(db.prepare('SELECT ended_at FROM incident').get()).toHaveProperty('ended_at', expect.any(Number));
  } finally { db.close(); server.closeAllConnections(); await new Promise<void>(ok => server.close(() => ok())); }
});
