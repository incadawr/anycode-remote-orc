import { createHash } from "node:crypto";
import { mkdir, realpath } from "node:fs/promises";
import { createServer } from "node:net";

// A kernel-owned listening socket automatically releases the lock on process death.
// A hash collision fails closed instead of allowing two writers.
export async function acquireRunLock(dataDir: string): Promise<() => Promise<void>> {
  await mkdir(dataDir, { recursive: true });
  const path = await realpath(dataDir);
  const digest = createHash("sha256").update(path).digest();
  const port = 20000 + (digest.readUInt32BE(0) % 40000);
  const server = createServer((socket) => socket.destroy());
  try {
    await new Promise<void>((resolve, reject) => server.once("error", reject).listen(port, "127.0.0.1", resolve));
  } catch (error) {
    throw new Error(`Cannot acquire exclusive run lock for ${path}`, { cause: error });
  }
  return () => new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
}
