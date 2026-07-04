import { afterAll, beforeAll, describe, expect, it } from "vitest";
import Redis from "ioredis";
import { Redlock } from "../src/redlock/redlock.js";
import { closeClients, createClients, DEFAULT_TARGETS } from "../src/redlock/client.js";

// These run against the five Redis instances from docker-compose.yml. We only
// run them if the whole set is reachable — `npm run redis:up` first. A partial
// set (e.g. a stray local redis on 6379) would fail the quorum, so skip instead.
async function pingOne(target: { host: string; port: number }): Promise<boolean> {
  const probe = new Redis({
    ...target,
    lazyConnect: true,
    connectTimeout: 500,
    maxRetriesPerRequest: 1,
    retryStrategy: () => null,
  });
  probe.on("error", () => {});
  try {
    await probe.connect();
    await probe.ping();
    return true;
  } catch {
    return false;
  } finally {
    probe.disconnect();
  }
}

async function redisAvailable(): Promise<boolean> {
  const results = await Promise.all(DEFAULT_TARGETS.map(pingOne));
  return results.every(Boolean);
}

const available = await redisAvailable();
const suite = available ? describe : describe.skip;

suite("Redlock against real Redis", () => {
  let clientsA: Redis[];
  let clientsB: Redis[];

  beforeAll(() => {
    clientsA = createClients();
    clientsB = createClients();
  });

  afterAll(async () => {
    await closeClients(clientsA);
    await closeClients(clientsB);
  });

  it("lets exactly one of two racers acquire the same lock", async () => {
    const lockA = new Redlock(clientsA);
    const lockB = new Redlock(clientsB);
    const resource = `race-${Date.now()}`;

    const [a, b] = await Promise.all([
      lockA.acquire(resource, 3000),
      lockB.acquire(resource, 3000),
    ]);

    const winners = [a, b].filter((x) => x !== null);
    expect(winners.length).toBe(1);

    if (a) await lockA.release(a);
    if (b) await lockB.release(b);
  });

  it("blocks a second acquire while held, then allows it after the TTL expires", async () => {
    const lock = new Redlock(clientsA);
    const other = new Redlock(clientsB);
    const resource = `ttl-${Date.now()}`;

    const held = await lock.acquire(resource, 700);
    expect(held).not.toBeNull();

    const blocked = await other.acquire(resource, 700);
    expect(blocked).toBeNull();

    await new Promise((r) => setTimeout(r, 900));

    const afterExpiry = await other.acquire(resource, 700);
    expect(afterExpiry).not.toBeNull();
    if (afterExpiry) await other.release(afterExpiry);
  });

  it("only releases a lock the caller actually holds", async () => {
    const lock = new Redlock(clientsA);
    const resource = `safe-${Date.now()}`;

    const held = await lock.acquire(resource, 3000);
    expect(held).not.toBeNull();

    // A forged lock with the right resource but the wrong value must not delete
    // the real one.
    await lock.release({ resource, value: "not-the-real-value", validityMs: 0 });

    const stillHeld = await new Redlock(clientsB).acquire(resource, 500);
    expect(stillHeld).toBeNull();

    if (held) await lock.release(held);
  });
});
