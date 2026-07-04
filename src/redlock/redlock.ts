import { randomBytes } from "node:crypto";
import type Redis from "ioredis";
import { UNLOCK_SCRIPT } from "./client.js";

export interface Lock {
  resource: string;
  value: string;
  // How long we can still safely assume we hold the lock, in ms.
  validityMs: number;
}

export interface RedlockOptions {
  // Time we allow the whole acquire round to take before giving up.
  acquireTimeoutMs?: number;
  // Accounts for clock drift between instances when computing validity.
  clockDriftFactor?: number;
}

const DEFAULT_ACQUIRE_TIMEOUT = 200;
const DEFAULT_DRIFT_FACTOR = 0.01;

export class Redlock {
  private readonly quorum: number;
  private readonly acquireTimeout: number;
  private readonly driftFactor: number;

  constructor(
    private readonly clients: Redis[],
    opts: RedlockOptions = {},
  ) {
    if (clients.length === 0) throw new Error("Redlock needs at least one Redis client");
    this.quorum = Math.floor(clients.length / 2) + 1;
    this.acquireTimeout = opts.acquireTimeoutMs ?? DEFAULT_ACQUIRE_TIMEOUT;
    this.driftFactor = opts.clockDriftFactor ?? DEFAULT_DRIFT_FACTOR;
  }

  async acquire(resource: string, ttlMs: number): Promise<Lock | null> {
    const value = randomBytes(16).toString("hex");
    const start = Date.now();

    const results = await Promise.all(
      this.clients.map((client) => this.setOnInstance(client, resource, value, ttlMs)),
    );
    const acquired = results.filter(Boolean).length;

    const elapsed = Date.now() - start;
    const drift = Math.round(this.driftFactor * ttlMs) + 2;
    const validityMs = ttlMs - elapsed - drift;

    if (acquired >= this.quorum && validityMs > 0) {
      return { resource, value, validityMs };
    }

    // Didn't get a usable majority — release whatever we did grab so we don't
    // leave stray keys around blocking the next attempt.
    await this.release({ resource, value, validityMs: 0 });
    return null;
  }

  async release(lock: Lock): Promise<void> {
    await Promise.all(
      this.clients.map((client) =>
        client
          .eval(UNLOCK_SCRIPT, 1, lock.resource, lock.value)
          .catch(() => undefined),
      ),
    );
  }

  private async setOnInstance(
    client: Redis,
    resource: string,
    value: string,
    ttlMs: number,
  ): Promise<boolean> {
    try {
      const res = await this.withTimeout(
        client.set(resource, value, "PX", ttlMs, "NX"),
        this.acquireTimeout,
      );
      return res === "OK";
    } catch {
      return false;
    }
  }

  private withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("redis timeout")), ms);
      promise.then(
        (v) => {
          clearTimeout(timer);
          resolve(v);
        },
        (e) => {
          clearTimeout(timer);
          reject(e);
        },
      );
    });
  }
}
