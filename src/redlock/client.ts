import Redis from "ioredis";

// Only delete the key if it still holds the value we set. Releasing a lock must
// never clobber a lock someone else acquired after ours expired.
export const UNLOCK_SCRIPT = `
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
else
  return 0
end
`;

export interface RedisTarget {
  host: string;
  port: number;
}

// The five local instances from docker-compose.yml.
export const DEFAULT_TARGETS: RedisTarget[] = [
  { host: "127.0.0.1", port: 6390 },
  { host: "127.0.0.1", port: 6391 },
  { host: "127.0.0.1", port: 6392 },
  { host: "127.0.0.1", port: 6393 },
  { host: "127.0.0.1", port: 6394 },
];

export function createClients(targets: RedisTarget[] = DEFAULT_TARGETS): Redis[] {
  return targets.map((t) => {
    const client = new Redis({
      host: t.host,
      port: t.port,
      // Don't reconnect forever to a dead instance — one attempt, then give up
      // so the per-command timeout in Redlock decides the majority quickly.
      maxRetriesPerRequest: 1,
      retryStrategy: () => null,
      lazyConnect: false,
    });
    // A down instance is expected and handled per-command; swallow the socket
    // error so it doesn't surface as an unhandled event.
    client.on("error", () => {});
    return client;
  });
}

export async function closeClients(clients: Redis[]): Promise<void> {
  await Promise.all(clients.map((c) => c.quit().catch(() => c.disconnect())));
}
