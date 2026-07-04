# Setup

Everything you need to get RaftLite running locally.

## Prerequisites

| Tool   | Version | Notes                                  |
|--------|---------|----------------------------------------|
| Node.js | 20+    | `node --version`                       |
| npm     | 10+    | ships with Node                        |
| Docker  | any recent | only needed for Part B (Redlock)    |

Docker must expose the Compose plugin (`docker compose version`). The older
standalone `docker-compose` binary works too, but the npm scripts call
`docker compose`.

## Install

```
npm install
```

That's it — the only runtime dependency is `ioredis`. Everything else
(TypeScript, tsx, Vitest) is dev-only.

## Part A — Raft

No external services. Just run the demo:

```
npm run raft:demo
```

It spawns five node processes on ports **9001–9005**, elects a leader, commits a
few commands, kills the leader, elects a new one, and commits more — printing
each node's role/term/commit index as it goes.

Run a single node by hand if you want to poke at it:

```
npm run raft:node -- '{"id":"n1","port":9001,"peers":{"n2":{"host":"127.0.0.1","port":9002}}}'
```

## Part B — Redlock

Start the five Redis instances:

```
npm run redis:up
```

This runs `docker compose up -d` and publishes Redis on ports **6390–6394**
(6390 instead of the usual 6379 so it won't collide with a Redis you might
already have running locally).

Then run the demo:

```
npm run redlock:demo
```

When you're done:

```
npm run redis:down
```

## Tests

```
npm test          # unit tests + Redlock integration (if Redis is up)
npm run typecheck # tsc --noEmit
```

- The Raft state-machine and log unit tests always run — no networking, no Docker.
- The Redlock integration tests **skip themselves** unless all five Redis
  instances are reachable, so run `npm run redis:up` first to exercise them.
- The real-process Raft cluster test is opt-in (it's slower):

  ```
  RAFT_INTEGRATION=1 npm test
  ```

## Ports at a glance

| Purpose            | Ports       |
|--------------------|-------------|
| Raft nodes         | 9001–9005   |
| Redis (Redlock)    | 6390–6394   |
| Raft test cluster  | 9200–9204   |

## Troubleshooting

- **`EADDRINUSE` on a Raft port** — a previous run didn't shut down. Find and
  kill leftover nodes: `pkill -f run-node.ts`.
- **Redlock demo says "not acquired" for everything** — fewer than three Redis
  instances are up. Check with `docker ps` and `npm run redis:up`.
- **`docker compose` not found** — install the Docker Compose plugin, or start
  the five instances yourself on ports 6390–6394.
