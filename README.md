# RaftLite

Two small takes on distributed coordination, living in one repo:

- **Part A — Raft-lite:** a toy [Raft](https://raft.github.io/) cluster doing
  leader election and log replication, with each node running as its own process
  and talking to the others over TCP.
- **Part B — Redlock:** the [Redlock](https://redis.io/docs/manual/patterns/distributed-locks/)
  distributed lock algorithm against five independent Redis instances.

The two parts are independent — neither imports the other. It's a portfolio
project meant to show the ideas working end to end, not a production consensus
system. No log compaction, no snapshots, no cluster membership changes.

## Requirements

- Node.js 20+
- Docker (for Part B's Redis instances)

```
npm install
```

## Part A — Raft-lite

Five nodes start as followers. Each runs a randomized election timeout; whoever
times out first becomes a candidate, asks the others for votes, and becomes
leader on a majority. The leader sends heartbeats to hold the term. Commands
submitted to the leader are replicated to a majority before being committed, and
followers apply committed entries in order. Kill the leader and the survivors
elect a new one.

### Node states

```
                 times out, starts election
     ┌──────────────────────────────────────────────┐
     │                                               ▼
┌──────────┐   grants/loses     ┌───────────┐   wins majority   ┌──────────┐
│ follower │◄───────────────────│ candidate │──────────────────►│  leader  │
└──────────┘   sees higher term └───────────┘                   └──────────┘
     ▲                                                                │
     │              discovers a higher term (steps down)              │
     └────────────────────────────────────────────────────────────────┘
```

### Election, roughly

```
 follower n3        follower n5        others
     │  (timeout)        │               │
     ├── becomes candidate, term++       │
     ├── RequestVote ───►│               │
     ├── RequestVote ───────────────────►│
     │◄── voteGranted ───┤               │
     │◄── voteGranted ───────────────────┤
     ├── majority reached               │
     ├── becomes leader                 │
     ├── AppendEntries (heartbeat) ─────►│  (followers reset their timers)
```

### Run the demo

```
npm run raft:demo
```

It starts the cluster, waits for a leader, commits a few commands, kills the
leader, waits for a new one, and commits a couple more — printing each node's
role, term, commit index, and log along the way.

### How it's put together

- `src/raft/node.ts` — the state machine: roles, terms, vote granting, the
  election timer, and log replication. It has no networking; it talks to peers
  through a `Transport` interface, which is what makes the rules unit-testable.
- `src/raft/log.ts` — the 1-indexed log with the conflict-resolution rule.
- `src/raft/rpc.ts` — RequestVote / AppendEntries (plus control messages) over
  TCP, and the `TcpTransport` a node uses to reach its peers.
- `src/raft/run-node.ts` — one node process.
- `src/raft/cluster.ts` — spawns and manages the node processes for the demo.

## Part B — Redlock

Bring up five independent Redis instances:

```
npm run redis:up      # docker compose up -d, ports 6390-6394
```

A lock is acquired by setting a key (`SET key value NX PX ttl`) on every
instance and counting it acquired only if a majority answer within a time
budget. Release runs a check-and-delete Lua script on every instance, so you
only ever delete a key that still holds *your* unique value.

```
     acquire("resource", ttl)
            │
   value = random()
            │
   ┌────────┼────────┬────────┬────────┐
   ▼        ▼        ▼        ▼        ▼
 redis1   redis2   redis3   redis4   redis5
  SET NX   SET NX   SET NX   SET NX   SET NX
   OK       OK       OK      (down)  (timeout)
   └────────┴────────┘
        3 of 5 = majority, within the time budget
            │
            ▼
   acquired (validity = ttl - elapsed - drift)
```

If a majority don't answer, whatever was set is released and the caller gets
`null` — no deadlock.

### Run the demo

```
npm run redis:up      # if not already up
npm run redlock:demo
```

It races two clients for the same lock (one wins), releases and re-acquires,
then holds a lock with a short TTL and shows it becoming acquirable again once
the TTL lapses — even without an explicit release.

When you're done:

```
npm run redis:down
```

### How it's put together

- `src/redlock/client.ts` — creates the per-instance Redis clients and holds the
  unlock script.
- `src/redlock/redlock.ts` — `acquire` / `release` with the majority and
  validity math.

## Tests

```
npm test
```

By default this runs:

- Raft state-machine unit tests (`tests/raft-node.test.ts`), driven by fake
  timers and a fake transport — election timeouts, vote granting, term rules,
  and log replication, no real networking.
- Log unit tests (`tests/raft-log.test.ts`).
- Redlock integration tests (`tests/redlock.test.ts`) against the Redis
  instances — they skip themselves if the full set of five isn't up, so run
  `npm run redis:up` first to exercise them.

There's also a real-process Raft integration test that spins up an actual TCP
cluster. It's slower, so it's opt-in:

```
RAFT_INTEGRATION=1 npm test
```

## Project layout

```
src/
  raft/      node state machine, TCP RPC, log, cluster manager
  redlock/   multi-instance acquire/release + client setup
  cli.ts     the two demos
tests/
docker-compose.yml   five Redis instances
```
