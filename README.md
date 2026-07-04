# RaftLite

Two small, self-contained takes on distributed coordination in one repo:

- **Part A — Raft-lite** — a toy [Raft](https://raft.github.io/) cluster doing
  leader election and log replication, each node a real process talking to the
  others over TCP.
- **Part B — Redlock** — the [Redlock](https://redis.io/docs/manual/patterns/distributed-locks/)
  distributed lock algorithm across five independent Redis instances.

The two parts share nothing — neither imports the other. They're two different
answers to "how do a bunch of machines agree on something," sitting side by side
so you can compare them. This is a portfolio project meant to show the core ideas
working end to end, not a production consensus system: no log compaction, no
snapshots, no cluster membership changes.

## Quick start

```
npm install

npm run raft:demo       # Part A — no external services needed

npm run redis:up        # Part B — start five Redis instances (Docker)
npm run redlock:demo
npm run redis:down
```

Full prerequisites, ports, and troubleshooting live in **[setup.md](setup.md)**.

---

## Part A — Raft-lite

Five nodes start as followers, each running a randomized election timeout.
Whoever times out first becomes a candidate, asks the others for votes, and
becomes leader on a majority. The leader sends heartbeats to hold the term.
Commands submitted to the leader are replicated to a majority before being
committed, and every node applies committed entries in the same order. Kill the
leader and the survivors elect a new one and keep going.

### Node states

```
                 times out, starts election
     ┌──────────────────────────────────────────────┐
     │                                               ▼
┌──────────┐   loses / sees     ┌───────────┐   wins majority   ┌──────────┐
│ follower │◄───────────────────│ candidate │──────────────────►│  leader  │
└──────────┘   higher term      └───────────┘                   └──────────┘
     ▲                                                                │
     │              discovers a higher term (steps down)              │
     └────────────────────────────────────────────────────────────────┘
```

### An election, roughly

```
 candidate n5            others
     │  (timeout)          │
     ├── term++, vote for self
     ├── RequestVote ─────►│
     │◄── voteGranted ─────┤   (granted if candidate's log is up to date
     ├── majority reached  │    and the voter hasn't voted this term)
     ├── becomes leader    │
     ├── AppendEntries (heartbeat) ─────►│   followers reset their timers
```

### What the demo shows

```
npm run raft:demo
```

Cluster starts → a leader is elected → three commands commit on all five nodes →
the leader is killed → a new leader is elected (one clean term bump) → two more
commands commit on the survivors. Each step prints every node's role, term,
commit index, and log.

### Design

The state machine in `src/raft/node.ts` has **no idea TCP exists** — it reaches
peers through a `Transport` interface. That's the whole trick: the rules
(transitions, term comparisons, vote granting, commit advancement) are unit-tested
with fake timers and a fake transport, and the TCP layer is bolted on top.

| File | Role |
|------|------|
| `src/raft/node.ts` | the state machine — roles, terms, election timer, replication |
| `src/raft/log.ts` | the 1-indexed log and its conflict-resolution rule |
| `src/raft/rpc.ts` | RequestVote / AppendEntries (+ control messages) over TCP |
| `src/raft/run-node.ts` | a single node process |
| `src/raft/cluster.ts` | spawns and manages the node processes for the demo |

---

## Part B — Redlock

A lock is acquired by setting a key on every Redis instance
(`SET key value NX PX ttl`) and counting it held only if a **majority** answer
within a time budget. Release runs a check-and-delete Lua script everywhere, so
a client only ever deletes a key that still holds *its own* unique value.

```
     acquire("resource", ttl)  →  value = random()
            │
   ┌────────┼────────┬────────┬────────┐
   ▼        ▼        ▼        ▼        ▼
 redis1   redis2   redis3   redis4   redis5
  SET NX   SET NX   SET NX   SET NX   SET NX
   OK       OK       OK      (down)  (timeout)
   └────────┴────────┘
        3 of 5 = majority, inside the time budget
            │
            ▼
   acquired  (validity = ttl − elapsed − drift)
```

If a majority don't answer, whatever was set gets released and the caller gets
`null` — no deadlock.

### What the demo shows

```
npm run redis:up
npm run redlock:demo
```

Two clients race for the same lock (exactly one wins), the winner releases and
re-acquires, then a lock is held with a short TTL and becomes acquirable again
once the TTL lapses — even without an explicit release.

Behaviour that's covered:

- Two racers → exactly one acquires, the other gets a clear "not acquired".
- A crashed holder's lock auto-expires via TTL and becomes acquirable again.
- A minority of instances down → still acquirable. A majority down → not.
- You can't release a lock you don't hold (the check-and-delete is safe).

### Design

| File | Role |
|------|------|
| `src/redlock/redlock.ts` | `acquire` / `release` with the majority + validity math |
| `src/redlock/client.ts` | per-instance Redis clients and the unlock script |

---

## Tests

```
npm test
```

- **Raft unit tests** (`tests/raft-node.test.ts`, `tests/raft-log.test.ts`) —
  fake-timer-driven, no networking: election timeouts, vote rules, term handling,
  log conflict resolution, and replication.
- **Redlock integration tests** (`tests/redlock.test.ts`) — run against the real
  Redis instances; they skip themselves if the full set of five isn't up.
- **Real-process Raft cluster test** (`tests/raft-cluster.test.ts`) — spins up an
  actual TCP cluster. Opt-in because it's slower:

  ```
  RAFT_INTEGRATION=1 npm test
  ```

## Project layout

```
src/
  raft/      node state machine, TCP RPC, log, cluster manager
  redlock/   multi-instance acquire/release + client setup
  cli.ts     the two demos
tests/       unit + integration
docker-compose.yml   five Redis instances (ports 6390–6394)
```

## Stack

TypeScript on Node.js. Node RPC uses the built-in `net` module; Redlock uses
`ioredis`. Tests run on Vitest.
