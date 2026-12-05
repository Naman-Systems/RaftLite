# RaftLite

> Two answers to the same question: **how do a bunch of machines agree on something?**
> A from-scratch Raft cluster (consensus) and the Redlock algorithm (distributed locking), side by side in one TypeScript repo.

![TypeScript](https://img.shields.io/badge/TypeScript-5.x-3178C6?logo=typescript&logoColor=white)
![Node.js](https://img.shields.io/badge/Node.js-runtime-339933?logo=nodedotjs&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-5%20instances-DC382D?logo=redis&logoColor=white)
![Tests](https://img.shields.io/badge/tests-Vitest-6E9F18?logo=vitest&logoColor=white)

| | Part A: Raft-lite | Part B: Redlock |
|---|---|---|
| **Problem** | Replicate a log so every node applies the same commands in the same order | Make sure only one client holds a lock at a time |
| **Approach** | Leader election + majority-committed log replication | `SET NX PX` on 5 independent Redis instances, majority wins |
| **Transport** | Real OS processes talking over raw TCP (`net`) | `ioredis` clients |
| **Fault story** | Kill the leader, a new one is elected, the cluster keeps going | Minority of Redis nodes down is fine; crashed holder's lock expires via TTL |

The two parts share nothing: neither imports the other. This is a **portfolio project** meant to show the core ideas working end to end, not a production consensus system (no log compaction, no snapshots, no membership changes).

## Contents

- [Quick start](#quick-start)
- [Part A: Raft-lite](#part-a--raft-lite)
- [Part B: Redlock](#part-b--redlock)
- [Tests](#tests)
- [Project layout](#project-layout)
- [Limitations and non-goals](#limitations-and-non-goals)
- [Further reading](#further-reading)

## Quick start

```bash
npm install

# Part A: no external services needed
npm run raft:demo

# Part B: needs Docker for five Redis instances
npm run redis:up
npm run redlock:demo
npm run redis:down
```

Full prerequisites, ports, and troubleshooting live in **[setup.md](setup.md)**.

---

## Part A: Raft-lite

Five nodes start as followers, each with a randomized election timeout. Whoever times out first becomes a candidate and asks the others for votes. On a majority it becomes leader and sends heartbeats to hold its term. Commands submitted to the leader are replicated to a majority before being committed, and every node applies committed entries in the same order. Kill the leader and the survivors elect a new one and carry on.

### Node states

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> Candidate: election timeout
    Candidate --> Candidate: timeout, split vote (new term)
    Candidate --> Leader: wins majority of votes
    Candidate --> Follower: loses / sees higher term
    Leader --> Follower: discovers higher term (steps down)
```

### An election

```mermaid
sequenceDiagram
    participant C as Candidate (n5)
    participant P as Other nodes
    Note over C: election timeout fires
    C->>C: term++, vote for self
    C->>P: RequestVote(term, lastLogIndex, lastLogTerm)
    P-->>C: voteGranted
    Note over P: granted only if candidate's log is up to date<br/>and the voter hasn't voted this term
    Note over C: majority reached, becomes leader
    C->>P: AppendEntries (heartbeat)
    Note over P: followers reset their election timers
```

### Log replication

```mermaid
sequenceDiagram
    participant Cl as Client
    participant L as Leader
    participant F as Followers
    Cl->>L: submit(command)
    L->>L: append to local log
    L->>F: AppendEntries(entries)
    F-->>L: success
    Note over L: majority has the entry, advance commitIndex
    L-->>Cl: committed
    L->>F: next AppendEntries carries new commitIndex
    Note over F: apply committed entries in order
```

### What the demo shows

```bash
npm run raft:demo
```

1. Cluster starts and a leader is elected.
2. Three commands commit on all five nodes.
3. The leader is killed.
4. A new leader is elected (one clean term bump).
5. Two more commands commit on the four survivors.

Every step prints each node's role, term, commit index, and log.

### Design

The state machine in `src/raft/node.ts` has **no idea TCP exists**. It reaches peers through a `Transport` interface. That's the key trick: the rules (transitions, term comparisons, vote granting, commit advancement) are unit-tested with fake timers and a fake transport, and the TCP layer is bolted on top.

```mermaid
flowchart LR
    subgraph Core["Pure logic (unit-tested)"]
        N["node.ts<br/>state machine"]
        L["log.ts<br/>1-indexed log"]
        N --> L
    end
    N -- "Transport interface" --> T["rpc.ts<br/>TCP RPC"]
    T --> R["run-node.ts<br/>one node process"]
    CL["cluster.ts<br/>spawns and manages nodes"] --> R
```

| File | Role |
|------|------|
| `src/raft/node.ts` | The state machine: roles, terms, election timer, replication |
| `src/raft/log.ts` | The 1-indexed log and its conflict-resolution rule |
| `src/raft/rpc.ts` | RequestVote / AppendEntries (plus control messages) over TCP |
| `src/raft/run-node.ts` | A single node process |
| `src/raft/cluster.ts` | Spawns and manages the node processes for the demo |

---

## Part B: Redlock

A lock is acquired by setting a key on every Redis instance (`SET key value NX PX ttl`) and counts as held only if a **majority** answer within a time budget. Release runs a check-and-delete Lua script everywhere, so a client only ever deletes a key that still holds *its own* unique value.

```mermaid
flowchart TD
    A["acquire(resource, ttl)<br/>value = random()"] --> R1[redis1: SET NX]
    A --> R2[redis2: SET NX]
    A --> R3[redis3: SET NX]
    A --> R4[redis4: SET NX]
    A --> R5[redis5: SET NX]
    R1 -- OK --> M{"majority (3 of 5)<br/>inside time budget?"}
    R2 -- OK --> M
    R3 -- OK --> M
    R4 -. down .-> M
    R5 -. timeout .-> M
    M -- yes --> OK["Acquired<br/>validity = ttl - elapsed - drift"]
    M -- no --> REL["Release whatever was set<br/>return null (no deadlock)"]
```

### What the demo shows

```bash
npm run redis:up
npm run redlock:demo
```

Two clients race for the same lock (exactly one wins), the winner releases and re-acquires, then a lock is held with a short TTL and becomes acquirable again once the TTL lapses, even without an explicit release.

### Behaviour covered

- Two racers: exactly one acquires, the other gets a clear "not acquired".
- A crashed holder's lock auto-expires via TTL and becomes acquirable again.
- A minority of instances down: still acquirable. A majority down: not.
- You can't release a lock you don't hold (the check-and-delete is safe).

### Design

| File | Role |
|------|------|
| `src/redlock/redlock.ts` | `acquire` / `release` with the majority and validity math |
| `src/redlock/client.ts` | Per-instance Redis clients and the unlock script |

---

## Tests

```bash
npm test
```

| Suite | Files | Notes |
|-------|-------|-------|
| Raft unit tests | `tests/raft-node.test.ts`, `tests/raft-log.test.ts` | Fake-timer driven, no networking: election timeouts, vote rules, term handling, log conflict resolution, replication |
| Redlock integration | `tests/redlock.test.ts` | Runs against the real Redis instances; skips itself if all five aren't up |
| Real-process Raft cluster | `tests/raft-cluster.test.ts` | Spins up an actual TCP cluster. Opt-in because it's slower |

```bash
RAFT_INTEGRATION=1 npm test
```

## Project layout

```
src/
  raft/       node state machine, TCP RPC, log, cluster manager
  redlock/    multi-instance acquire/release + client setup
  cli.ts      the two demos
tests/        unit + integration
docker-compose.yml   five Redis instances (ports 6390-6394)
setup.md             prerequisites, ports, troubleshooting
```

## Limitations and non-goals

**Raft-lite** is intentionally small. It has no log compaction, no snapshots, and no cluster membership changes, and the log lives in memory.

**Redlock** is a well-known and debated algorithm. Its safety relies on bounded clock drift and process pauses, so for correctness-critical work a lock should be paired with a fencing token. Here it is implemented to understand the algorithm, not to endorse it as the right tool for every job.

## Further reading

- [In Search of an Understandable Consensus Algorithm (the Raft paper)](https://raft.github.io/raft.pdf) and the [Raft visualization](https://raft.github.io/)
- [Distributed Locks with Redis (Redlock spec)](https://redis.io/docs/manual/patterns/distributed-locks/)
- Martin Kleppmann, *How to do distributed locking*, and Salvatore Sanfilippo's reply: the classic critique and rebuttal of Redlock

## Stack

TypeScript on Node.js. Raft RPC uses the built-in `net` module; Redlock uses `ioredis`; tests run on Vitest.