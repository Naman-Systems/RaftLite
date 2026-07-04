import { RaftLog } from "./log.js";
import type {
  AppendEntriesArgs,
  AppendEntriesReply,
  LogEntry,
  NodeStatus,
  RequestVoteArgs,
  RequestVoteReply,
  Role,
  Transport,
} from "./types.js";

export interface NodeOptions {
  id: string;
  peers: string[];
  transport: Transport;
  electionTimeoutMin?: number;
  electionTimeoutMax?: number;
  heartbeatInterval?: number;
  // Called once per entry as it becomes committed, in log order.
  onApply?: (entry: LogEntry, index: number) => void;
  // Injectable so tests can make elections deterministic.
  random?: () => number;
  log?: (msg: string) => void;
}

const DEFAULT_ELECTION_MIN = 150;
const DEFAULT_ELECTION_MAX = 300;
const DEFAULT_HEARTBEAT = 50;

export class RaftNode {
  readonly id: string;
  private readonly peers: string[];
  private readonly transport: Transport;
  private readonly electionMin: number;
  private readonly electionMax: number;
  private readonly heartbeatInterval: number;
  private readonly onApply?: (entry: LogEntry, index: number) => void;
  private readonly random: () => number;
  private readonly logFn: (msg: string) => void;

  private role: Role = "follower";
  currentTerm = 0;
  votedFor: string | null = null;
  readonly rlog = new RaftLog();
  commitIndex = 0;
  lastApplied = 0;

  private nextIndex = new Map<string, number>();
  private matchIndex = new Map<string, number>();
  private votesReceived = new Set<string>();

  private electionTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private running = false;

  constructor(opts: NodeOptions) {
    this.id = opts.id;
    this.peers = opts.peers;
    this.transport = opts.transport;
    this.electionMin = opts.electionTimeoutMin ?? DEFAULT_ELECTION_MIN;
    this.electionMax = opts.electionTimeoutMax ?? DEFAULT_ELECTION_MAX;
    this.heartbeatInterval = opts.heartbeatInterval ?? DEFAULT_HEARTBEAT;
    this.onApply = opts.onApply;
    this.random = opts.random ?? Math.random;
    this.logFn = opts.log ?? (() => {});
  }

  get currentRole(): Role {
    return this.role;
  }

  private get clusterSize(): number {
    return this.peers.length + 1;
  }

  private get majority(): number {
    return Math.floor(this.clusterSize / 2) + 1;
  }

  start(): void {
    this.running = true;
    this.resetElectionTimer();
  }

  stop(): void {
    this.running = false;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    this.electionTimer = null;
    this.heartbeatTimer = null;
  }

  status(): NodeStatus {
    return {
      id: this.id,
      role: this.role,
      term: this.currentTerm,
      votedFor: this.votedFor,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      logLength: this.rlog.length,
      log: this.rlog.all(),
    };
  }

  // --- timers -------------------------------------------------------------

  private randomElectionTimeout(): number {
    return this.electionMin + Math.floor(this.random() * (this.electionMax - this.electionMin));
  }

  private resetElectionTimer(): void {
    if (!this.running) return;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    this.electionTimer = setTimeout(() => this.startElection(), this.randomElectionTimeout());
  }

  private stopElectionTimer(): void {
    if (this.electionTimer) clearTimeout(this.electionTimer);
    this.electionTimer = null;
  }

  // --- state transitions --------------------------------------------------

  private becomeFollower(term: number): void {
    if (term > this.currentTerm) {
      this.currentTerm = term;
      this.votedFor = null;
    }
    if (this.role !== "follower") {
      this.logFn(`${this.id} -> follower (term ${this.currentTerm})`);
    }
    this.role = "follower";
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    this.resetElectionTimer();
  }

  private becomeLeader(): void {
    this.role = "leader";
    this.logFn(`${this.id} -> leader (term ${this.currentTerm})`);
    // A leader keeps order through heartbeats, not elections — stop the timer
    // so it doesn't time out and start a pointless new election every term.
    this.stopElectionTimer();
    for (const peer of this.peers) {
      this.nextIndex.set(peer, this.rlog.lastIndex + 1);
      this.matchIndex.set(peer, 0);
    }
    this.replicateToAll();
    this.heartbeatTimer = setInterval(() => this.replicateToAll(), this.heartbeatInterval);
  }

  private startElection(): void {
    if (!this.running) return;
    this.role = "candidate";
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.votesReceived = new Set([this.id]);
    this.logFn(`${this.id} starts election for term ${this.currentTerm}`);
    this.resetElectionTimer();

    const args: RequestVoteArgs = {
      term: this.currentTerm,
      candidateId: this.id,
      lastLogIndex: this.rlog.lastIndex,
      lastLogTerm: this.rlog.lastTerm,
    };
    const termOfElection = this.currentTerm;

    for (const peer of this.peers) {
      this.transport
        .sendRequestVote(peer, args)
        .then((reply) => this.handleVoteReply(peer, termOfElection, reply))
        .catch(() => {});
    }
  }

  private handleVoteReply(peer: string, termOfElection: number, reply: RequestVoteReply): void {
    if (reply.term > this.currentTerm) {
      this.becomeFollower(reply.term);
      return;
    }
    if (this.role !== "candidate" || this.currentTerm !== termOfElection) return;
    if (!reply.voteGranted) return;

    this.votesReceived.add(peer);
    if (this.votesReceived.size >= this.majority) {
      this.becomeLeader();
    }
  }

  // --- replication --------------------------------------------------------

  private replicateToAll(): void {
    if (this.role !== "leader") return;
    for (const peer of this.peers) {
      this.replicateTo(peer);
    }
  }

  private replicateTo(peer: string): void {
    const nextIdx = this.nextIndex.get(peer) ?? this.rlog.lastIndex + 1;
    const prevLogIndex = nextIdx - 1;
    const args: AppendEntriesArgs = {
      term: this.currentTerm,
      leaderId: this.id,
      prevLogIndex,
      prevLogTerm: this.rlog.termAt(prevLogIndex),
      entries: this.rlog.from(nextIdx),
      leaderCommit: this.commitIndex,
    };
    const termAtSend = this.currentTerm;

    this.transport
      .sendAppendEntries(peer, args)
      .then((reply) => this.handleAppendReply(peer, termAtSend, args, reply))
      .catch(() => {});
  }

  private handleAppendReply(
    peer: string,
    termAtSend: number,
    args: AppendEntriesArgs,
    reply: AppendEntriesReply,
  ): void {
    if (reply.term > this.currentTerm) {
      this.becomeFollower(reply.term);
      return;
    }
    if (this.role !== "leader" || this.currentTerm !== termAtSend) return;

    if (reply.success) {
      const newMatch = args.prevLogIndex + args.entries.length;
      this.matchIndex.set(peer, newMatch);
      this.nextIndex.set(peer, newMatch + 1);
      this.advanceCommit();
    } else {
      // Log mismatch: walk nextIndex back one and let the next heartbeat retry
      // with an earlier prevLogIndex. Retrying inline would busy-loop.
      const next = Math.max(1, (this.nextIndex.get(peer) ?? 1) - 1);
      this.nextIndex.set(peer, next);
    }
  }

  // A leader may only commit an entry from its own term (Raft §5.4.2). Find the
  // highest index replicated on a majority and commit up to it.
  private advanceCommit(): void {
    for (let n = this.rlog.lastIndex; n > this.commitIndex; n--) {
      if (this.rlog.termAt(n) !== this.currentTerm) continue;
      let count = 1;
      for (const peer of this.peers) {
        if ((this.matchIndex.get(peer) ?? 0) >= n) count++;
      }
      if (count >= this.majority) {
        this.commitIndex = n;
        this.applyCommitted();
        break;
      }
    }
  }

  private applyCommitted(): void {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.rlog.entryAt(this.lastApplied);
      if (entry && this.onApply) this.onApply(entry, this.lastApplied);
    }
  }

  // --- client entrypoint --------------------------------------------------

  // Returns the log index the command landed at, or null if we're not leader.
  submit(command: string): number | null {
    if (this.role !== "leader") return null;
    const index = this.rlog.append({ term: this.currentTerm, command });
    this.matchIndex.set(this.id, index);
    this.replicateToAll();
    return index;
  }

  // --- RPC handlers -------------------------------------------------------

  handleRequestVote(args: RequestVoteArgs): RequestVoteReply {
    if (args.term > this.currentTerm) {
      this.becomeFollower(args.term);
    }
    if (args.term < this.currentTerm) {
      return { term: this.currentTerm, voteGranted: false };
    }

    const alreadyVoted = this.votedFor !== null && this.votedFor !== args.candidateId;
    const logOk =
      args.lastLogTerm > this.rlog.lastTerm ||
      (args.lastLogTerm === this.rlog.lastTerm && args.lastLogIndex >= this.rlog.lastIndex);

    if (!alreadyVoted && logOk) {
      this.votedFor = args.candidateId;
      this.resetElectionTimer();
      return { term: this.currentTerm, voteGranted: true };
    }
    return { term: this.currentTerm, voteGranted: false };
  }

  handleAppendEntries(args: AppendEntriesArgs): AppendEntriesReply {
    if (args.term < this.currentTerm) {
      return { term: this.currentTerm, success: false };
    }

    // Valid leader for this term (or a newer one): step down and reset timer.
    this.becomeFollower(args.term);

    if (args.prevLogIndex > 0) {
      if (this.rlog.termAt(args.prevLogIndex) !== args.prevLogTerm) {
        return { term: this.currentTerm, success: false };
      }
    }

    this.rlog.appendFrom(args.prevLogIndex, args.entries);

    if (args.leaderCommit > this.commitIndex) {
      const lastNew = args.prevLogIndex + args.entries.length;
      this.commitIndex = Math.min(args.leaderCommit, lastNew);
      this.applyCommitted();
    }

    return { term: this.currentTerm, success: true };
  }
}
