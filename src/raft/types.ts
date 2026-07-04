export type Role = "follower" | "candidate" | "leader";

export interface LogEntry {
  term: number;
  command: string;
}

export interface RequestVoteArgs {
  term: number;
  candidateId: string;
  lastLogIndex: number;
  lastLogTerm: number;
}

export interface RequestVoteReply {
  term: number;
  voteGranted: boolean;
}

export interface AppendEntriesArgs {
  term: number;
  leaderId: string;
  prevLogIndex: number;
  prevLogTerm: number;
  entries: LogEntry[];
  leaderCommit: number;
}

export interface AppendEntriesReply {
  term: number;
  success: boolean;
}

export interface NodeStatus {
  id: string;
  role: Role;
  term: number;
  votedFor: string | null;
  commitIndex: number;
  lastApplied: number;
  logLength: number;
  log: LogEntry[];
}

// The node talks to its peers only through this. In tests we hand it a fake
// transport; in the real cluster it's TCP.
export interface Transport {
  sendRequestVote(peerId: string, args: RequestVoteArgs): Promise<RequestVoteReply>;
  sendAppendEntries(peerId: string, args: AppendEntriesArgs): Promise<AppendEntriesReply>;
}
