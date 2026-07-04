import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { RaftNode } from "../src/raft/node.js";
import type {
  AppendEntriesArgs,
  AppendEntriesReply,
  RequestVoteArgs,
  RequestVoteReply,
  Transport,
} from "../src/raft/types.js";

class FakeTransport implements Transport {
  voteResponder: (peer: string, args: RequestVoteArgs) => RequestVoteReply = (_p, args) => ({
    term: args.term,
    voteGranted: true,
  });
  appendResponder: (peer: string, args: AppendEntriesArgs) => AppendEntriesReply = (_p, args) => ({
    term: args.term,
    success: true,
  });
  voteCalls: Array<{ peer: string; args: RequestVoteArgs }> = [];
  appendCalls: Array<{ peer: string; args: AppendEntriesArgs }> = [];

  async sendRequestVote(peer: string, args: RequestVoteArgs): Promise<RequestVoteReply> {
    this.voteCalls.push({ peer, args });
    return this.voteResponder(peer, args);
  }
  async sendAppendEntries(peer: string, args: AppendEntriesArgs): Promise<AppendEntriesReply> {
    this.appendCalls.push({ peer, args });
    return this.appendResponder(peer, args);
  }
}

function makeNode(transport: Transport, overrides = {}) {
  return new RaftNode({
    id: "n1",
    peers: ["n2", "n3"],
    transport,
    electionTimeoutMin: 150,
    electionTimeoutMax: 150,
    heartbeatInterval: 50,
    random: () => 0,
    ...overrides,
  });
}

describe("RequestVote handling", () => {
  it("grants a vote to a candidate with an up-to-date log", () => {
    const node = makeNode(new FakeTransport());
    const reply = node.handleRequestVote({
      term: 1,
      candidateId: "n2",
      lastLogIndex: 0,
      lastLogTerm: 0,
    });
    expect(reply.voteGranted).toBe(true);
    expect(node.votedFor).toBe("n2");
  });

  it("grants at most one vote per term", () => {
    const node = makeNode(new FakeTransport());
    node.handleRequestVote({ term: 1, candidateId: "n2", lastLogIndex: 0, lastLogTerm: 0 });
    const second = node.handleRequestVote({
      term: 1,
      candidateId: "n3",
      lastLogIndex: 0,
      lastLogTerm: 0,
    });
    expect(second.voteGranted).toBe(false);
  });

  it("rejects a candidate whose log is behind", () => {
    const node = makeNode(new FakeTransport());
    node.handleAppendEntries({
      term: 1,
      leaderId: "n2",
      prevLogIndex: 0,
      prevLogTerm: 0,
      entries: [{ term: 1, command: "a" }],
      leaderCommit: 0,
    });
    const reply = node.handleRequestVote({
      term: 2,
      candidateId: "n3",
      lastLogIndex: 0,
      lastLogTerm: 0,
    });
    expect(reply.voteGranted).toBe(false);
  });

  it("rejects a candidate from an older term", () => {
    const node = makeNode(new FakeTransport());
    node.handleAppendEntries({
      term: 5,
      leaderId: "n2",
      prevLogIndex: 0,
      prevLogTerm: 0,
      entries: [],
      leaderCommit: 0,
    });
    const reply = node.handleRequestVote({
      term: 3,
      candidateId: "n3",
      lastLogIndex: 0,
      lastLogTerm: 0,
    });
    expect(reply.voteGranted).toBe(false);
    expect(reply.term).toBe(5);
  });
});

describe("AppendEntries handling", () => {
  it("rejects entries from a stale leader", () => {
    const node = makeNode(new FakeTransport());
    node.handleRequestVote({ term: 3, candidateId: "n2", lastLogIndex: 0, lastLogTerm: 0 });
    const reply = node.handleAppendEntries({
      term: 2,
      leaderId: "n3",
      prevLogIndex: 0,
      prevLogTerm: 0,
      entries: [],
      leaderCommit: 0,
    });
    expect(reply.success).toBe(false);
  });

  it("fails the consistency check when prevLogTerm does not match", () => {
    const node = makeNode(new FakeTransport());
    const reply = node.handleAppendEntries({
      term: 1,
      leaderId: "n2",
      prevLogIndex: 3,
      prevLogTerm: 1,
      entries: [],
      leaderCommit: 0,
    });
    expect(reply.success).toBe(false);
  });

  it("appends entries and advances commit index up to the leader commit", () => {
    const node = makeNode(new FakeTransport());
    const reply = node.handleAppendEntries({
      term: 1,
      leaderId: "n2",
      prevLogIndex: 0,
      prevLogTerm: 0,
      entries: [
        { term: 1, command: "a" },
        { term: 1, command: "b" },
      ],
      leaderCommit: 2,
    });
    expect(reply.success).toBe(true);
    expect(node.commitIndex).toBe(2);
    expect(node.rlog.length).toBe(2);
  });

  it("overwrites conflicting entries from a new leader", () => {
    const node = makeNode(new FakeTransport());
    node.handleAppendEntries({
      term: 1,
      leaderId: "n2",
      prevLogIndex: 0,
      prevLogTerm: 0,
      entries: [
        { term: 1, command: "a" },
        { term: 1, command: "old" },
      ],
      leaderCommit: 0,
    });
    node.handleAppendEntries({
      term: 2,
      leaderId: "n3",
      prevLogIndex: 1,
      prevLogTerm: 1,
      entries: [{ term: 2, command: "new" }],
      leaderCommit: 0,
    });
    expect(node.rlog.entryAt(2)?.command).toBe("new");
    expect(node.rlog.length).toBe(2);
  });
});

describe("elections", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it("becomes candidate and bumps the term on election timeout", async () => {
    const transport = new FakeTransport();
    transport.voteResponder = (_p, args) => ({ term: args.term, voteGranted: false });
    const node = makeNode(transport);
    node.start();
    await vi.advanceTimersByTimeAsync(160);
    expect(node.currentRole).toBe("candidate");
    expect(node.currentTerm).toBe(1);
    node.stop();
  });

  it("becomes leader once a majority grants votes", async () => {
    const transport = new FakeTransport();
    const node = makeNode(transport);
    node.start();
    await vi.advanceTimersByTimeAsync(160);
    expect(node.currentRole).toBe("leader");
    expect(node.currentTerm).toBe(1);
    node.stop();
  });

  it("steps down when a vote reply carries a higher term", async () => {
    const transport = new FakeTransport();
    transport.voteResponder = (_p, args) => ({ term: args.term + 5, voteGranted: false });
    const node = makeNode(transport);
    node.start();
    await vi.advanceTimersByTimeAsync(160);
    expect(node.currentRole).toBe("follower");
    expect(node.currentTerm).toBe(6);
    node.stop();
  });
});

describe("log replication as leader", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it("commits and applies an entry once a majority acks it", async () => {
    const transport = new FakeTransport();
    const applied: string[] = [];
    const node = makeNode(transport, {
      onApply: (entry: { command: string }) => applied.push(entry.command),
    });
    node.start();
    await vi.advanceTimersByTimeAsync(160);
    expect(node.currentRole).toBe("leader");

    const index = node.submit("set x=1");
    expect(index).toBe(1);
    await vi.advanceTimersByTimeAsync(60);

    expect(node.commitIndex).toBe(1);
    expect(applied).toEqual(["set x=1"]);
    node.stop();
  });

  it("does not commit when followers reject replication", async () => {
    const transport = new FakeTransport();
    const node = makeNode(transport);
    node.start();
    await vi.advanceTimersByTimeAsync(160);
    transport.appendResponder = (_p, args) => ({ term: args.term, success: false });

    node.submit("set x=1");
    await vi.advanceTimersByTimeAsync(120);
    expect(node.commitIndex).toBe(0);
    node.stop();
  });
});
