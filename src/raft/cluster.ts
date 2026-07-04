import { spawn, type ChildProcess } from "node:child_process";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";
import { getStatus, submitCommand, type PeerAddress } from "./rpc.js";
import type { NodeStatus } from "./types.js";

const here = dirname(fileURLToPath(import.meta.url));
const RUN_NODE = resolve(here, "run-node.ts");
const TSX_BIN = resolve(here, "../../node_modules/.bin/tsx");

interface ManagedNode {
  id: string;
  addr: PeerAddress;
  proc: ChildProcess | null;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Spins up N node processes on localhost and gives the demo a way to inspect
// them, submit commands, and kill the leader.
export class Cluster {
  private nodes: ManagedNode[] = [];

  constructor(
    private readonly size: number,
    private readonly basePort = 9001,
  ) {
    for (let i = 0; i < size; i++) {
      const id = `n${i + 1}`;
      this.nodes.push({ id, addr: { host: "127.0.0.1", port: basePort + i }, proc: null });
    }
  }

  start(): void {
    for (const node of this.nodes) {
      this.spawnNode(node);
    }
  }

  private spawnNode(node: ManagedNode): void {
    const peers: Record<string, PeerAddress> = {};
    for (const other of this.nodes) {
      if (other.id !== node.id) peers[other.id] = other.addr;
    }
    const config = JSON.stringify({ id: node.id, port: node.addr.port, peers });
    // detached so each node leads its own process group — tsx forks a child
    // node process, and we need to kill the whole group, not just the wrapper.
    node.proc = spawn(TSX_BIN, [RUN_NODE, config], { stdio: "inherit", detached: true });
  }

  private killProc(proc: ChildProcess, signal: NodeJS.Signals): void {
    if (proc.pid === undefined) return;
    try {
      process.kill(-proc.pid, signal);
    } catch {
      proc.kill(signal);
    }
  }

  async statuses(): Promise<(NodeStatus | null)[]> {
    return Promise.all(
      this.nodes.map((n) => (n.proc ? getStatus(n.addr).catch(() => null) : null)),
    );
  }

  // Poll until exactly one node reports itself leader.
  async waitForLeader(timeoutMs = 8000): Promise<NodeStatus | null> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      const statuses = (await this.statuses()).filter((s): s is NodeStatus => s !== null);
      const leaders = statuses.filter((s) => s.role === "leader");
      if (leaders.length === 1) {
        this.lastKnownLeader = leaders[0].id;
        return leaders[0];
      }
      await sleep(150);
    }
    return null;
  }

  async submit(command: string): Promise<boolean> {
    const leader = await this.waitForLeader();
    if (!leader) return false;
    const node = this.nodes.find((n) => n.id === leader.id);
    if (!node) return false;
    const res = await submitCommand(node.addr, command).catch(() => ({ index: null }));
    return res.index !== null;
  }

  killLeader(): string | null {
    // Best-effort: kill whichever node we last knew to be leader.
    const leaderId = this.lastKnownLeader;
    const node = leaderId ? this.nodes.find((n) => n.id === leaderId) : null;
    if (!node || !node.proc) return null;
    this.killProc(node.proc, "SIGKILL");
    node.proc = null;
    return node.id;
  }

  private lastKnownLeader: string | null = null;

  async findLeader(): Promise<NodeStatus | null> {
    const leader = await this.waitForLeader();
    if (leader) this.lastKnownLeader = leader.id;
    return leader;
  }

  stop(): void {
    for (const node of this.nodes) {
      if (node.proc) {
        this.killProc(node.proc, "SIGKILL");
        node.proc = null;
      }
    }
  }
}
