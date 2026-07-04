import net from "node:net";
import type {
  AppendEntriesArgs,
  AppendEntriesReply,
  NodeStatus,
  RequestVoteArgs,
  RequestVoteReply,
  Transport,
} from "./types.js";

export interface PeerAddress {
  host: string;
  port: number;
}

// Every RPC is one JSON object per line. A fresh connection per call keeps the
// wire protocol trivial, which matters more than throughput for a toy cluster.
interface RpcRequest {
  kind: "RequestVote" | "AppendEntries" | "GetStatus" | "Submit";
  payload: unknown;
}

export interface RpcHandlers {
  onRequestVote(args: RequestVoteArgs): RequestVoteReply;
  onAppendEntries(args: AppendEntriesArgs): AppendEntriesReply;
  onGetStatus(): NodeStatus;
  onSubmit(command: string): { index: number | null };
}

const RPC_TIMEOUT_MS = 500;

export class RpcServer {
  private server: net.Server | null = null;

  constructor(
    private readonly port: number,
    private readonly handlers: RpcHandlers,
  ) {}

  start(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server = net.createServer((socket) => this.onConnection(socket));
      this.server.once("error", reject);
      this.server.listen(this.port, () => resolve());
    });
  }

  stop(): Promise<void> {
    return new Promise((resolve) => {
      if (!this.server) return resolve();
      this.server.close(() => resolve());
      this.server = null;
    });
  }

  private onConnection(socket: net.Socket): void {
    let buffer = "";
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      const newline = buffer.indexOf("\n");
      if (newline === -1) return;
      const line = buffer.slice(0, newline);
      buffer = "";
      let reply: unknown;
      try {
        reply = this.dispatch(JSON.parse(line) as RpcRequest);
      } catch {
        reply = { error: "bad request" };
      }
      socket.end(JSON.stringify(reply) + "\n");
    });
    socket.on("error", () => socket.destroy());
  }

  private dispatch(req: RpcRequest): unknown {
    switch (req.kind) {
      case "RequestVote":
        return this.handlers.onRequestVote(req.payload as RequestVoteArgs);
      case "AppendEntries":
        return this.handlers.onAppendEntries(req.payload as AppendEntriesArgs);
      case "GetStatus":
        return this.handlers.onGetStatus();
      case "Submit":
        return this.handlers.onSubmit((req.payload as { command: string }).command);
      default:
        return { error: "unknown kind" };
    }
  }
}

function sendRpc<T>(addr: PeerAddress, req: RpcRequest): Promise<T> {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host: addr.host, port: addr.port });
    let buffer = "";
    let settled = false;

    const done = (fn: () => void) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      fn();
    };

    socket.setTimeout(RPC_TIMEOUT_MS);
    socket.on("connect", () => socket.write(JSON.stringify(req) + "\n"));
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      const newline = buffer.indexOf("\n");
      if (newline === -1) return;
      done(() => resolve(JSON.parse(buffer.slice(0, newline)) as T));
    });
    socket.on("timeout", () => done(() => reject(new Error("rpc timeout"))));
    socket.on("error", (err) => done(() => reject(err)));
    socket.on("close", () => done(() => reject(new Error("rpc closed"))));
  });
}

// The transport a RaftNode uses to reach its peers over TCP.
export class TcpTransport implements Transport {
  constructor(private readonly peers: Map<string, PeerAddress>) {}

  sendRequestVote(peerId: string, args: RequestVoteArgs): Promise<RequestVoteReply> {
    return sendRpc(this.addr(peerId), { kind: "RequestVote", payload: args });
  }

  sendAppendEntries(peerId: string, args: AppendEntriesArgs): Promise<AppendEntriesReply> {
    return sendRpc(this.addr(peerId), { kind: "AppendEntries", payload: args });
  }

  private addr(peerId: string): PeerAddress {
    const addr = this.peers.get(peerId);
    if (!addr) throw new Error(`unknown peer ${peerId}`);
    return addr;
  }
}

// Control-plane helpers used by the cluster manager / demo.
export function getStatus(addr: PeerAddress): Promise<NodeStatus> {
  return sendRpc(addr, { kind: "GetStatus", payload: {} });
}

export function submitCommand(
  addr: PeerAddress,
  command: string,
): Promise<{ index: number | null }> {
  return sendRpc(addr, { kind: "Submit", payload: { command } });
}
