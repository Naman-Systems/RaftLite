import { RaftNode } from "./node.js";
import { RpcServer, TcpTransport, type PeerAddress } from "./rpc.js";

// Config comes in as a single JSON argument so the cluster manager can spawn us
// as a child process without a bunch of fiddly flags.
interface NodeConfig {
  id: string;
  port: number;
  peers: Record<string, PeerAddress>;
}

function loadConfig(): NodeConfig {
  const raw = process.argv[2];
  if (!raw) throw new Error("run-node expects a JSON config as its first argument");
  return JSON.parse(raw) as NodeConfig;
}

async function main(): Promise<void> {
  const config = loadConfig();
  const peerMap = new Map<string, PeerAddress>(Object.entries(config.peers));
  const transport = new TcpTransport(peerMap);

  const node = new RaftNode({
    id: config.id,
    peers: Object.keys(config.peers),
    transport,
    // A little roomier than the textbook 150-300ms so process scheduling and
    // per-request TCP setup don't trip spurious elections in the demo.
    electionTimeoutMin: 300,
    electionTimeoutMax: 600,
    heartbeatInterval: 100,
    onApply: (entry, index) => {
      console.log(`[${config.id}] applied #${index}: ${entry.command} (term ${entry.term})`);
    },
    log: (msg) => console.log(`[${config.id}] ${msg}`),
  });

  const server = new RpcServer(config.port, {
    onRequestVote: (args) => node.handleRequestVote(args),
    onAppendEntries: (args) => node.handleAppendEntries(args),
    onGetStatus: () => node.status(),
    onSubmit: (command) => ({ index: node.submit(command) }),
  });

  await server.start();
  node.start();
  console.log(`[${config.id}] listening on ${config.port}`);

  const shutdown = () => {
    node.stop();
    server.stop().finally(() => process.exit(0));
  };
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
