import { Cluster } from "./raft/cluster.js";
import { Redlock } from "./redlock/redlock.js";
import { closeClients, createClients } from "./redlock/client.js";

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function raftDemo(): Promise<void> {
  console.log("=== Raft demo: 5-node cluster ===\n");
  const cluster = new Cluster(5);
  cluster.start();

  try {
    console.log("waiting for a leader to be elected...");
    let leader = await cluster.findLeader();
    if (!leader) {
      console.log("no leader elected in time, giving up");
      return;
    }
    console.log(`\n>>> ${leader.id} is leader for term ${leader.term}\n`);

    console.log("submitting three commands to the leader...");
    await cluster.submit("set x=1");
    await cluster.submit("set y=2");
    await cluster.submit("set z=3");
    await sleep(800);
    await printStatuses(cluster);

    const killed = cluster.killLeader();
    console.log(`\n>>> killed the leader (${killed}); a new one should take over\n`);

    leader = await cluster.findLeader();
    if (!leader) {
      console.log("no new leader elected in time");
      return;
    }
    console.log(`\n>>> ${leader.id} is the new leader for term ${leader.term}\n`);

    console.log("submitting two more commands...");
    await cluster.submit("set a=10");
    await cluster.submit("set b=20");
    await sleep(800);
    await printStatuses(cluster);
  } finally {
    console.log("\nshutting the cluster down");
    cluster.stop();
  }
}

async function printStatuses(cluster: Cluster): Promise<void> {
  const statuses = await cluster.statuses();
  console.log("\n  node   role       term  commit  log");
  for (const s of statuses) {
    if (!s) {
      console.log("  (down)");
      continue;
    }
    console.log(
      `  ${s.id.padEnd(6)} ${s.role.padEnd(10)} ${String(s.term).padEnd(5)} ` +
        `${String(s.commitIndex).padEnd(7)} [${s.log.map((e) => e.command).join(", ")}]`,
    );
  }
}

async function redlockDemo(): Promise<void> {
  console.log("=== Redlock demo: 5 Redis instances ===\n");
  const clientsA = createClients();
  const clientsB = createClients();
  const lockA = new Redlock(clientsA);
  const lockB = new Redlock(clientsB);
  const resource = "demo-resource";

  try {
    console.log("two clients race for the same lock...");
    const [a, b] = await Promise.all([lockA.acquire(resource, 5000), lockB.acquire(resource, 5000)]);
    console.log(`  client A: ${a ? "acquired" : "not acquired"}`);
    console.log(`  client B: ${b ? "acquired" : "not acquired"}`);

    const winner = a ? lockA : lockB;
    const held = a ?? b;
    if (held) {
      console.log("\nreleasing the held lock explicitly...");
      await winner.release(held);
      const again = await lockA.acquire(resource, 2000);
      console.log(`  re-acquire after release: ${again ? "acquired" : "not acquired"}`);
      if (again) await lockA.release(again);
    }

    console.log("\nholding a lock with a 1s TTL, then waiting for it to expire...");
    const shortLock = await lockA.acquire(resource, 1000);
    console.log(`  acquired with short TTL: ${shortLock ? "yes" : "no"}`);
    const blocked = await lockB.acquire(resource, 1000);
    console.log(`  someone else while held: ${blocked ? "acquired" : "not acquired"}`);
    await sleep(1200);
    const afterExpiry = await lockB.acquire(resource, 1000);
    console.log(`  after TTL expiry: ${afterExpiry ? "acquired" : "not acquired"}`);
    if (afterExpiry) await lockB.release(afterExpiry);
  } finally {
    await closeClients(clientsA);
    await closeClients(clientsB);
  }
}

async function main(): Promise<void> {
  const command = process.argv[2];
  if (command === "raft-demo") {
    await raftDemo();
  } else if (command === "redlock-demo") {
    await redlockDemo();
  } else {
    console.log("usage: cli.ts <raft-demo|redlock-demo>");
    process.exit(1);
  }
}

main().then(
  () => process.exit(0),
  (err) => {
    console.error(err);
    process.exit(1);
  },
);
