import { afterEach, describe, expect, it } from "vitest";
import { Cluster } from "../src/raft/cluster.js";

// Spins up real node processes over TCP, so it's slower and opt-in. Run it with
// RAFT_INTEGRATION=1 npm test. The default suite sticks to the fast unit tests.
const run = process.env.RAFT_INTEGRATION ? describe : describe.skip;

run("Raft cluster over real processes", () => {
  let cluster: Cluster | null = null;

  afterEach(() => {
    cluster?.stop();
    cluster = null;
  });

  it("elects a leader, replicates commands, and recovers after the leader is killed", async () => {
    cluster = new Cluster(5, 9200);
    cluster.start();

    const leader = await cluster.findLeader();
    expect(leader).not.toBeNull();

    expect(await cluster.submit("set x=1")).toBe(true);
    expect(await cluster.submit("set y=2")).toBe(true);
    await new Promise((r) => setTimeout(r, 800));

    let statuses = (await cluster.statuses()).filter((s) => s !== null);
    expect(statuses.length).toBe(5);
    for (const s of statuses) {
      expect(s!.commitIndex).toBe(2);
    }

    const killed = cluster.killLeader();
    expect(killed).not.toBeNull();

    const newLeader = await cluster.findLeader();
    expect(newLeader).not.toBeNull();
    expect(newLeader!.id).not.toBe(killed);

    expect(await cluster.submit("set z=3")).toBe(true);
    await new Promise((r) => setTimeout(r, 800));

    statuses = (await cluster.statuses()).filter((s) => s !== null && s !== undefined);
    const live = statuses.filter((s) => s !== null);
    expect(live.length).toBe(4);
    for (const s of live) {
      expect(s!.commitIndex).toBe(3);
    }
  }, 30000);
});
