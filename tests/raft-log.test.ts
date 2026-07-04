import { describe, expect, it } from "vitest";
import { RaftLog } from "../src/raft/log.js";

describe("RaftLog", () => {
  it("uses 1-based indexing with 0 meaning empty", () => {
    const log = new RaftLog();
    expect(log.lastIndex).toBe(0);
    expect(log.lastTerm).toBe(0);
    log.append({ term: 1, command: "a" });
    expect(log.lastIndex).toBe(1);
    expect(log.termAt(1)).toBe(1);
    expect(log.entryAt(1)?.command).toBe("a");
  });

  it("returns entries from a given index onward", () => {
    const log = new RaftLog();
    log.append({ term: 1, command: "a" });
    log.append({ term: 1, command: "b" });
    log.append({ term: 2, command: "c" });
    expect(log.from(2).map((e) => e.command)).toEqual(["b", "c"]);
  });

  it("drops conflicting entries and their successors when appending", () => {
    const log = new RaftLog();
    log.append({ term: 1, command: "a" });
    log.append({ term: 1, command: "b" });
    log.append({ term: 1, command: "c" });
    log.appendFrom(1, [
      { term: 1, command: "b" },
      { term: 2, command: "different" },
    ]);
    expect(log.all().map((e) => e.command)).toEqual(["a", "b", "different"]);
  });

  it("is idempotent for entries it already has", () => {
    const log = new RaftLog();
    log.append({ term: 1, command: "a" });
    log.append({ term: 1, command: "b" });
    log.appendFrom(0, [{ term: 1, command: "a" }]);
    expect(log.length).toBe(2);
  });
});
