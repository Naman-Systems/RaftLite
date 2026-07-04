import type { LogEntry } from "./types.js";

// Raft logs are 1-indexed. Index 0 is the empty slot before the first entry,
// so an entry at log index i lives at entries[i - 1].
export class RaftLog {
  private entries: LogEntry[] = [];

  get length(): number {
    return this.entries.length;
  }

  get lastIndex(): number {
    return this.entries.length;
  }

  get lastTerm(): number {
    return this.termAt(this.lastIndex);
  }

  termAt(index: number): number {
    if (index <= 0 || index > this.entries.length) return 0;
    return this.entries[index - 1].term;
  }

  entryAt(index: number): LogEntry | undefined {
    if (index <= 0 || index > this.entries.length) return undefined;
    return this.entries[index - 1];
  }

  // Everything with log index >= fromIndex.
  from(fromIndex: number): LogEntry[] {
    if (fromIndex < 1) fromIndex = 1;
    return this.entries.slice(fromIndex - 1);
  }

  append(entry: LogEntry): number {
    this.entries.push(entry);
    return this.lastIndex;
  }

  all(): LogEntry[] {
    return [...this.entries];
  }

  // Take entries a leader sent starting at prevLogIndex + 1, dropping anything
  // of ours that conflicts (same index, different term) and its successors.
  appendFrom(prevLogIndex: number, incoming: LogEntry[]): void {
    for (let i = 0; i < incoming.length; i++) {
      const index = prevLogIndex + 1 + i;
      const existing = this.entryAt(index);
      if (existing && existing.term !== incoming[i].term) {
        this.entries.length = index - 1;
      }
      if (index > this.entries.length) {
        this.entries.push(incoming[i]);
      }
    }
  }
}
