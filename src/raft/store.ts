import { DatabaseSync, type StatementSync } from 'node:sqlite';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import type { Config } from '../options.js';

export interface Entry {
  idx: number;
  term: number;
  command: string;
  end: string | null;
  data?: string;
}

export interface Snapshot {
  idx: number;
  term: number;
  state: string;
}

export interface Machine {
  restore(snapshot: string | null): void;
  apply(command: string): void;
  checkpoint(log: Log): { idx: number; state: string } | undefined;
}

export class Store {
  private db: DatabaseSync;
  private statements = new Map<string, StatementSync>();

  constructor(cfg: Config) {
    const dir = cfg.dataDirectory;
    if (dir !== ':memory:') mkdirSync(dir, { recursive: true });
    this.db = new DatabaseSync(dir === ':memory:' ? dir : join(dir, 'broker.sqlite'));
    try {
      // Exclusive locking keeps a second process from voting as this same replica.
      this.db.exec(`PRAGMA locking_mode=EXCLUSIVE;
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=FULL;
        CREATE TABLE IF NOT EXISTS identity(id TEXT, membership TEXT);
        CREATE TABLE IF NOT EXISTS groups(
          gid TEXT PRIMARY KEY, term INTEGER DEFAULT 0, vote INTEGER, committed INTEGER DEFAULT 0,
          base INTEGER DEFAULT 0, base_term INTEGER DEFAULT 0, snapshot TEXT
        ) STRICT;
        CREATE TABLE IF NOT EXISTS entries(
          gid TEXT, idx INTEGER, term INTEGER, command TEXT, high INTEGER, data BLOB,
          PRIMARY KEY(gid,idx)
        ) STRICT, WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS by_offset ON entries(gid,high) WHERE high IS NOT NULL;`);
      const membership = JSON.stringify([cfg.nodeId, cfg.fixed ? cfg.members : []]);
      const row = this.sql('SELECT id,membership FROM identity').get();
      if (!row) this.sql('INSERT INTO identity VALUES(?,?)').run(cfg.clusterId, membership);
      else {
        if (row.membership !== membership || (cfg.explicitId && cfg.clusterId !== row.id))
          throw new Error('Data directory belongs to a different cluster or node');
        cfg.clusterId = String(row.id);
      }
    } catch (e) {
      this.db.close();
      throw e;
    }
  }

  sql(query: string) {
    let stmt = this.statements.get(query);
    if (!stmt) {
      stmt = this.db.prepare(query);
      this.statements.set(query, stmt);
    }
    return stmt;
  }

  transaction(fn: () => void) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      fn();
      this.db.exec('COMMIT');
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
  }

  drop(gid: string) {
    this.transaction(() => {
      this.sql('DELETE FROM entries WHERE gid=?').run(gid);
      this.sql('DELETE FROM groups WHERE gid=?').run(gid);
    });
  }

  close() {
    this.db.close();
  }
}

export class Log {
  term: number;
  votedFor: number | null;
  committed: number;
  last: number;
  base: number;
  private baseTerm: number;

  constructor(
    readonly store: Store,
    readonly gid: string,
    private machine: Machine,
  ) {
    store.sql('INSERT OR IGNORE INTO groups(gid) VALUES(?)').run(gid);
    const row = store.sql('SELECT * FROM groups WHERE gid=?').get(gid)!;
    this.term = Number(row.term);
    this.votedFor = row.vote as number | null;
    this.committed = Number(row.committed);
    this.base = Number(row.base);
    this.baseTerm = Number(row.base_term);
    this.last = Number(
      store.sql('SELECT max(idx) AS i FROM entries WHERE gid=?').get(gid)!.i ?? this.base,
    );
    if (this.committed < this.base || this.committed > this.last)
      throw new Error('Invalid committed index in ' + gid);
    machine.restore(row.snapshot as string | null);
    this.replay(this.base, this.committed, machine);
  }

  replay(after: number, through: number, target: Pick<Machine, 'apply'>) {
    let expected = after;
    for (const row of this.store
      .sql('SELECT idx,command FROM entries WHERE gid=? AND idx>? AND idx<=? ORDER BY idx')
      .iterate(this.gid, after, through)) {
      if (row.idx !== ++expected) throw new Error('Missing Raft entry in ' + this.gid);
      if (row.command) target.apply(String(row.command));
    }
    if (expected !== through) throw new Error('Truncated Raft log in ' + this.gid);
  }

  vote(term: number, node: number | null) {
    this.store.sql('UPDATE groups SET term=?,vote=? WHERE gid=?').run(term, node, this.gid);
    this.term = term;
    this.votedFor = node;
  }

  termAt(idx: number): number {
    if (idx === this.base) return this.baseTerm;
    return Number(
      this.store.sql('SELECT term FROM entries WHERE gid=? AND idx=?').get(this.gid, idx)?.term ?? -1,
    );
  }

  entries(from: number) {
    const result: Entry[] = [];
    let bytes = 0;
    for (const row of this.store
      .sql(
        'SELECT idx,term,command,CAST(high AS TEXT) AS high,data FROM entries WHERE gid=? AND idx>=? ORDER BY idx LIMIT 64',
      )
      .iterate(this.gid, from)) {
      const entry: Entry = {
        idx: Number(row.idx),
        term: Number(row.term),
        command: String(row.command),
        end: row.high as string | null,
      };
      if (row.data) entry.data = Buffer.from(row.data as Uint8Array).toString('base64');
      bytes += entry.command.length + (entry.data?.length ?? 0);
      if (bytes > 1024 * 1024 && result.length > 0) break;
      result.push(entry);
    }
    return result;
  }

  appendLocal(command: string, end: string | null, data: Uint8Array | undefined, single: boolean) {
    const idx = this.last + 1;
    const insert = () =>
      this.store
        .sql('INSERT INTO entries VALUES(?,?,?,?,?,?)')
        .run(this.gid, idx, this.term, command, end === null ? null : BigInt(end), data ?? null);
    if (single) {
      // The local disk is the entire quorum. Sync the entry and commit index together.
      this.store.transaction(() => {
        insert();
        this.store.sql('UPDATE groups SET committed=? WHERE gid=?').run(idx, this.gid);
      });
    } else insert();
    this.last = idx;
    if (single) this.applyThrough(idx);
    return idx;
  }

  append(entries: Entry[]) {
    const first = entries.findIndex((e) => this.termAt(e.idx) !== e.term);
    if (first === -1) return;
    const start = entries[first]!.idx;
    if (start <= this.committed || start > this.last + 1) throw new Error('Invalid Raft suffix');
    this.store.transaction(() => {
      if (start <= this.last)
        this.store.sql('DELETE FROM entries WHERE gid=? AND idx>=?').run(this.gid, start);
      for (let i = first; i < entries.length; i++) {
        const e = entries[i]!;
        if (e.idx !== start + i - first) throw new Error('Noncontiguous Raft append');
        this.store
          .sql('INSERT INTO entries VALUES(?,?,?,?,?,?)')
          .run(
            this.gid,
            e.idx,
            e.term,
            e.command,
            e.end === null ? null : BigInt(e.end),
            e.data ? Buffer.from(e.data, 'base64') : null,
          );
      }
    });
    this.last = entries.at(-1)!.idx;
  }

  commit(idx: number) {
    if (idx <= this.committed) return;
    if (idx > this.last) throw new Error('Commit exceeds Raft log');
    this.store.sql('UPDATE groups SET committed=? WHERE gid=?').run(idx, this.gid);
    this.applyThrough(idx);
  }

  private applyThrough(idx: number) {
    this.replay(this.committed, idx, this.machine);
    this.committed = idx;
    const next = this.machine.checkpoint(this);
    if (next && next.idx > this.base) this.save({ ...next, term: this.termAt(next.idx) }, false);
  }

  snapshot(): Snapshot {
    return {
      idx: this.base,
      term: this.baseTerm,
      state: String(this.store.sql('SELECT snapshot FROM groups WHERE gid=?').get(this.gid)!.snapshot),
    };
  }

  save(snapshot: Snapshot, install: boolean) {
    const { idx, term, state } = snapshot;
    if (install && idx <= this.committed) return;
    const discard = install && this.termAt(idx) !== term;
    const committed = install ? idx : this.committed;
    this.store.transaction(() => {
      this.store
        .sql('DELETE FROM entries WHERE gid=? AND idx<=?')
        .run(this.gid, discard ? this.last : idx);
      this.store
        .sql('UPDATE groups SET base=?,base_term=?,snapshot=?,committed=? WHERE gid=?')
        .run(idx, term, state, committed, this.gid);
    });
    this.base = idx;
    this.baseTerm = term;
    this.committed = committed;
    if (discard) this.last = idx;
    if (install) this.machine.restore(state);
  }
}
