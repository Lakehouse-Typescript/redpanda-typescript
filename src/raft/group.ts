import { performance } from 'node:perf_hooks';
import { leadershipLost, fail } from '../errors.js';
import * as codes from 'kafka-platform/protocol/error-codes';
import type { Log, Entry, Snapshot } from './store.js';

export type Rpc = { term: number } & (
  | { kind: 'pre' | 'vote'; last: number; lastTerm: number }
  | { kind: 'append'; previous: number; previousTerm: number; entries: Entry[]; committed: number }
  | { kind: 'install'; snapshot: Snapshot }
  | { kind: 'timeoutNow' }
  | { kind: 'contact' }
);
export interface Reply {
  term: number;
  ok: boolean;
  next?: number;
}
interface Peer {
  id: number;
  next: number;
  match: number;
  seen: number;
  busy: boolean;
  checking?: boolean;
  round: number;
}
interface Waiter {
  index: number;
  round: number;
  deadline: number;
  resolve(): void;
  reject(e: Error): void;
}
export interface RaftHost {
  id: number;
  send(to: number, gid: string, rpc: Rpc, progress?: () => boolean): Promise<Reply | undefined>;
  changed(): void;
  fatal(e: unknown): void;
}

const now = () => performance.now();
const quorumMs = 900;
const heartbeatMs = 100;

export class Group {
  private role: 'leader' | 'follower' | 'candidate' = 'follower';
  private leaderId = -1;
  private election = 0;
  private lastContact = -Infinity;
  private lastBroadcast = 0;
  private campaign = 0;
  private barrier = 0;
  private round = 0;
  private stopped = false;
  private transferring = false;
  private peers: Peer[] = [];
  private waiters = new Set<Waiter>();
  private queue = Promise.resolve();
  private readonly quorum: number;
  private readonly others: number[];

  constructor(
    private host: RaftHost,
    readonly log: Log,
    readonly voters: number[],
  ) {
    this.others = voters.filter((id) => id !== host.id);
    this.quorum = Math.floor(voters.length / 2) + 1;
    this.reset(true);
  }

  get gid() {
    return this.log.gid;
  }
  get term() {
    return this.log.term;
  }
  get leader() {
    return this.stopped || (this.role === 'leader' && !this.ready) ? -1 : this.leaderId;
  }
  get ready() {
    return (
      !this.stopped && this.role === 'leader' && this.log.committed >= this.barrier && !this.transferring
    );
  }
  get status() {
    return {
      role: this.role,
      leader: this.leader,
      term: this.term,
      commitIndex: this.log.committed,
      lastIndex: this.log.last,
      baseIndex: this.log.base,
      inSync: this.ready
        ? [
            this.host.id,
            ...this.peers
              .filter((p) => p.match >= this.log.committed && now() - p.seen < quorumMs)
              .map((p) => p.id),
          ]
        : [],
    };
  }

  start() {
    if (this.quorum === 1) this.elect(false);
  }

  private reset(initial = false) {
    const preferred = this.voters[0] === this.host.id;
    this.election = now() + (initial && preferred ? 160 : 1000) + Math.random() * (initial ? 190 : 500);
  }

  tick() {
    if (this.stopped) return;
    const time = now();
    if (this.role !== 'leader') {
      if (time >= this.election) this.elect(true);
      return;
    }
    const contacts = 1 + this.peers.filter((p) => time - p.seen < quorumMs).length;
    if (
      (time - this.lastContact >= quorumMs && contacts < this.quorum) ||
      [...this.waiters].some((w) => time > w.deadline)
    ) {
      this.follow(this.term);
    } else if (time - this.lastBroadcast >= heartbeatMs) this.broadcast();
  }

  stop() {
    this.stopped = true;
    this.follow(this.term);
  }

  private follow(term: number, leader = -1) {
    if (term > this.term) this.log.vote(term, null);
    this.campaign++;
    this.role = 'follower';
    this.leaderId = leader;
    this.transferring = false;
    this.peers = [];
    this.reset();
    for (const w of this.waiters) w.reject(leadershipLost());
    this.waiters.clear();
    this.host.changed();
  }

  receive(from: number, r: Rpc): Reply {
    const reply = (ok: boolean): Reply => ({ ok, term: this.term });
    if (this.stopped || !this.others.includes(from)) return reply(false);
    if (r.kind !== 'pre' && r.term > this.term) this.follow(r.term);
    if (r.term < this.term) return reply(false);
    switch (r.kind) {
      case 'pre':
      case 'vote': {
        const lastTerm = this.log.termAt(this.log.last);
        if (r.lastTerm < lastTerm || (r.lastTerm === lastTerm && r.last < this.log.last))
          return reply(false);
        if (r.kind === 'pre')
          return reply(
            r.term > this.term && this.role !== 'leader' && now() - this.lastContact >= quorumMs,
          );
        if (this.log.votedFor !== null && this.log.votedFor !== from) return reply(false);
        this.log.vote(r.term, from);
        this.reset();
        return reply(true);
      }
      case 'timeoutNow':
        if (this.leaderId !== from) return reply(false);
        this.elect(false);
        return reply(true);
      case 'contact':
      case 'install':
      case 'append': {
        if (this.role !== 'follower' || this.leaderId !== from) this.follow(r.term, from);
        this.lastContact = now();
        this.reset();
        if (r.kind === 'contact') return reply(true);
        if (r.kind === 'install') {
          this.log.save(r.snapshot, true);
          this.host.changed();
          return reply(true);
        }
        if (
          r.previous < this.log.base ||
          r.previous > this.log.last ||
          this.log.termAt(r.previous) !== r.previousTerm
        ) {
          return {
            ...reply(false),
            next:
              r.previous < this.log.base ? this.log.base + 1 : Math.min(this.log.last + 1, r.previous),
          };
        }
        if (r.entries.length) this.log.append(r.entries);
        // A delayed heartbeat only proves the prefix it actually matched.
        this.commit(Math.min(r.committed, r.previous + r.entries.length));
        return reply(true);
      }
    }
  }

  private elect(pre: boolean) {
    const term = this.term + 1;
    const ticket = ++this.campaign;
    this.reset();
    this.leaderId = -1;
    if (!pre) {
      this.role = 'candidate';
      this.log.vote(term, this.host.id);
    }
    let votes = 1;
    if (votes >= this.quorum) return this.win();
    const rpc: Rpc = {
      term,
      kind: pre ? 'pre' : 'vote',
      last: this.log.last,
      lastTerm: this.log.termAt(this.log.last),
    };
    for (const peer of this.others) {
      this.host
        .send(peer, this.gid, rpc)
        .then((reply) => {
          if (!reply || this.stopped || this.campaign !== ticket) return;
          if (reply.term > this.term) return this.follow(reply.term);
          if (reply.ok && ++votes >= this.quorum) {
            if (pre) this.elect(false);
            else this.win();
          }
        })
        .catch((e) => this.host.fatal(e));
    }
  }

  private win() {
    this.campaign++;
    this.role = 'leader';
    this.leaderId = this.host.id;
    this.lastContact = now();
    this.barrier = this.log.last + 1;
    this.peers = this.others.map((id) => ({
      id,
      next: this.barrier,
      match: 0,
      round: 0,
      seen: -Infinity,
      busy: false,
    }));
    // Committing an entry in this term also commits any surviving prior-term suffix.
    this.append('', null);
  }

  private append(command: string, end: string | null, bytes?: Uint8Array) {
    const idx = this.log.appendLocal(command, end, bytes, this.quorum === 1);
    if (this.quorum === 1) this.host.changed();
    else this.broadcast();
    return idx;
  }

  private commit(index: number) {
    if (index <= this.log.committed) return;
    this.log.commit(index);
    this.host.changed();
  }

  private broadcast() {
    this.lastBroadcast = now();
    for (const peer of this.peers) this.replicate(peer);
  }

  private replicate(p: Peer) {
    if (this.stopped || this.role !== 'leader') return;
    const term = this.term;
    if (p.busy) {
      // Keep elections independent of bulk transfers. Contact never advances match or read rounds.
      if (!p.checking) {
        p.checking = true;
        this.host
          .send(p.id, this.gid, { kind: 'contact', term })
          .then((reply) => {
            p.checking = false;
            if (!reply || this.term !== term || this.role !== 'leader') return;
            if (reply.term > term) this.follow(reply.term);
            else if (reply.ok) p.seen = now();
          })
          .catch((e) => this.host.fatal(e));
      }
      return;
    }
    const round = this.round;
    const previous = p.next - 1;
    const msg: Rpc =
      previous < this.log.base
        ? { kind: 'install', term, snapshot: this.log.snapshot() }
        : {
            kind: 'append',
            term,
            previous,
            previousTerm: this.log.termAt(previous),
            entries: p.next > this.log.last ? [] : this.log.entries(p.next),
            committed: this.log.committed,
          };
    const through = msg.kind === 'install' ? msg.snapshot.idx : previous + msg.entries.length;
    p.busy = true;
    this.host
      .send(p.id, this.gid, msg, () => {
        if (this.stopped || this.term !== term || this.role !== 'leader') return false;
        // A transfer can outlast the normal proposal timeout. Only acknowledged
        // progress buys more time, never an acknowledgement of the log entry.
        for (const waiter of this.waiters)
          if (!waiter.round && waiter.index <= through) waiter.deadline = now() + 5000;
        return true;
      })
      .then((reply) => {
        p.busy = false;
        if (!reply || this.stopped || this.role !== 'leader' || this.term !== term) return;
        if (reply.term > term) return this.follow(reply.term);
        if (!reply.ok) {
          p.next = Math.max(1, reply.next ?? p.next - 1);
          return;
        }
        p.seen = now();
        p.round = round;
        p.match = through;
        p.next = through + 1;
        const replicated = [this.log.last, ...this.peers.map((peer) => peer.match)].sort(
          (a, b) => b - a,
        )[this.quorum - 1]!;
        if (replicated > this.log.committed && this.log.termAt(replicated) === term) {
          this.commit(replicated);
          this.broadcast();
        }
        this.settle();
        if (p.next <= this.log.last || round < this.round) this.replicate(p);
      })
      .catch((e) => this.host.fatal(e));
  }

  private confirmed(index: number, round: number) {
    return (
      index <= this.log.committed &&
      (!round || 1 + this.peers.filter((p) => p.round >= round).length >= this.quorum)
    );
  }

  private settle() {
    for (const w of this.waiters) {
      if (this.confirmed(w.index, w.round)) {
        this.waiters.delete(w);
        w.resolve();
      }
    }
  }

  private wait(index: number, round: number) {
    if (this.confirmed(index, round)) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      this.waiters.add({ index, round, deadline: now() + 5000, resolve, reject });
    });
  }

  async read() {
    if (!this.ready) throw leadershipLost();
    if (this.quorum === 1) return;
    const term = this.term;
    const round = ++this.round;
    this.broadcast();
    await this.wait(this.log.committed, round);
    if (!this.ready || term !== this.term) throw leadershipLost();
  }

  /** Serialize decisions that depend on the previously committed state. */
  run<T>(fn: () => Promise<T>) {
    const term = this.term;
    const pending = this.queue.then(() => {
      if (!this.ready || this.term !== term) throw leadershipLost();
      return fn();
    });
    this.queue = pending.then(
      () => {},
      () => {},
    );
    return pending;
  }

  async propose(value: object, bytes?: Uint8Array, end: string | null = null) {
    if (!this.ready) throw leadershipLost();
    let idx;
    try {
      idx = this.append(JSON.stringify(value), end, bytes);
    } catch (e) {
      this.host.fatal(e);
      throw e;
    }
    await this.wait(idx, 0);
  }

  async transfer(target?: number) {
    return this.run(async () => {
      await this.read();
      const p = this.peers.find(
        (p) =>
          (target === undefined || target === p.id) &&
          p.match === this.log.last &&
          now() - p.seen < quorumMs,
      );
      if (!p) fail(codes.ineligibleReplica, 'Choose a caught-up follower');
      const term = this.term;
      this.transferring = true;
      try {
        const reply = await this.host.send(p.id, this.gid, { kind: 'timeoutNow', term });
        if (!reply?.ok) fail(codes.requestTimedOut, 'Leadership transfer timed out');
        if (!this.stopped && this.term === term) this.follow(Math.max(term, reply.term));
      } finally {
        this.transferring = false;
      }
    });
  }
}
