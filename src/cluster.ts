import { performance } from 'node:perf_hooks';
import * as codes from 'kafka-platform/protocol/error-codes';
import { Controller, offsetKey, type Action, type Topic, type TopicRef } from './controller.js';
import { RedpandaError, fail, leadershipLost } from './errors.js';
import { Signal } from './network.js';
import type { Config } from './options.js';
import { Partition } from './partition.js';
import { Group, type RaftHost, type Rpc } from './raft/group.js';
import { Store, Log } from './raft/store.js';
import {
  Transport,
  type ControllerRequest,
  type Message,
  type Response,
  type Hint,
} from './raft/transport.js';

interface Replica {
  group: Group;
  state: Partition;
  name: string;
  partition: number;
}

const now = () => performance.now();

export class Cluster implements RaftHost {
  readonly controller = new Controller();
  readonly control: Group;
  readonly signal = new Signal();
  readonly id: number;
  readonly replicas = new Map<string, Replica>();
  private store: Store;
  private transport: Transport;
  private seen = new Map<number, number>();
  private leaders = new Map<string, Hint & { node: number; time: number }>();
  private timer?: NodeJS.Timeout;
  private lastSync = -1;
  private lastGossip = -Infinity;
  private lastRetention = 0;
  private trimming = new Set<string>();

  constructor(
    readonly cfg: Config,
    private stopBroker: () => void,
  ) {
    this.id = cfg.nodeId;
    this.store = new Store(cfg);
    this.transport = new Transport(cfg);
    try {
      this.control = new Group(
        this,
        new Log(this.store, 'controller', this.controller),
        cfg.members.map((m) => m.nodeId),
      );
      this.sync();
      for (const { gid } of this.store.sql("SELECT gid FROM groups WHERE gid!='controller'").all()) {
        if (!this.replicas.has(String(gid))) this.store.drop(String(gid));
      }
    } catch (e) {
      this.store.close();
      throw e;
    }
  }

  async start() {
    await this.transport.start((from, msg) => this.receive(from, msg));
    this.control.start();
    this.timer = setInterval(() => {
      try {
        this.tick();
      } catch (e) {
        this.fatal(e);
      }
    }, 25);
    this.timer.unref();
  }

  async close() {
    clearInterval(this.timer);
    this.signal.close();
    this.control.stop();
    for (const r of this.replicas.values()) r.group.stop();
    await this.transport.close();
    this.store.close();
  }

  fatal(error: unknown) {
    if (this.signal.closed) return;
    this.stopBroker();
    this.cfg.onError(error instanceof Error ? error : new Error(String(error)));
  }

  private tick() {
    this.control.tick();
    const t = now();
    for (const replica of this.replicas.values()) {
      replica.group.tick();
      if (t - this.lastRetention >= 1000 && replica.group.ready) this.retain(replica);
    }
    if (t - this.lastRetention >= 1000) this.lastRetention = t;
    if (t - this.lastGossip > 250 && this.cfg.fixed) {
      this.lastGossip = t;
      const leaders: Hint[] = [];
      for (const { group } of this.replicas.values()) {
        if (group.ready) leaders.push({ gid: group.gid, term: group.term, inSync: group.status.inSync });
      }
      for (const peer of this.cfg.members)
        if (peer.nodeId !== this.id) {
          this.transport
            .call(peer.nodeId, { kind: 'status', leaders })
            .then((r) => {
              if (r) this.seen.set(peer.nodeId, now());
            })
            .catch((e) => this.fatal(e));
        }
    }
  }

  private retain({ group, state, name }: Replica) {
    const options = this.controller.topics.get(name)!.configs;
    if (this.trimming.has(group.gid)) return;
    const cut = state.retentionCut(
      group.log,
      Number(options['retention.ms'] ?? -1),
      Number(options['retention.bytes'] ?? -1),
    );
    if (cut > state.start) {
      this.trimming.add(group.gid);
      state
        .trim(group, cut)
        .catch((e) => {
          if (!(e instanceof RedpandaError)) this.fatal(e);
        })
        .finally(() => this.trimming.delete(group.gid));
    }
  }

  changed() {
    if (this.signal.closed) return;
    if (this.lastSync !== this.controller.revision) this.sync();
    this.signal.notify();
  }

  private sync() {
    this.lastSync = this.controller.revision;
    const active = new Set<string>();
    for (const t of this.controller.topics.values()) {
      t.replicas.forEach((voters, partition) => {
        const gid = offsetKey(t.id, partition);
        if (!voters.includes(this.id)) return;
        active.add(gid);
        if (this.replicas.has(gid)) return;
        const state = new Partition();
        const group = new Group(this, new Log(this.store, gid, state), voters);
        this.replicas.set(gid, { group, state, name: t.name, partition });
        group.start();
      });
    }
    for (const [gid, replica] of this.replicas)
      if (!active.has(gid)) {
        replica.group.stop();
        this.replicas.delete(gid);
        this.store.drop(gid);
      }
  }

  async send(to: number, gid: string, rpc: Rpc, progress?: () => boolean) {
    const reply = await this.transport.call(to, { kind: 'raft', gid, rpc }, progress);
    if (!reply || !('term' in reply)) return;
    this.seen.set(to, now());
    return reply;
  }

  private async receive(from: number, msg: Message): Promise<Response> {
    this.seen.set(from, now());
    if (msg.kind === 'status') {
      for (const hint of msg.leaders) {
        const last = this.leaders.get(hint.gid);
        if (!last || last.term <= hint.term)
          this.leaders.set(hint.gid, { ...hint, node: from, time: now() });
      }
      for (const [gid, hint] of this.leaders) if (now() - hint.time > 1500) this.leaders.delete(gid);
      return { code: 0 };
    }
    if (msg.kind === 'action' || msg.kind === 'describeTopic') {
      try {
        if (msg.kind === 'describeTopic') return { code: 0, topic: await this.committedTopic(msg.name) };
        return { code: 0, value: await this.apply(msg.action) };
      } catch (e) {
        if (e instanceof RedpandaError) return { code: e.code, message: e.message };
        throw e;
      }
    }
    const group = msg.gid === 'controller' ? this.control : this.replicas.get(msg.gid)?.group;
    if (!group) return { ok: false, term: 0 };
    try {
      return group.receive(from, msg.rpc);
    } catch (e) {
      this.fatal(e);
      throw e;
    }
  }

  private apply(action: Action) {
    return this.control.run(async () => {
      const change = this.controller.decide(this.cfg, action);
      if (!('validate' in action && action.validate)) await this.control.propose(change);
      if (change.kind === 'remove') return String(this.control.log.committed);
      if (change.kind === 'producer') return change.id;
      if (change.kind === 'topic') return change.topic.id;
      return '';
    });
  }

  private async forward(request: ControllerRequest) {
    const leader = this.control.leader;
    if (leader < 0) fail(codes.notController, 'Controller election in progress');
    const result = await this.transport.call(leader, request);
    if (!result || !('code' in result)) fail(codes.notController, 'Controller unavailable');
    if (result.code !== 0) fail(result.code, result.message ?? 'Controller request failed');
    return result;
  }

  async action(action: Action) {
    if (this.control.ready) return this.apply(action);
    return (await this.forward({ kind: 'action', action })).value ?? '';
  }

  private async committedTopic(name: string) {
    await this.control.read();
    const topic = this.controller.topics.get(name);
    if (!topic) fail(codes.unknownTopicOrPartition, 'Unknown topic ' + name);
    return topic;
  }

  async describeTopic(name: string) {
    if (this.control.ready) return structuredClone(await this.committedTopic(name));
    const { topic } = await this.forward({ kind: 'describeTopic', name });
    if (!topic) fail(codes.notController, 'Controller unavailable');
    return topic;
  }

  async ensureTopic(name: string) {
    if (this.controller.topics.has(name)) return;
    try {
      await this.action({ kind: 'create', name, options: {} });
    } catch (e) {
      if (!(e instanceof RedpandaError) || e.code !== codes.topicAlreadyExists) throw e;
    }
    const ready = await this.until(() => {
      const topic = this.controller.topics.get(name);
      return !!topic && topic.replicas.every((_, i) => this.describe(topic, i).leader >= 0);
    }, 2500);
    if (!ready) fail(codes.leaderNotAvailable, 'Topic leadership election in progress');
  }

  async until(predicate: () => boolean, timeoutMs: number) {
    const deadline = now() + timeoutMs;
    while (!this.signal.closed && !predicate()) {
      const remaining = deadline - now();
      if (remaining <= 0) return false;
      await this.signal.wait(Math.min(remaining, 100));
    }
    return !this.signal.closed;
  }

  down(node: number) {
    return node !== this.id && now() - (this.seen.get(node) ?? -Infinity) > 1200;
  }

  describe(t: Topic, partition: number) {
    const gid = offsetKey(t.id, partition);
    const local = this.replicas.get(gid);
    const hint = this.leaders.get(gid);
    const remote = hint && now() - hint.time < 1200 ? hint : undefined;
    const leader = local ? local.group.leader : (remote?.node ?? -1);
    const replicas = t.replicas[partition]!;
    const offline = replicas.filter((id) => this.down(id));
    const sync = local?.group.ready
      ? local.group.status.inSync
      : remote?.node === leader
        ? remote.inSync
        : leader >= 0
          ? [leader]
          : [];
    return {
      leader,
      term: local?.group.term ?? remote?.term ?? -1,
      replicas,
      offline,
      inSync: sync.filter((id) => !offline.includes(id)),
    };
  }

  local(ref: TopicRef, partition: number, epoch = -1) {
    const topic = this.controller.resolve(ref);
    if (!topic && typeof ref !== 'string' && ref.topicId !== undefined)
      fail(codes.unknownTopicId, 'Unknown topic ID');
    if (topic && typeof ref !== 'string' && ref.name != null && ref.name !== topic.name)
      fail(codes.inconsistentTopicId, 'Topic name and ID refer to different topics');
    if (!topic?.replicas[partition]) fail(codes.unknownTopicOrPartition, 'Unknown topic or partition');
    const replica = this.replicas.get(offsetKey(topic.id, partition));
    if (!replica?.group.ready) throw leadershipLost();
    if (epoch >= 0 && replica.group.term !== epoch)
      fail(
        epoch < replica.group.term ? codes.fencedLeaderEpoch : codes.unknownLeaderEpoch,
        'Incorrect leader epoch',
      );
    return replica;
  }

  async append(ref: TopicRef, partition: number, data: Uint8Array) {
    const { state, group, name } = this.local(ref, partition);
    const size = Number(
      this.controller.topics.get(name)!.configs['max.message.bytes'] ?? this.cfg.maxMessageBytes,
    );
    const offset = await state.append(group, data, size);
    return { offset, start: state.start };
  }
}
