import { randomBytes } from 'node:crypto';
import * as codes from 'kafka-platform/protocol/error-codes';
import { fail } from './errors.js';
import type { Config } from './options.js';
import type { Log, Machine } from './raft/store.js';

export interface TopicOptions {
  partitions?: number;
  replicationFactor?: number;
  assignments?: number[][];
  configs?: Record<string, string>;
}

export interface Topic {
  name: string;
  id: string;
  replicas: number[][];
  groups: number[];
  configs: Record<string, string>;
}

export type TopicRef = string | { name?: string | null; topicId?: string };

export interface Offset {
  topicId: string;
  partition: number;
  offset: string;
  metadata: string | null;
  epoch: number;
}

export type Change =
  | { kind: 'topic'; topic: Topic }
  | { kind: 'remove'; name: string }
  | { kind: 'producer'; id: string }
  | { kind: 'offsets'; group: string; offsets: Offset[] }
  | { kind: 'reset'; group: string; keys: string[] }
  | { kind: 'forget'; group: string };

export type Action =
  | { kind: 'create'; name: string; options: TopicOptions; validate?: boolean }
  | { kind: 'expand'; name: string; count: number; assignments?: number[][]; validate?: boolean }
  | {
      kind: 'configure';
      name: string;
      values: Record<string, string | null>;
      replace: boolean;
      validate?: boolean;
    }
  | { kind: 'delete'; name: string }
  | { kind: 'allocate' };

interface Saved {
  topics: [string, Topic][];
  producer: string;
  nextGroup: number;
  offsets: [string, [string, Offset][]][];
}

export function offsetKey(id: string, partition: number) {
  return id + '/' + partition;
}

export function defaults(cfg: Config): Record<string, string> {
  return {
    'retention.ms': '-1',
    'retention.bytes': '-1',
    'max.message.bytes': String(cfg.maxMessageBytes),
    'cleanup.policy': 'delete',
  };
}

function validateConfig(values: Record<string, string>, cfg: Config) {
  for (const [name, value] of Object.entries(values)) {
    if (typeof value !== 'string') fail(codes.invalidConfig, 'Use string config values');
    if (name === 'cleanup.policy' && value === 'delete') continue;
    if (
      (name === 'retention.ms' || name === 'retention.bytes') &&
      /^(-1|\d+)$/.test(value) &&
      Number.isSafeInteger(Number(value))
    )
      continue;
    if (
      name === 'max.message.bytes' &&
      /^\d+$/.test(value) &&
      +value >= 61 &&
      +value <= cfg.maxMessageBytes
    )
      continue;
    fail(codes.invalidConfig, 'Invalid topic config ' + name);
  }
}

function placement(
  cfg: Config,
  count: number,
  factor: number,
  start: number,
  assigned?: number[][],
  rotation = 0,
) {
  if (!Number.isInteger(count) || count <= start || count > 10000)
    fail(codes.invalidPartitions, 'Choose a larger partition count up to 10000');
  const ids = cfg.members.map((m) => m.nodeId);
  if (!Number.isInteger(factor) || factor < 1 || factor > ids.length)
    fail(codes.invalidReplicationFactor, 'Replication factor must fit the cluster');
  if (
    assigned &&
    (assigned.length !== count - start ||
      assigned.some(
        (a) => a.length !== factor || new Set(a).size !== factor || a.some((id) => !ids.includes(id)),
      ))
  ) {
    fail(codes.invalidReplicaAssignment, 'Invalid replica assignment');
  }
  return (
    assigned ??
    Array.from({ length: count - start }, (_, i) =>
      Array.from({ length: factor }, (_, j) => ids[(rotation + start + i + j) % ids.length]!),
    )
  );
}

export class Controller implements Machine {
  topics = new Map<string, Topic>();
  private topicsById = new Map<string, Topic>();
  offsets = new Map<string, Map<string, Offset>>();
  producer = 0n;
  revision = 0;
  private nextGroup = 1;

  resolve(ref: TopicRef) {
    if (typeof ref === 'string') return this.topics.get(ref);
    // A recycled name must never resolve a request addressed to a previous topic ID.
    return ref.topicId === undefined
      ? this.topics.get(ref.name ?? '')
      : this.topicsById.get(ref.topicId);
  }

  restore(snapshot: string | null) {
    const saved: Saved = snapshot
      ? JSON.parse(snapshot)
      : { topics: [], producer: '0', offsets: [], nextGroup: 1 };
    this.topics = new Map(saved.topics);
    this.topicsById = new Map(saved.topics.map(([, topic]) => [topic.id, topic]));
    this.producer = BigInt(saved.producer);
    this.nextGroup = saved.nextGroup;
    this.offsets = new Map(saved.offsets.map(([group, values]) => [group, new Map(values)]));
    this.revision++;
  }

  apply(command: string) {
    const c: Change = JSON.parse(command);
    switch (c.kind) {
      case 'topic':
        this.nextGroup = Math.max(this.nextGroup, c.topic.groups.at(-1)! + 1);
        this.topics.set(c.topic.name, c.topic);
        this.topicsById.set(c.topic.id, c.topic);
        this.revision++;
        break;
      case 'remove': {
        const old = this.topics.get(c.name);
        this.topics.delete(c.name);
        if (old) this.topicsById.delete(old.id);
        for (const offsets of this.offsets.values())
          for (const [key, value] of offsets) if (value.topicId === old?.id) offsets.delete(key);
        this.revision++;
        break;
      }
      case 'producer':
        this.producer = BigInt(c.id);
        break;
      case 'offsets': {
        const current = this.offsets.get(c.group) ?? new Map<string, Offset>();
        for (const row of c.offsets) current.set(offsetKey(row.topicId, row.partition), row);
        this.offsets.set(c.group, current);
        break;
      }
      case 'reset':
        for (const key of c.keys) this.offsets.get(c.group)?.delete(key);
        break;
      case 'forget':
        this.offsets.delete(c.group);
        break;
    }
  }

  checkpoint(log: Log) {
    if (log.committed - log.base < 128) return;
    const saved: Saved = {
      nextGroup: this.nextGroup,
      topics: [...this.topics],
      producer: String(this.producer),
      offsets: [...this.offsets].map(([group, m]) => [group, [...m]]),
    };
    return { idx: log.committed, state: JSON.stringify(saved) };
  }

  decide(cfg: Config, action: Action): Change {
    if (action.kind === 'allocate') return { kind: 'producer', id: String(this.producer + 1n) };
    const { name } = action;
    if (!/^[a-zA-Z0-9._-]{1,249}$/.test(name) || name === '.' || name === '..')
      fail(codes.invalidTopic, 'Invalid topic name');
    const old = this.topics.get(name);
    if (action.kind === 'create') {
      if (old) fail(codes.topicAlreadyExists, 'Topic already exists');
      const { partitions, replicationFactor, configs = {}, assignments } = action.options;
      const count = partitions ?? assignments?.length ?? cfg.defaultPartitions;
      const factor = replicationFactor ?? assignments?.[0]?.length ?? cfg.defaultReplicationFactor;
      validateConfig(configs, cfg);
      const replicas = placement(cfg, count, factor, 0, assignments, this.nextGroup - 1);
      return {
        kind: 'topic',
        topic: {
          name,
          id: randomBytes(16).toString('base64url'),
          replicas,
          configs,
          groups: replicas.map((_, i) => this.nextGroup + i),
        },
      };
    }
    if (!old) fail(codes.unknownTopicOrPartition, 'Unknown topic ' + name);
    if (action.kind === 'delete') return { kind: 'remove', name };
    if (action.kind === 'expand') {
      const extra = placement(
        cfg,
        action.count,
        old.replicas[0]!.length,
        old.replicas.length,
        action.assignments,
        old.groups[0]! - 1,
      );
      return {
        kind: 'topic',
        topic: {
          ...old,
          replicas: [...old.replicas, ...extra],
          groups: [...old.groups, ...extra.map((_, i) => this.nextGroup + i)],
        },
      };
    }
    const configs: Record<string, string> = Object.assign(
      Object.create(null),
      action.replace ? {} : old.configs,
    );
    for (const [k, v] of Object.entries(action.values)) {
      if (!Object.hasOwn(defaults(cfg), k)) fail(codes.invalidConfig, 'Unknown topic config ' + k);
      if (v === null) delete configs[k];
      else configs[k] = v;
    }
    validateConfig(configs, cfg);
    return { kind: 'topic', topic: { ...old, configs } };
  }
}
