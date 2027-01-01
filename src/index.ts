import {
  encodeRecordBatch,
  type KafkaProduceMessage,
  type KafkaCompressionCodec,
} from 'kafka-platform/protocol/produce';
import { decodeRecordSet } from 'kafka-platform/protocol/record-batch';
import { configure, endpoint, type BrokerAddress, type RedpandaOptions } from './options.js';
import { Cluster } from './cluster.js';
import { Admin, health, partitions } from './admin.js';
import type { ProxyServer } from './proxy.js';
import { KafkaServer } from './kafka/server.js';
import type { Topic, TopicOptions } from './controller.js';
import { RedpandaError } from './errors.js';
import * as codes from 'kafka-platform/protocol/error-codes';

export type { RedpandaOptions, BrokerAddress, BrokerMember } from './options.js';
export type { Topic, TopicOptions } from './controller.js';
export { RedpandaError };
export type {
  KafkaProduceMessage as Message,
  KafkaCompressionCodec as Compression,
} from 'kafka-platform/protocol/produce';

export interface ProduceRequest {
  topic: string;
  /** Match the ID returned by createTopic to target that generation of the topic. */
  topicId?: string;
  partition?: number;
  messages: readonly KafkaProduceMessage[];
  compression?: KafkaCompressionCodec;
}
export interface FetchRequest {
  topic: string;
  /** Match the ID returned by createTopic to target that generation of the topic. */
  topicId?: string;
  partition?: number;
  offset?: bigint;
  maxBytes?: number;
  maxRecords?: number;
}

/** Offsets assigned to a successfully appended batch. */
export type ProduceResult = Awaited<ReturnType<RedpandaServer['produce']>>;
/** Records and the next offset to request from this partition. */
export type FetchResult = Awaited<ReturnType<RedpandaServer['fetch']>>;
export type FetchedRecord = FetchResult['records'][number];
export type ClusterHealth = ReturnType<RedpandaServer['health']>;
export type PartitionStatus = ReturnType<RedpandaServer['partitions']>[number];

export class RedpandaServer {
  private opening: Promise<BrokerAddress> | undefined;
  private closing: Promise<void> | undefined;
  private active:
    { cluster: Cluster; kafka: KafkaServer; admin: Admin; proxy: ProxyServer | undefined } | undefined;
  constructor(private options: RedpandaOptions = {}) {}

  start(): Promise<BrokerAddress> {
    if (this.closing) return this.closing.then(() => this.start());
    this.opening ??= this.open().catch((e) => {
      this.opening = undefined;
      throw e;
    });
    return this.opening.then((addr) => structuredClone(addr));
  }

  private async open() {
    const cfg = configure(this.options);
    const cluster = new Cluster(cfg, () => {
      void this.close();
    });
    const kafka = new KafkaServer(cluster);
    const admin = new Admin(cluster, kafka);
    let proxy: ProxyServer | undefined;
    try {
      await cluster.start();
      const port = await kafka.start();
      cfg.port = port;
      cfg.members.find((m) => m.nodeId === cfg.nodeId)!.port = port;
      const adminUrl =
        cfg.adminPort === false
          ? null
          : 'http://' + endpoint(cfg.adminHost, await admin.start(cfg.adminPort));

      const brokers = cfg.members.map((m) => endpoint(m.host, m.port));
      let proxyUrl: string | null = null;
      if (cfg.proxyPort !== undefined) {
        const { ProxyServer } = await import('./proxy.js');
        proxy = new ProxyServer(cluster, brokers);
        proxyUrl = await proxy.start(cfg.proxyHost, cfg.proxyPort);
      }
      this.active = { cluster, kafka, admin, proxy };
      return {
        proxyUrl,
        host: cfg.advertisedHost,
        port,
        brokers,
        adminUrl,
        nodeId: cfg.nodeId,
        clusterId: cfg.clusterId,
      };
    } catch (e) {
      try {
        await proxy?.close();
      } finally {
        await Promise.all([kafka.close(), admin.close(), cluster.close()]);
      }
      throw e;
    }
  }

  close(): Promise<void> {
    if (!this.opening) return Promise.resolve();
    this.closing ??= this.opening
      .then(
        async () => {
          const active = this.active;
          this.active = undefined;
          if (active) {
            try {
              await active.proxy?.close();
            } finally {
              await Promise.all([active.kafka.close(), active.admin.close(), active.cluster.close()]);
            }
          }
        },
        () => {},
      )
      .finally(() => {
        this.opening = undefined;
        this.closing = undefined;
      });
    return this.closing;
  }

  private get cluster() {
    if (!this.active || this.closing) throw new Error('Start the broker before using it');
    return this.active.cluster;
  }

  async waitForReady(timeoutMs = 10000) {
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0)
      throw new RangeError('Expected a nonnegative timeout');
    const c = this.cluster;
    const ready = await c.until(
      () => c.control.leader >= 0 && !health(c).leaderless_partitions.length,
      timeoutMs,
    );
    if (!ready) throw new RedpandaError(codes.requestTimedOut, 'Timed out waiting for leaders');
  }

  health() {
    return health(this.cluster);
  }
  partitions() {
    return partitions(this.cluster);
  }

  /** Read an independent copy of the committed topic metadata from the controller. */
  async describeTopic(name: string): Promise<Topic> {
    return this.cluster.describeTopic(name);
  }

  async createTopic(name: string, options: TopicOptions = {}) {
    const c = this.cluster;
    const id = await c.action({ kind: 'create', name, options: structuredClone(options) });
    const ready = await c.until(() => {
      const t = c.controller.topics.get(name);
      return t?.id === id && t.replicas.every((_, i) => c.describe(t, i).leader >= 0);
    }, 10000);
    if (!ready)
      throw new RedpandaError(
        codes.requestTimedOut,
        'Topic created, waiting for partition leadership timed out',
      );
    const topic = c.controller.resolve({ topicId: id });
    if (!topic) throw new RedpandaError(codes.unknownTopicId, 'Topic was deleted during creation');
    return structuredClone(topic);
  }

  async deleteTopic(name: string) {
    const c = this.cluster;
    const previous = c.controller.topics.get(name)?.id;
    await c.action({ kind: 'delete', name });
    if (!(await c.until(() => c.controller.topics.get(name)?.id !== previous, 5000)))
      throw new RedpandaError(codes.requestTimedOut, 'Local topic deletion timed out');
  }

  async produce({
    topic,
    topicId,
    partition: requested,
    messages,
    compression = 'none',
  }: ProduceRequest) {
    const c = this.cluster;
    if (!messages.length) throw new RedpandaError(codes.invalidRecord, 'Provide at least one message');
    const partition = requested ?? messages[0]?.partition ?? 0;
    if (
      !Number.isSafeInteger(partition) ||
      partition < 0 ||
      messages.some((m) => m.partition !== undefined && m.partition !== partition)
    )
      throw new RedpandaError(codes.invalidRequest, 'Send each partition in a separate call');
    const count = messages.length;
    const data = encodeRecordBatch(messages, undefined, { compression });
    if (topicId === undefined && c.cfg.autoCreateTopics) await c.ensureTopic(topic);
    const ref = topicId === undefined ? topic : { name: topic, topicId };
    const { offset } = await c.append(ref, partition, data);
    return { topic, partition, baseOffset: offset, lastOffset: offset + BigInt(count) - 1n };
  }

  async fetch({
    topic,
    topicId,
    partition = 0,
    offset,
    maxBytes = 1048576,
    maxRecords = Number.MAX_SAFE_INTEGER,
  }: FetchRequest) {
    if (
      !Number.isSafeInteger(maxBytes) ||
      maxBytes < 1 ||
      !Number.isSafeInteger(maxRecords) ||
      maxRecords < 1
    )
      throw new RangeError('Expected positive fetch limits');
    const ref = topicId === undefined ? topic : { name: topic, topicId };
    const cluster = this.cluster;
    const { group, state } = cluster.local(ref, partition);
    const term = group.term;
    await group.read();
    if (cluster.local(ref, partition).group !== group || group.term !== term)
      throw new RedpandaError(codes.notLeaderOrFollower, 'Partition leadership changed');
    const from = offset ?? state.start;
    const data = state.fetch(group.log, from, maxBytes, true);
    const records = decodeRecordSet(data)
      .filter((r) => r.offset >= from)
      .slice(0, maxRecords)
      .map((r) => ({ ...r, topic, partition }));
    return {
      records,
      logStartOffset: state.start,
      highWatermark: state.end,
      nextOffset: records.length ? records.at(-1)!.offset + 1n : from,
    };
  }

  async deleteRecords(topic: string, partition: number, before: bigint) {
    const { group, state } = this.cluster.local(topic, partition);
    return state.trim(group, before);
  }

  async transferLeadership(topic: string, partition: number, target?: number) {
    return this.cluster.local(topic, partition).group.transfer(target);
  }

  async [Symbol.asyncDispose]() {
    await this.close();
  }
}

export function createRedpandaServer(options?: RedpandaOptions) {
  return new RedpandaServer(options);
}
