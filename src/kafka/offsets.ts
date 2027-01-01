import * as codes from 'kafka-platform/protocol/error-codes';
import {
  decodeOffsetCommitRequest,
  decodeOffsetFetchRequest,
  encodeOffsetCommitResponse,
  encodeOffsetFetchResponse,
  type KafkaOffsetFetchRequestTopic,
} from 'kafka-platform/protocol/offset';
import type { Cluster } from '../cluster.js';
import { offsetKey, type Offset, type Topic } from '../controller.js';
import { RedpandaError } from '../errors.js';
import type { Groups } from './groups.js';

export async function commitOffsets(groups: Groups, v: number, body: Uint8Array) {
  const req = decodeOffsetCommitRequest(v, body);
  const c = groups.cluster;
  function collect(code: number) {
    const offsets: Offset[] = [];
    const topics = req.topics.map((t) => {
      const topic = c.controller.resolve(t);
      const partitions = t.partitions.map((p) => {
        const { partitionIndex, committedOffset, committedMetadata, committedLeaderEpoch } = p;
        if (code) return { partitionIndex, errorCode: code };
        if (!topic && t.topicId !== undefined)
          return { partitionIndex, errorCode: codes.unknownTopicId };
        if (!topic?.replicas[partitionIndex])
          return { partitionIndex, errorCode: codes.unknownTopicOrPartition };
        if (Buffer.byteLength(committedMetadata ?? '') > 4096)
          return { partitionIndex, errorCode: codes.offsetMetadataTooLarge };
        if (committedOffset < 0n) return { partitionIndex, errorCode: codes.invalidRequest };
        offsets.push({
          topicId: topic.id,
          partition: partitionIndex,
          offset: String(committedOffset),
          metadata: committedMetadata ?? null,
          epoch: committedLeaderEpoch ?? -1,
        });
        return { partitionIndex, errorCode: 0 };
      });
      return { ...t, partitions };
    });
    return { topics, offsets };
  }
  try {
    return await c.control.run(async () => {
      const code = groups.check(req.groupId, req.memberId, req.generationId, req.groupInstanceId, true);
      const { topics, offsets } = collect(code);
      if (offsets.length) await c.control.propose({ kind: 'offsets', group: req.groupId, offsets });
      return encodeOffsetCommitResponse(v, topics);
    });
  } catch (e) {
    if (!(e instanceof RedpandaError)) throw e;
    return encodeOffsetCommitResponse(v, collect(codes.notCoordinator).topics);
  }
}

function lookup(
  c: Cluster,
  id: string,
  requested: readonly KafkaOffsetFetchRequestTopic[] | null,
  code: number,
) {
  const saved = c.controller.offsets.get(id);
  const all = () => {
    const topics = new Map<Topic, number[]>();
    for (const row of saved?.values() ?? []) {
      const topic = c.controller.resolve(row);
      if (!topic) continue;
      const list = topics.get(topic) ?? [];
      list.push(row.partition);
      topics.set(topic, list);
    }
    return [...topics].map(([topic, partitions]) => ({
      name: topic.name,
      topicId: topic.id,
      partitions,
    }));
  };
  return (requested ?? all()).map((t) => {
    const topic = c.controller.resolve(t);
    return {
      ...t,
      partitions: t.partitions.map((partitionIndex) => {
        const errorCode =
          code ||
          (!topic && t.topicId !== undefined
            ? codes.unknownTopicId
            : !topic?.replicas[partitionIndex]
              ? codes.unknownTopicOrPartition
              : 0);
        const p = !errorCode && topic ? saved?.get(offsetKey(topic.id, partitionIndex)) : undefined;
        return {
          partitionIndex,
          committedOffset: p ? BigInt(p.offset) : -1n,
          committedLeaderEpoch: p?.epoch ?? -1,
          metadata: p?.metadata ?? null,
          errorCode,
        };
      }),
    };
  });
}

export async function fetchOffsets(c: Cluster, v: number, body: Uint8Array) {
  const req = decodeOffsetFetchRequest(v, body);
  let code = 0;
  try {
    await c.control.read();
  } catch (e) {
    if (!(e instanceof RedpandaError)) throw e;
    code = codes.notCoordinator;
  }
  if (req.groups) {
    const groups = req.groups.map((g) => ({
      groupId: g.groupId,
      errorCode: code,
      topics: lookup(c, g.groupId, g.topics, code),
    }));
    return encodeOffsetFetchResponse(v, [], code, 0, groups);
  }
  return encodeOffsetFetchResponse(v, lookup(c, req.groupId!, req.topics ?? null, code), code);
}
