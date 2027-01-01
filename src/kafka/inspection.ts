import {
  decodeOffsetForLeaderEpochRequest,
  encodeOffsetForLeaderEpochResponse,
} from 'kafka-platform/protocol/leader-epoch';
import {
  decodeDescribeProducersRequest,
  encodeDescribeProducersResponse,
} from 'kafka-platform/protocol/describe-producers';
import {
  decodeOffsetDeleteRequestV0,
  encodeOffsetDeleteResponseV0,
} from 'kafka-platform/protocol/offset-admin';
import * as codes from 'kafka-platform/protocol/error-codes';
import type { Cluster } from '../cluster.js';
import { offsetKey } from '../controller.js';
import { errorCode, RedpandaError } from '../errors.js';
import type { Groups } from './groups.js';

export async function offsetForEpoch(cluster: Cluster, v: number, body: Uint8Array) {
  const request = decodeOffsetForLeaderEpochRequest(v, body);
  const topics = await Promise.all(
    request.topics.map(async (t) => ({
      name: t.name,
      partitions: await Promise.all(
        t.partitions.map(async ({ partitionIndex, leaderEpoch, currentLeaderEpoch }) => {
          try {
            const { group, state } = cluster.local(t.name, partitionIndex, currentLeaderEpoch);
            await group.read();
            return { partitionIndex, errorCode: 0, ...state.epochEnd(group.log, leaderEpoch) };
          } catch (e) {
            return { partitionIndex, errorCode: errorCode(e), leaderEpoch: -1, endOffset: -1n };
          }
        }),
      ),
    })),
  );
  return encodeOffsetForLeaderEpochResponse(v, { throttleTimeMs: 0, topics });
}

export async function describeProducers(cluster: Cluster, v: number, body: Uint8Array) {
  const request = decodeDescribeProducersRequest(v, body);
  const topics = await Promise.all(
    request.topics.map(async (t) => ({
      name: t.name,
      partitions: await Promise.all(
        t.partitionIndexes.map(async (partitionIndex) => {
          try {
            const { group, state } = cluster.local(t.name, partitionIndex);
            await group.read();
            return { partitionIndex, errorCode: 0, activeProducers: state.activeProducers() };
          } catch (e) {
            return { partitionIndex, errorCode: errorCode(e), activeProducers: [] };
          }
        }),
      ),
    })),
  );
  return encodeDescribeProducersResponse(v, { throttleTimeMs: 0, topics });
}

export async function deleteOffsets(groups: Groups, body: Uint8Array) {
  const { groupId, topics } = decodeOffsetDeleteRequestV0(body);
  const c = groups.cluster;
  const error = (errorCode: number) =>
    encodeOffsetDeleteResponseV0({ errorCode, throttleTimeMs: 0, topics: [] });
  try {
    return await c.control.run(async () => {
      if (!c.controller.offsets.has(groupId)) return error(codes.groupIdNotFound);
      const keys: string[] = [];
      const results = topics.map((t) => {
        const current = c.controller.topics.get(t.name);
        const subscribed = groups.subscribed(groupId, t.name);
        const partitions = t.partitions.map((partitionIndex) => {
          if (!current?.replicas[partitionIndex])
            return { partitionIndex, errorCode: codes.unknownTopicOrPartition };
          if (subscribed) return { partitionIndex, errorCode: codes.groupSubscribedToTopic };
          keys.push(offsetKey(current.id, partitionIndex));
          return { partitionIndex, errorCode: 0 };
        });
        return { name: t.name, partitions };
      });
      if (keys.length) await c.control.propose({ kind: 'reset', group: groupId, keys });
      return encodeOffsetDeleteResponseV0({ errorCode: 0, throttleTimeMs: 0, topics: results });
    });
  } catch (e) {
    if (!(e instanceof RedpandaError)) throw e;
    return error(codes.notCoordinator);
  }
}
