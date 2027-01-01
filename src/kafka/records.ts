import { performance } from 'node:perf_hooks';
import * as codes from 'kafka-platform/protocol/error-codes';
import { decodeProduceRequest, encodeProduceResponse } from 'kafka-platform/protocol/produce';
import {
  decodeInitProducerIdRequest,
  encodeInitProducerIdResponse,
} from 'kafka-platform/protocol/producer-id';
import {
  decodeFetchRequest,
  encodeFetchResponse,
  type KafkaFetchResponsePartitionInput,
} from 'kafka-platform/protocol/fetch';
import {
  decodeListOffsetsRequest,
  encodeListOffsetsResponse,
} from 'kafka-platform/protocol/list-offsets';
import type { Cluster } from '../cluster.js';
import { errorCode, fail, leadershipLost } from '../errors.js';

export async function initProducer(cluster: Cluster, v: number, body: Uint8Array) {
  const req = decodeInitProducerIdRequest(v, body);
  let producerId = -1n;
  let code = 0;
  try {
    if (req.transactionalId !== null)
      fail(codes.unsupportedVersion, 'Transactional producers require transaction coordinator support');
    producerId = BigInt(await cluster.action({ kind: 'allocate' }));
  } catch (e) {
    code = errorCode(e);
  }
  return encodeInitProducerIdResponse(v, {
    throttleTimeMs: 0,
    errorCode: code,
    producerId,
    producerEpoch: code ? -1 : 0,
  });
}

export async function produce(cluster: Cluster, v: number, body: Uint8Array) {
  const request = decodeProduceRequest(v, body, { borrowRecordSets: true });
  let timer: NodeJS.Timeout | undefined;
  // A timed-out append may still commit. Keep its place in the Raft write queue
  // so an idempotent retry observes the original result.
  const deadline =
    request.acks === 0
      ? undefined
      : new Promise<null>((resolve) => {
          timer = setTimeout(() => resolve(null), request.timeoutMs);
        });
  const topics = await Promise.all(
    request.topics.map(async ({ partitions, ...topic }) => ({
      ...topic,
      partitions: await Promise.all(
        partitions.map(async ({ partitionIndex, recordSet }) => {
          let code = 0,
            baseOffset = -1n,
            logStartOffset = -1n;
          try {
            if (request.transactionalId != null)
              fail(codes.invalidTransactionState, 'Transactional request');
            if (!recordSet) fail(codes.invalidRecord, 'Missing record set');
            const ref = topic.topicId === undefined ? topic.name : { topicId: topic.topicId };
            const pending = cluster.append(ref, partitionIndex, recordSet);
            const result = await (deadline ? Promise.race([pending, deadline]) : pending);
            if (!result) fail(codes.requestTimedOut, 'Produce request timed out');
            baseOffset = result.offset;
            logStartOffset = result.start;
          } catch (e) {
            code = errorCode(e);
          }
          return { partitionIndex, errorCode: code, baseOffset, logStartOffset, logAppendTimeMs: -1n };
        }),
      ),
    })),
  ).finally(() => clearTimeout(timer));
  if (request.acks === 0) {
    if (topics.some((t) => t.partitions.some((p) => p.errorCode)))
      fail(codes.invalidRequest, 'Unacknowledged write failed');
    return null;
  }
  return encodeProduceResponse(v, { topics, throttleTimeMs: 0 });
}

export async function listOffsets(cluster: Cluster, v: number, body: Uint8Array) {
  const request = decodeListOffsetsRequest(v, body);
  const topics = await Promise.all(
    request.topics.map(async (t) => ({
      name: t.name,
      partitions: await Promise.all(
        t.partitions.map(async (p) => {
          const { partitionIndex, timestamp, currentLeaderEpoch } = p;
          try {
            const { state, group } = cluster.local(t.name, partitionIndex, currentLeaderEpoch);
            await group.read();
            const term = group.term;
            const found = await state.find(
              group.log,
              timestamp,
              () => group.ready && group.term === term,
            );
            if (!group.ready || group.term !== term) throw leadershipLost();
            return {
              partitionIndex,
              errorCode: 0,
              leaderEpoch: group.term,
              ...found,
            };
          } catch (e) {
            return {
              partitionIndex,
              errorCode: errorCode(e),
              leaderEpoch: -1,
              timestamp: -1n,
              offset: -1n,
            };
          }
        }),
      ),
    })),
  );
  return encodeListOffsetsResponse(v, { throttleTimeMs: 0, topics });
}

export async function fetchRecords(cluster: Cluster, v: number, body: Uint8Array, signal: AbortSignal) {
  const request = decodeFetchRequest(v, body);
  const deadline = performance.now() + Math.min(request.maxWaitMs, 30000);
  const limit = Math.min(request.maxBytes, 32 * 1024 * 1024);
  if (request.sessionId !== 0)
    return encodeFetchResponse(v, [], { errorCode: codes.fetchSessionIdNotFound });
  for (;;) {
    let count = 0;
    let failed = false;
    // Confirm leadership for all requested partitions concurrently, then spend the
    // response byte budget in request order. Capture changes during the read barrier.
    const version = cluster.signal.version;
    const confirmed = await Promise.all(
      request.topics.map(async (t) =>
        Promise.all(
          t.partitions.map(async (p) => {
            try {
              const { group } = cluster.local(t, p.partitionIndex, p.currentLeaderEpoch);
              const term = group.term;
              await group.read();
              return { code: 0, group, term };
            } catch (e) {
              return { code: errorCode(e) };
            }
          }),
        ),
      ),
    );
    const topics = request.topics.map((t, ti) => {
      const partitions: KafkaFetchResponsePartitionInput[] = t.partitions.map((p, pi) => {
        const { partitionIndex, fetchOffset, currentLeaderEpoch } = p;
        let highWatermark = -1n,
          logStartOffset = -1n,
          records: Uint8Array | null = null;
        const barrier = confirmed[ti]![pi]!;
        let code = barrier.code;
        if (!code) {
          try {
            const { state, group } = cluster.local(t, partitionIndex, currentLeaderEpoch);
            if (group !== barrier.group || group.term !== barrier.term)
              fail(codes.notLeaderOrFollower, 'Leadership changed');
            highWatermark = state.end;
            logStartOffset = state.start;
            records = state.fetch(
              group.log,
              fetchOffset,
              Math.min(p.maxBytes, limit - count),
              count === 0,
            );
            count += records.length;
          } catch (e) {
            code = errorCode(e);
          }
        }
        if (code) failed = true;
        return {
          partitionIndex,
          errorCode: code,
          highWatermark,
          lastStableOffset: highWatermark,
          logStartOffset,
          abortedTransactions: null,
          records,
        };
      });
      return { ...t, partitions };
    });
    const remaining = deadline - performance.now();
    if (
      failed ||
      count >= request.minBytes ||
      count >= limit ||
      remaining <= 0 ||
      signal.aborted ||
      cluster.signal.closed
    )
      return encodeFetchResponse(v, topics);
    if (version === cluster.signal.version) await cluster.signal.wait(remaining, signal);
  }
}
