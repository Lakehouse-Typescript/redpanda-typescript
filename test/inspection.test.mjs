import test from 'node:test';
import assert from 'node:assert/strict';
import { KafkaClient } from 'kafka-platform/client';
import {
  decodeOffsetForLeaderEpochResponse,
  encodeOffsetForLeaderEpochRequest,
} from 'kafka-platform/protocol/leader-epoch';
import {
  decodeOffsetDeleteResponseV0,
  encodeOffsetDeleteRequestV0,
} from 'kafka-platform/protocol/offset-admin';
import { decodeOffsetFetchResponse, encodeOffsetFetchRequest } from 'kafka-platform/protocol/offset';
import {
  decodeDescribeProducersResponse,
  encodeDescribeProducersRequest,
} from 'kafka-platform/protocol/describe-producers';
import {
  decodeDescribeClusterResponse,
  encodeDescribeClusterRequest,
} from 'kafka-platform/protocol/describe-cluster';
import { folder, start, request } from './helpers.mjs';

const topic = 'events';

test('producer and epoch queries expose the committed boundary across a leadership change', async (t) => {
  const addr = await start(t, { dataDirectory: await folder(t) });
  const { server } = addr;
  const client = new KafkaClient({ brokers: addr.brokers, idempotent: true });
  try {
    await client.send({
      topic,
      messages: [
        { value: 'a', timestamp: 1234 },
        { value: 'b', timestamp: 5678 },
      ],
    });
  } finally {
    await client.disconnectAsync();
  }
  const initial = server.partitions()[0].leader_epoch;
  await server.close();
  const next = await server.start();
  await server.waitForReady();
  await server.produce({ topic, messages: [{ value: 'c' }] });
  const epoch = server.partitions()[0].leader_epoch;
  assert.ok(epoch > initial);
  const describe = encodeDescribeProducersRequest(0, {
    topics: [{ name: topic, partitionIndexes: [0, 1] }],
  });
  const producers = decodeDescribeProducersResponse(0, await request(next, 61, 0, describe)).topics[0]
    .partitions;
  assert.equal(producers[0].activeProducers.length, 1);
  assert.equal(producers[0].activeProducers[0].lastSequence, 1);
  assert.equal(producers[0].activeProducers[0].lastTimestamp, 5678n);
  assert.equal(producers[1].errorCode, 3);
  const end = async (leaderEpoch, currentLeaderEpoch = epoch) => {
    const req = encodeOffsetForLeaderEpochRequest(4, {
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, currentLeaderEpoch, leaderEpoch }] }],
    });
    return decodeOffsetForLeaderEpochResponse(4, await request(next, 23, 4, req)).topics[0]
      .partitions[0];
  };
  assert.equal((await end(initial)).endOffset, 2n);
  assert.equal((await end(epoch)).endOffset, 3n);
  assert.equal((await end(epoch + 1)).endOffset, -1n);
  assert.equal((await end(epoch, initial)).errorCode, 74);
  assert.equal((await end(epoch, epoch + 1)).errorCode, 75);
  for (const v of [0, 1]) {
    const req = encodeDescribeClusterRequest(v, {});
    const details = decodeDescribeClusterResponse(v, await request(next, 60, v, req));
    assert.equal(details.errorCode, 0);
    assert.equal(details.clusterId, next.clusterId);
    assert.equal(details.brokers[0].port, next.port);
  }
});

test('offset deletion protects active subscriptions, then clears only the requested partition', async (t) => {
  const addr = await start(t, { dataDirectory: await folder(t) });
  const { server } = addr;
  await server.createTopic(topic, { partitions: 2 });
  const groupId = 'pipeline';
  const client = new KafkaClient({ brokers: addr.brokers });
  const c = client.consumer({ groupId, autoOffsetReset: 'earliest', enableAutoCommit: false });
  const remove = async (name = groupId) => {
    const req = encodeOffsetDeleteRequestV0({
      groupId: name,
      topics: [{ name: topic, partitions: [0, 2] }],
    });
    return decodeOffsetDeleteResponseV0(await request(addr, 47, 0, req));
  };
  try {
    assert.equal((await remove('missing')).errorCode, 69);
    await c.subscribe([topic]);
    for (const partition of [0, 1])
      await server.produce({ topic, partition, messages: [{ value: 'event' }] });
    assert.equal((await c.poll()).length, 2);
    await c.commit();
    assert.equal((await remove()).topics[0].partitions[0].errorCode, 86);
  } finally {
    await c.close().finally(() => client.disconnectAsync());
  }
  const removed = await remove();
  assert.deepEqual(
    removed.topics[0].partitions.map((p) => p.errorCode),
    [0, 3],
  );
  await server.close();
  const req = encodeOffsetFetchRequest(7, { groupId, topics: [{ name: topic, partitions: [0, 1] }] });
  const reply = decodeOffsetFetchResponse(7, await request(await server.start(), 9, 7, req));
  assert.deepEqual(
    reply.topics[0].partitions.map((p) => p.committedOffset),
    [-1n, 1n],
  );
});
