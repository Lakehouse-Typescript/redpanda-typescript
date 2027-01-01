import assert from 'node:assert/strict';
import test from 'node:test';
import * as codes from 'kafka-platform/protocol/error-codes';
import { decodeApiVersionsResponseBody } from 'kafka-platform/protocol/api-versions';
import { decodeFetchResponse, encodeFetchRequest } from 'kafka-platform/protocol/fetch';
import {
  decodeOffsetCommitResponse,
  decodeOffsetFetchResponse,
  encodeOffsetCommitRequest,
  encodeOffsetFetchRequest,
} from 'kafka-platform/protocol/offset';
import { decodeProduceResponse, encodeProduceRequest } from 'kafka-platform/protocol/produce';
import { decodeRecordSet } from 'kafka-platform/protocol/record-batch';
import { eventually, localMembers } from '../examples/local-cluster.mjs';
import { folder, request, start } from './helpers.mjs';

const name = 'orders';
const groupId = 'loader';

async function write(addr, topicId, version = 13) {
  const body = encodeProduceRequest(version, {
    acks: -1,
    timeoutMs: 2000,
    topics: [{ name, topicId, partitions: [{ partitionIndex: 0, records: [{ value: 'paid' }] }] }],
  });
  const result = decodeProduceResponse(version, await request(addr, 0, version, body)).topics[0];
  if (version >= 13) assert.equal(result.topicId, topicId);
  return result.partitions[0];
}

async function read(addr, topicId, version = 18, fetchOffset = 0n) {
  const body = encodeFetchRequest(version, {
    maxWaitMs: 3000,
    minBytes: 1,
    maxBytes: 65536,
    topics: [{ name: null, topicId, partitions: [{ partitionIndex: 0, fetchOffset, maxBytes: 65536 }] }],
  });
  const result = decodeFetchResponse(version, await request(addr, 1, version, body)).topics[0];
  assert.equal(result.topicId, topicId);
  return result.partitions[0];
}

async function commit(addr, topicId, committedOffset) {
  const body = encodeOffsetCommitRequest(10, {
    groupId,
    memberId: '',
    generationId: -1,
    topics: [
      { topicId, partitions: [{ partitionIndex: 0, committedOffset, committedMetadata: 'receipt' }] },
    ],
  });
  const result = decodeOffsetCommitResponse(10, await request(addr, 8, 10, body)).topics[0];
  assert.equal(result.topicId, topicId);
  return result.partitions[0];
}

async function positions(addr, ids) {
  const topics = ids?.map((topicId) => ({ topicId, partitions: [0] })) ?? null;
  const body = encodeOffsetFetchRequest(10, { groups: [{ groupId, topics }] });
  const group = decodeOffsetFetchResponse(10, await request(addr, 9, 10, body)).groups[0];
  assert.equal(group.errorCode, 0);
  return group.topics.map(({ topicId, partitions: [p] }) => [
    topicId,
    p.errorCode,
    p.committedOffset,
    p.metadata,
  ]);
}

test('Kafka clients negotiate topic IDs and resolve them after a controller checkpoint', async (t) => {
  const addr = await start(t, { dataDirectory: await folder(t) });
  const { server } = addr;
  const versions = decodeApiVersionsResponseBody(
    0,
    await request(addr, 18, 0, Buffer.alloc(0)),
  ).versions;
  for (const [key, max] of [
    [0, 13],
    [1, 18],
    [8, 10],
    [9, 10],
  ])
    assert.equal(versions.find((r) => r.apiKey === key).maxVersion, max);
  const { id } = await server.createTopic(name);
  assert.equal((await write(addr, id, 12)).baseOffset, 0n);
  assert.equal((await write(addr, id)).baseOffset, 1n);
  for (let v = 13; v <= 18; v++) {
    const page = await read(addr, id, v);
    assert.equal(page.errorCode, 0);
    assert.equal(page.highWatermark, 2n);
    assert.deepEqual(
      decodeRecordSet(page.records).map((r) => r.offset),
      [0n, 1n],
    );
  }
  assert.equal((await commit(addr, id, 2n)).errorCode, 0);
  for (let i = 0; i < 64; i++) {
    await server.createTopic('temporary');
    await server.deleteTopic('temporary');
  }
  await server.close();
  const reopened = await server.start();
  assert.equal((await server.describeTopic(name)).id, id);
  assert.deepEqual(await positions(reopened), [[id, 0, 2n, 'receipt']]);
  assert.equal((await write(reopened, id)).baseOffset, 2n);
  assert.equal((await read(reopened, id)).highWatermark, 3n);
});

test('old topic IDs cannot read, write or commit against a replacement topic', async (t) => {
  const addr = await start(t);
  const { server } = addr;
  const { id } = await server.createTopic(name);
  await write(addr, id);
  await commit(addr, id, 1n);
  const waiting = read(addr, id, 18, 1n);
  await eventually(async () => {
    const metrics = await (await fetch(addr.adminUrl + '/metrics')).text();
    return /^redpanda_kafka_requests_total 3$/m.test(metrics);
  });
  await server.deleteTopic(name);
  const replacement = await server.createTopic(name);
  assert.equal((await waiting).errorCode, codes.unknownTopicId);
  assert.equal((await write(addr, id)).errorCode, codes.unknownTopicId);
  assert.equal((await write(addr, replacement.id)).baseOffset, 0n);
  assert.equal((await read(addr, id)).errorCode, codes.unknownTopicId);
  assert.equal((await commit(addr, replacement.id, 1n)).errorCode, 0);
  assert.equal((await commit(addr, id, 2n)).errorCode, codes.unknownTopicId);
  assert.deepEqual(await positions(addr, [id, replacement.id]), [
    [id, codes.unknownTopicId, -1n, null],
    [replacement.id, 0, 1n, 'receipt'],
  ]);
  assert.deepEqual(await positions(addr), [[replacement.id, 0, 1n, 'receipt']]);
});

test('embedded requests can pin a topic generation, including with automatic creation enabled', async (t) => {
  const { server } = await start(t);
  await assert.rejects(server.describeTopic(name), { code: codes.unknownTopicOrPartition });
  const { id } = await server.createTopic(name);
  const copy = await server.describeTopic(name);
  copy.replicas[0].length = 0;
  copy.configs['retention.ms'] = '0';
  const current = await server.describeTopic(name);
  assert.deepEqual(current.replicas, [[0]]);
  assert.deepEqual(current.configs, {});
  const ref = { topic: name, topicId: id };
  const messages = [{ value: 'original' }];
  assert.equal((await server.produce({ ...ref, messages })).baseOffset, 0n);
  assert.equal((await server.fetch(ref)).highWatermark, 1n);
  const other = { ...ref, topic: 'other' };
  await assert.rejects(server.produce({ ...other, messages }), { code: codes.inconsistentTopicId });
  await assert.rejects(server.fetch(other), { code: codes.inconsistentTopicId });
  await server.deleteTopic(name);
  await assert.rejects(server.produce({ ...ref, messages }), { code: codes.unknownTopicId });
  assert.deepEqual(server.partitions(), []);
  const replacement = await server.createTopic(name);
  assert.equal((await server.describeTopic(name)).id, replacement.id);
  await assert.rejects(server.produce({ ...ref, messages }), { code: codes.unknownTopicId });
  await assert.rejects(server.fetch(ref), { code: codes.unknownTopicId });
  assert.equal((await server.fetch({ ...ref, topicId: replacement.id })).highWatermark, 0n);
});

test('any embedded broker can read committed topic metadata from the controller', async (t) => {
  const members = await localMembers();
  const nodes = await Promise.all(
    members.map(async ({ nodeId }) =>
      start(t, {
        members,
        nodeId,
        clusterId: 'describe',
        dataDirectory: await folder(t),
      }),
    ),
  );
  await Promise.all(nodes.map(({ server }) => server.waitForReady()));
  const leader = nodes[0].server.health().controller_id;
  const follower = nodes.find(({ nodeId }) => nodeId !== leader).server;
  await assert.rejects(follower.describeTopic(name), { code: codes.unknownTopicOrPartition });
  const created = await follower.createTopic(name, { partitions: 2 });
  const copies = await Promise.all(nodes.map(({ server }) => server.describeTopic(name)));
  for (const copy of copies) assert.deepEqual(copy, created);
  copies[0].replicas[0].pop();
  assert.deepEqual(await follower.describeTopic(name), created);
  await nodes[leader].server.deleteTopic(name);
  await assert.rejects(follower.describeTopic(name), { code: codes.unknownTopicOrPartition });
});

test('forwarded deletion waits for the controller index when the local creation is still pending', async (t) => {
  const members = await localMembers();
  const nodes = await Promise.all(
    members.map(async ({ nodeId }) =>
      start(t, { members, nodeId, clusterId: 'lag', dataDirectory: await folder(t) }),
    ),
  );
  await Promise.all(nodes.map((n) => n.server.waitForReady()));
  const leader = nodes[0].server.health().controller_id;
  const follower = nodes.find((n) => n.nodeId !== leader).server;
  const group = follower.cluster.control;
  const receive = group.receive.bind(group);
  let lag = true;
  t.mock.method(group, 'receive', (from, rpc) =>
    lag && rpc.kind === 'append' ? { ok: false, term: group.term } : receive(from, rpc),
  );
  await nodes[leader].server.cluster.action({ kind: 'create', name, options: {} });
  assert.equal(follower.cluster.controller.topics.has(name), false);
  const deletion = follower.deleteTopic(name);
  await eventually(() => !nodes[leader].server.cluster.controller.topics.has(name));
  lag = false;
  await deletion;
  assert.equal(follower.cluster.controller.topics.has(name), false);
  assert.ok(group.log.committed >= nodes[leader].server.cluster.control.log.committed);
});
