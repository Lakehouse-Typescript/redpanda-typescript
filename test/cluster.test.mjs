import test from 'node:test';
import assert from 'node:assert/strict';
import { KafkaClient } from 'kafka-platform/client';
import {
  encodeProduceRequest,
  decodeProduceResponse,
  encodeRecordBatch,
} from 'kafka-platform/protocol/produce';
import { encodeFetchRequest, decodeFetchResponse } from 'kafka-platform/protocol/fetch';
import { decodeRecordSet } from 'kafka-platform/protocol/record-batch';
import {
  encodeDeleteRecordsRequestV1,
  decodeDeleteRecordsResponseV1,
} from 'kafka-platform/protocol/admin';
import {
  encodeOffsetCommitRequest,
  decodeOffsetCommitResponse,
  decodeOffsetFetchResponse,
  encodeOffsetFetchRequest,
} from 'kafka-platform/protocol/offset';
import { localCluster, eventually } from '../examples/local-cluster.mjs';
import { request } from './helpers.mjs';

const topic = 'orders';
const values = (records) => records.map((r) => Buffer.from(r.value).toString());

async function fixture(t, partitions = 1) {
  const c = await localCluster();
  t.after(() => c.close());
  const client = new KafkaClient({ brokers: c.brokers() });
  try {
    const response = await client.createTopics({
      topics: [{ name: topic, numPartitions: partitions, replicationFactor: 3 }],
    });
    assert.equal(response.topics[0].errorCode, 0);
  } finally {
    await client.disconnectAsync();
  }
  await eventually(async () => {
    const p = await c.partitions(0);
    return p.length === partitions && p.every((x) => x.in_sync_replicas.length === 3);
  });
  await c.ready();
  const endpoints = c.brokers().map((s) => ({ host: '127.0.0.1', port: Number(s.split(':')[1]) }));
  const at = (node, key, version, body) => request(endpoints[node], key, version, body);
  const write = async (node, value, partition = 0, batchOptions = {}, timeoutMs = 4000) => {
    const body = encodeProduceRequest(9, {
      acks: -1,
      timeoutMs,
      topics: [
        {
          name: topic,
          partitions: [
            {
              partitionIndex: partition,
              records: [],
              recordSet: encodeRecordBatch([{ value }], undefined, batchOptions),
            },
          ],
        },
      ],
    });
    const reply = await at(node, 0, 9, body);
    return decodeProduceResponse(9, reply).topics[0].partitions[0];
  };
  const read = async (node, fetchOffset = 0n) => {
    const body = encodeFetchRequest(12, {
      maxWaitMs: 200,
      minBytes: 1,
      maxBytes: 65536,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, fetchOffset, maxBytes: 65536 }] }],
    });
    const reply = await at(node, 1, 12, body);
    const p = decodeFetchResponse(12, reply).topics[0].partitions[0];
    assert.equal(p.errorCode, 0);
    return values(decodeRecordSet(p.records));
  };
  return { c, at, write, read };
}

test('SIGKILL, simultaneous controller and partition failover, offset recovery and snapshot catch-up', async (t) => {
  const { c, at, write, read } = await fixture(t, 3);
  const initial = await c.partitions(0);
  assert.deepEqual(
    initial.map((p) => p.leader_id),
    [0, 1, 2],
  );
  const leader = initial[0].leader_id;
  const controller = (await c.health(leader)).controller_id;
  assert.equal(leader, controller);
  assert.equal((await write(1, 'wrong broker')).errorCode, 6);
  assert.equal((await write(leader, 'paid')).baseOffset, 0n);
  const producer = { producerId: 22n, producerEpoch: 0, baseSequence: 0 };
  assert.equal((await write(leader, 'packed', 0, producer)).baseOffset, 1n);
  const commit = encodeOffsetCommitRequest(8, {
    groupId: 'sink',
    memberId: '',
    generationId: -1,
    topics: [
      {
        name: topic,
        partitions: [{ partitionIndex: 0, committedOffset: 1n, committedMetadata: 'file-1' }],
      },
    ],
  });
  assert.equal(
    decodeOffsetCommitResponse(8, await at(controller, 8, 8, commit)).topics[0].partitions[0].errorCode,
    0,
  );
  await c.stop(leader, 'SIGKILL');
  const next = await eventually(async () => {
    const [p] = await c.partitions(1);
    const h = await c.health(1);
    return (
      p.leader_id > 0 &&
      h.controller_id > 0 &&
      h.nodes_down.includes(0) && { leader: p.leader_id, controller: h.controller_id }
    );
  });
  assert.equal((await write(next.leader, 'packed', 0, producer)).baseOffset, 1n);
  assert.equal((await write(next.leader, 'shipped')).baseOffset, 2n);
  assert.deepEqual(await read(next.leader), ['paid', 'packed', 'shipped']);
  const offsets = encodeOffsetFetchRequest(7, { groupId: 'sink', topics: null });
  const result = decodeOffsetFetchResponse(7, await at(next.controller, 9, 7, offsets));
  assert.equal(result.topics[0].partitions[0].metadata, 'file-1');
  assert.equal(result.topics[0].partitions[0].committedOffset, 1n);
  const trim = encodeDeleteRecordsRequestV1(
    [{ name: topic, partitions: [{ partitionIndex: 0, offset: 2n }] }],
    5000,
  );
  const deleted = decodeDeleteRecordsResponseV1(await at(next.leader, 21, 1, trim));
  assert.equal(deleted.topics[0].partitions[0].lowWatermark, 2n);
  await c.start(leader);
  await c.ready();
  await eventually(async () => {
    const [p] = await c.partitions(leader);
    return p.log_start_offset === '2' && p.high_watermark === '3' && p.raft_state.baseIndex > 0;
  });
  const url =
    c.urls.get(next.leader) + '/v1/partitions/kafka/orders/0/transfer_leadership?target=' + leader;
  const transfer = await fetch(url, { method: 'POST' });
  assert.equal(transfer.status, 200, await transfer.text());
  await eventually(async () => (await c.partitions(leader))[0].leader_id === leader);
  assert.deepEqual(await read(leader, 2n), ['shipped']);
  assert.equal((await write(leader, 'delivered')).baseOffset, 3n);
  await c.ready();
});

test('one node cannot acknowledge or expose a minority write, and a new majority repairs its suffix', async (t) => {
  const { c, write, read } = await fixture(t);
  const [p] = await c.partitions(0);
  const old = p.leader_id;
  const others = [0, 1, 2].filter((id) => id !== old);
  assert.equal((await write(old, 'committed')).baseOffset, 0n);
  await eventually(async () =>
    (await Promise.all(others.map((i) => c.partitions(i)))).every(([r]) => r.high_watermark === '1'),
  );
  await Promise.all(others.map((id) => c.stop(id, 'SIGKILL')));
  const isolated = await write(old, 'isolated', 0, {}, 100);
  assert.equal(isolated.errorCode, 7);
  assert.equal(isolated.baseOffset, -1n);
  await eventually(async () => (await c.partitions(old))[0].leader_id === -1);
  const [minority] = await c.partitions(old);
  assert.equal(minority.high_watermark, '1');
  assert.equal(minority.leader_id, -1);
  assert.equal((await c.health(old)).is_healthy, false);
  await c.stop(old, 'SIGKILL');
  await Promise.all(others.map((id) => c.start(id)));
  const live = await eventually(async () => {
    const [r] = await c.partitions(others[0]);
    return others.includes(r.leader_id) && r;
  });
  assert.deepEqual(await read(live.leader_id), ['committed']);
  assert.equal((await write(live.leader_id, 'replacement')).baseOffset, 1n);
  await c.start(old);
  await c.ready();
  assert.deepEqual(await read(live.leader_id), ['committed', 'replacement']);
  await eventually(async () => (await c.partitions(old))[0].high_watermark === '2');
  await Promise.all([0, 1, 2].map((id) => c.stop(id, 'SIGKILL')));
  await Promise.all([0, 1, 2].map((id) => c.start(id)));
  await c.ready();
  const [restored] = await c.partitions(0);
  assert.deepEqual(await read(restored.leader_id), ['committed', 'replacement']);
});

test('a late replica installs a controller checkpoint and serves an explicitly placed partition', async (t) => {
  const { c, at } = await fixture(t);
  const controller = (await c.health(0)).controller_id;
  const late = (controller + 2) % 3;
  const follower = (controller + 1) % 3;
  await c.stop(late, 'SIGKILL');
  const offsets = encodeOffsetFetchRequest(7, { groupId: 'archive', topics: null });
  const send = async (index) => {
    const command = encodeOffsetCommitRequest(8, {
      groupId: 'archive',
      memberId: '',
      generationId: -1,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, committedOffset: BigInt(index) }] }],
    });
    const result = decodeOffsetCommitResponse(8, await at(controller, 8, 8, command));
    assert.equal(result.topics[0].partitions[0].errorCode, 0);
  };
  for (let i = 0; i < 135; i++) await send(i);
  const client = new KafkaClient({ brokers: c.brokers() });
  try {
    const result = await client.createTopics({
      topics: [{ name: 'sparse', assignments: [{ partitionIndex: 0, brokerIds: [late] }] }],
    });
    assert.equal(result.topics[0].errorCode, 0);
  } finally {
    await client.disconnectAsync();
  }
  await c.start(late);
  await c.ready();
  await eventually(async () => {
    const sparse = (await c.partitions(follower)).find((p) => p.topic === 'sparse');
    return sparse?.leader_id === late;
  });
  const sparse = (await c.partitions(late)).find((p) => p.topic === 'sparse');
  assert.equal(sparse.raft_state.role, 'leader');
  const transfer = await fetch(
    c.urls.get(controller) + '/v1/raft/0/transfer_leadership?target=' + late,
    { method: 'POST' },
  );
  assert.equal(transfer.status, 200, await transfer.text());
  await eventually(async () => (await c.health(late)).controller_id === late);
  const result = decodeOffsetFetchResponse(7, await at(late, 9, 7, offsets));
  assert.equal(result.topics[0].partitions[0].committedOffset, 134n);
  const producer = new KafkaClient({ brokers: [c.brokers()[0]] });
  try {
    const [ack] = await producer.send({ topic: 'sparse', messages: [{ value: 'recovered' }] });
    assert.equal(ack.baseOffset, 0n);
  } finally {
    await producer.disconnectAsync();
  }
});
