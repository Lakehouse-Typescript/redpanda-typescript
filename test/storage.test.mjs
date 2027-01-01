import assert from 'node:assert/strict';
import test from 'node:test';
import { createRedpandaServer, RedpandaError } from 'redpanda-typescript';
import {
  encodeRecordBatch,
  encodeProduceRequest,
  decodeProduceResponse,
} from 'kafka-platform/protocol/produce';
import {
  encodeListOffsetsRequest,
  decodeListOffsetsResponse,
} from 'kafka-platform/protocol/list-offsets';
import { eventually } from '../examples/local-cluster.mjs';
import { folder, start, request } from './helpers.mjs';

const topic = 'events';
const messages = Array.from({ length: 5 }, (_, i) => ({
  key: 'K',
  value: String(i),
  timestamp: 1000 + 100 * i,
}));
const values = (page) => page.records.map((r) => Buffer.from(r.value).toString());

test('concurrent appends are ordered per partition and copied across the public API', async (t) => {
  const { server } = await start(t);
  const created = await server.createTopic(topic, { partitions: 2 });
  created.replicas.length = 0;
  const calls = Array.from({ length: 40 }, (_, i) =>
    server.produce({ topic, partition: i % 2, messages: [{ value: String(i) }] }),
  );
  const result = await Promise.all(calls);
  for (const [i, ack] of result.entries()) assert.equal(ack.baseOffset, BigInt(Math.floor(i / 2)));
  for (const partition of [0, 1]) {
    let offset = 0n;
    const records = [];
    while (offset < 20n) {
      const page = await server.fetch({ topic, partition, offset, maxRecords: 3 });
      assert.equal(page.highWatermark, 20n);
      records.push(...values(page));
      offset = page.nextOffset;
    }
    assert.deepEqual(
      records,
      Array.from({ length: 20 }, (_, i) => String(i * 2 + partition)),
    );
  }
  assert.deepEqual((await server.fetch({ topic, offset: 20n })).records, []);
  await assert.rejects(server.fetch({ topic, offset: 21n }), { code: 1 });
  await assert.rejects(server.fetch({ topic, partition: 2 }), { code: 3 });
  await assert.rejects(server.fetch({ topic, maxRecords: 0 }), RangeError);
});

for (const compression of ['none', 'gzip', 'snappy', 'lz4', 'zstd']) {
  test(compression + ' preserves headers, tombstones, binary keys and a mid-batch cursor', async (t) => {
    const { server } = await start(t);
    const binary = Uint8Array.of(0, 255, 1);
    await server.produce({
      topic,
      compression,
      messages: [
        ...messages,
        {
          key: binary,
          value: null,
          headers: [
            { key: 'a', value: null },
            { key: 'a', value: binary },
          ],
        },
      ],
    });
    const page = await server.fetch({ topic, offset: 3n, maxBytes: 1 });
    assert.deepEqual(
      page.records.map((r) => r.offset),
      [3n, 4n, 5n],
    );
    assert.deepEqual(page.records[2].key, binary);
    assert.equal(page.records[2].value, null);
    assert.deepEqual(page.records[2].headers, [
      { key: 'a', value: null },
      { key: 'a', value: binary },
    ]);
    assert.equal(page.records[0].timestamp, 1300n);
    assert.equal(page.nextOffset, 6n);
  });
}

test('retained offsets and the original cluster identity survive repeated restarts', async (t) => {
  const dataDirectory = await folder(t);
  const { server, clusterId } = await start(t, { dataDirectory });
  await server.produce({ topic, messages, compression: 'gzip' });
  await server.produce({ topic, messages });
  await server.deleteRecords(topic, 0, 3n);
  assert.deepEqual(values(await server.fetch({ topic, maxRecords: 3 })), ['3', '4', '0']);
  await assert.rejects(server.fetch({ topic, offset: 2n }), { code: 1 });
  await server.deleteRecords(topic, 0, 7n);
  await server.close();
  assert.equal((await server.start()).clusterId, clusterId);
  const after = await server.fetch({ topic });
  assert.equal(after.logStartOffset, 7n);
  assert.deepEqual(values(after), ['2', '3', '4']);
  assert.ok(server.partitions()[0].raft_state.baseIndex > 0);
  assert.equal(await server.deleteRecords(topic, 0, -1n), 10n);
  await server.close();
  await server.start();
  assert.equal((await server.produce({ topic, messages })).baseOffset, 10n);
  assert.equal((await server.fetch({ topic })).nextOffset, 15n);
  await assert.rejects(server.deleteRecords(topic, 0, 16n), { code: 1 });
});

test('idempotent retries, invalid sequences, CRC and epoch fencing survive log reclamation', async (t) => {
  const dataDirectory = await folder(t);
  const { server } = await start(t, { dataDirectory });
  await server.createTopic(topic);
  const batch = (first, epoch = 0) =>
    encodeRecordBatch(messages, undefined, {
      producerId: 5n,
      producerEpoch: epoch,
      baseSequence: first,
    });
  async function send(recordSet, acks = -1) {
    const body = encodeProduceRequest(9, {
      acks,
      timeoutMs: 1000,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, records: [], recordSet }] }],
    });
    const reply = await request(await server.start(), 0, 9, body);
    return decodeProduceResponse(9, reply).topics[0].partitions[0];
  }
  const bad = batch(0);
  bad[bad.length - 1] ^= 1;
  assert.equal((await send(bad)).errorCode, 2);
  assert.equal((await send(batch(0))).baseOffset, 0n);
  assert.equal((await send(batch(0))).baseOffset, 0n);
  assert.equal((await send(batch(8))).errorCode, 45);
  const pair = Buffer.concat([batch(5), batch(10)]);
  assert.equal((await send(pair)).baseOffset, 5n);
  assert.equal((await send(pair)).baseOffset, 5n);
  assert.equal((await server.fetch({ topic })).highWatermark, 15n);
  await server.deleteRecords(topic, 0, 15n);
  await server.close();
  assert.equal((await send(pair)).baseOffset, 5n);
  assert.equal((await send(batch(15))).baseOffset, 15n);
  assert.equal((await send(batch(0, 1))).baseOffset, 20n);
  assert.equal((await send(batch(20))).errorCode, 47);
  assert.equal((await server.fetch({ topic })).highWatermark, 25n);
});

test('timestamp lookup finds records inside compressed batches and respects trims', async (t) => {
  const addr = await start(t);
  const { server } = addr;
  await server.produce({ topic, messages, compression: 'snappy' });
  async function lookup(timestamp) {
    const body = encodeListOffsetsRequest(7, {
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, timestamp }] }],
    });
    const reply = await request(addr, 2, 7, body);
    return decodeListOffsetsResponse(7, reply).topics[0].partitions[0];
  }
  assert.equal((await lookup(1101n)).offset, 2n);
  assert.equal((await lookup(-3n)).timestamp, 1400n);
  assert.equal((await lookup(1401n)).offset, -1n);
  await server.deleteRecords(topic, 0, 3n);
  assert.equal((await lookup(900n)).offset, 3n);
  assert.equal((await lookup(-2n)).offset, 3n);
  assert.equal((await lookup(-1n)).offset, 5n);
});

test('byte and time retention are driven by replicated trim commands', async (t) => {
  const { server } = await start(t);
  for (const key of ['retention.ms', 'retention.bytes']) {
    await server.createTopic(key, { configs: { [key]: '0' } });
    await server.produce({ topic: key, messages });
  }
  await eventually(() => server.partitions().every((p) => p.log_start_offset === '5'));
  for (const p of server.partitions()) {
    assert.equal(p.high_watermark, '5');
    assert.ok(p.raft_state.baseIndex > 0);
  }
});

test('validates topic settings, preserves data directory ownership and releases failed listeners', async (t) => {
  const dataDirectory = await folder(t);
  const { server, port } = await start(t, { dataDirectory, autoCreateTopics: false });
  await assert.rejects(server.produce({ topic, messages }), { code: 3 });
  for (const [name, opts, code] of [
    ['..', {}, 17],
    [topic, { partitions: 0 }, 37],
    [topic, { replicationFactor: 2 }, 38],
    [topic, { configs: { 'cleanup.policy': 'other' } }, 40],
    [topic, { assignments: [[9]] }, 39],
  ]) {
    await assert.rejects(
      server.createTopic(name, opts),
      (e) => e instanceof RedpandaError && e.code === code,
    );
  }
  await server.createTopic(topic, { configs: { 'max.message.bytes': '61' } });
  await assert.rejects(server.produce({ topic, messages }), { code: 10 });
  await assert.rejects(server.createTopic(topic), { code: 36 });
  await assert.rejects(createRedpandaServer({ dataDirectory }).start(), /locked/);
  const other = createRedpandaServer({ port });
  await assert.rejects(other.start(), { code: 'EADDRINUSE' });
  await Promise.all([server.close(), server.close()]);
  await assert.rejects(
    createRedpandaServer({ dataDirectory, nodeId: 7 }).start(),
    /different cluster or node/,
  );
  await assert.rejects(
    createRedpandaServer({ dataDirectory, clusterId: 'other' }).start(),
    /different cluster or node/,
  );
  await other.start();
  await other.close();
});

test('topic recreation gets an independent log and controller checkpoints restore all topics', async (t) => {
  const { server } = await start(t, { dataDirectory: await folder(t) });
  const old = await server.createTopic(topic);
  await server.produce({ topic, messages });
  await server.deleteTopic(topic);
  const fresh = await server.createTopic(topic);
  assert.notEqual(fresh.id, old.id);
  for (let i = 0; i < 64; i++) {
    await server.createTopic('temporary');
    await server.deleteTopic('temporary');
  }
  await server.close();
  await server.start();
  assert.equal((await server.fetch({ topic })).highWatermark, 0n);
  assert.equal(server.partitions()[0].raft_group_id, fresh.groups[0]);
});

test('retained bytes and timestamp maxima survive a partially trimmed checkpoint', async (t) => {
  const dir = await folder(t);
  const { server } = await start(t, { dataDirectory: dir });
  await server.produce({ topic, messages, compression: 'gzip' });
  await server.produce({
    topic,
    messages: [
      { value: 'old', timestamp: 9000 },
      { value: 'new', timestamp: 42 },
    ],
    compression: 'gzip',
  });
  await server.deleteRecords(topic, 0, 6n);
  await server.close();
  await server.start();
  const {
    state,
    group: { log },
  } = server.cluster.local(topic, 0);
  assert.equal(state.retentionCut(log, -1, 0), 7n);
  assert.equal(state.retentionCut(log, -1, 999999), 6n);
  assert.deepEqual(await state.find(log, -3n), { offset: 6n, timestamp: 42n });
  assert.deepEqual(await state.find(log, 100n), { offset: -1n, timestamp: -1n });
});
