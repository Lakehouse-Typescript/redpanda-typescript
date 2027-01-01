import test from 'node:test';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import kafkaJS from 'kafkajs';
const { Kafka, logLevel, CompressionTypes, ConfigResourceTypes } = kafkaJS;
import { KafkaClient } from 'kafka-platform/client';
import {
  decodeApiVersionsResponseBody,
  encodeApiVersionsRequestBodyV3,
} from 'kafka-platform/protocol/api-versions';
import { encodeMetadataRequest, decodeMetadataResponse } from 'kafka-platform/protocol/metadata';
import { encodeFetchRequest, decodeFetchResponse } from 'kafka-platform/protocol/fetch';
import {
  encodeIncrementalAlterConfigsRequest,
  decodeIncrementalAlterConfigsResponse,
} from 'kafka-platform/protocol/configs';
import { decodeRecordSet } from 'kafka-platform/protocol/record-batch';
import {
  encodeRequestFrame,
  KafkaFrameDecoder,
  decodeResponseBody,
} from 'kafka-platform/protocol/frame';
import { encodeProduceRequest } from 'kafka-platform/protocol/produce';
import { start, folder, request } from './helpers.mjs';
import { eventually } from '../examples/local-cluster.mjs';

const topic = 'events';
function kafka(brokers) {
  return new Kafka({
    brokers,
    clientId: 'clients',
    logLevel: logLevel.NOTHING,
    retry: { retries: 2, initialRetryTime: 50 },
  });
}

test('KafkaJS admin creates, configures, expands, truncates and deletes a topic', async (t) => {
  const addr = await start(t);
  const admin = kafka(addr.brokers).admin();
  await admin.connect();
  try {
    const topics = [
      {
        topic,
        numPartitions: 1,
        replicationFactor: 1,
        configEntries: [{ name: 'retention.ms', value: '60000' }],
      },
    ];
    await admin.createTopics({ topics, validateOnly: true, waitForLeaders: false });
    assert.deepEqual(await admin.listTopics(), []);
    assert.equal(await admin.createTopics({ topics }), true);
    assert.deepEqual(await admin.listTopics(), [topic]);
    const resource = { type: ConfigResourceTypes.TOPIC, name: topic };
    async function retention() {
      const result = await admin.describeConfigs({ resources: [resource] });
      return result.resources[0].configEntries.find((entry) => entry.configName === 'retention.ms')
        .configValue;
    }
    assert.equal(await retention(), '60000');
    await admin.alterConfigs({
      resources: [{ ...resource, configEntries: [{ name: 'retention.ms', value: '50000' }] }],
    });
    assert.equal(await retention(), '50000');
    const req = encodeIncrementalAlterConfigsRequest(1, {
      validateOnly: false,
      resources: [
        {
          resourceName: topic,
          resourceType: 2,
          configs: [{ name: 'retention.ms', operation: 1, value: null }],
        },
      ],
    });
    const result = decodeIncrementalAlterConfigsResponse(1, await request(addr, 44, 1, req));
    assert.equal(result.responses[0].errorCode, 0);
    assert.equal(await retention(), '-1');
    await admin.createPartitions({ topicPartitions: [{ topic, count: 2 }] });
    assert.equal((await admin.fetchTopicMetadata({ topics: [topic] })).topics[0].partitions.length, 2);
    await addr.server.produce({ topic, messages: [{ value: 'a' }, { value: 'b' }] });
    await admin.deleteTopicRecords({ topic, partitions: [{ partition: 0, offset: '1' }] });
    assert.deepEqual(
      (await admin.fetchTopicOffsets(topic)).map((p) => [p.low, p.high]),
      [
        ['1', '2'],
        ['0', '0'],
      ],
    );
    await admin.deleteTopics({ topics: [topic] });
    assert.deepEqual(await admin.listTopics(), []);
  } finally {
    await admin.disconnect();
  }
});

test('KafkaJS and kafka-platform exchange compressed records and resume a group across restart', async (t) => {
  const { server, brokers } = await start(t, { dataDirectory: await folder(t) });
  const k = kafka(brokers);
  const p = k.producer({ idempotent: true, maxInFlightRequests: 1 });
  await p.connect();
  try {
    await p.send({
      topic,
      acks: -1,
      compression: CompressionTypes.GZIP,
      messages: [
        { key: 'a', value: 'first', headers: { event: '1' } },
        { key: 'b', value: 'second' },
      ],
    });
  } finally {
    await p.disconnect();
  }
  const read = async () => {
    const api = new KafkaClient({ brokers: (await server.start()).brokers });
    const c = api.consumer({ groupId: 'sink', autoOffsetReset: 'earliest' });
    try {
      await c.subscribe([topic]);
      const rows = await c.poll({ signal: AbortSignal.timeout(3000) });
      await c.commit();
      return rows;
    } finally {
      await c.close().finally(() => api.disconnectAsync());
    }
  };
  const page = await read();
  assert.deepEqual(
    page.map((r) => r.offset),
    [0n, 1n],
  );
  assert.equal(Buffer.from(page[0].headers[0].value).toString(), '1');
  await server.close();
  await server.start();
  await server.produce({ topic, messages: [{ value: 'third' }] });
  assert.deepEqual(
    (await read()).map((r) => r.offset),
    [2n],
  );
  await server.deleteTopic(topic);
  await server.produce({ topic, messages: [{ value: 'replacement' }] });
  assert.deepEqual(
    (await read()).map((r) => r.offset),
    [0n],
  );
});

test('KafkaJS classic consumers rebalance, commit, leave and delete the group', async (t) => {
  const { server, brokers } = await start(t);
  await server.createTopic(topic, { partitions: 2 });
  const k = kafka(brokers),
    groupId = 'two-readers';
  const admin = k.admin();
  const members = [0, 1].map(() =>
    k.consumer({
      groupId,
      sessionTimeout: 6000,
      heartbeatInterval: 300,
      maxWaitTimeInMs: 100,
      rebalanceTimeout: 10000,
    }),
  );
  const seen = [];
  await admin.connect();
  try {
    for (const [i, c] of members.entries()) {
      await c.connect();
      await c.subscribe({ topic, fromBeginning: true });
      await c.run({
        eachMessage: async ({ partition, message }) => {
          seen.push([i, partition, message.offset]);
        },
      });
    }
    const group = async () => (await admin.describeGroups([groupId])).groups[0];
    await eventually(async () => {
      const g = await group();
      return g.state === 'Stable' && g.members.length === 2;
    });
    for (const partition of [0, 1])
      await server.produce({ topic, partition, messages: [{ value: 'event' }] });
    await eventually(() => seen.length >= 2);
    assert.equal(new Set(seen.map((a) => a[0])).size, 2);
    assert.equal(new Set(seen.map((a) => a[1])).size, 2);
    await eventually(async () =>
      (await admin.fetchOffsets({ groupId, topics: [topic] }))[0].partitions.every(
        (p) => p.offset === '1',
      ),
    );
    await members[1].disconnect();
    await eventually(async () => {
      const g = await group();
      return g.state === 'Stable' && g.members.length === 1;
    });
    await server.produce({ topic, partition: 1, messages: [{ value: 'last' }] });
    await eventually(() => seen.some(([id, part, offset]) => id === 0 && part === 1 && offset === '1'));
    await members[0].disconnect();
    assert.ok((await admin.listGroups()).groups.some((g) => g.groupId === groupId));
    await admin.deleteGroups([groupId]);
    assert.deepEqual((await admin.listGroups()).groups, []);
  } finally {
    await Promise.allSettled(members.map((c) => c.disconnect()));
    await admin.disconnect();
  }
});

test('flexible headers, fragmented frames and all advertised metadata versions', async (t) => {
  const addr = await start(t, { autoCreateTopics: false });
  const { id } = await addr.server.createTopic(topic);
  for (let v = 0; v <= 4; v++) {
    const response = await request(
      addr,
      18,
      v,
      v >= 3 ? encodeApiVersionsRequestBodyV3() : Buffer.alloc(0),
      true,
    );
    const apis = decodeApiVersionsResponseBody(v, response);
    assert.equal(apis.errorCode, 0);
    assert.ok(apis.versions.some((r) => r.apiKey === 0 && r.minVersion === 3));
  }
  for (let v = 0; v <= 12; v++) {
    const response = await request(addr, 3, v, encodeMetadataRequest(v, [topic, 'absent'], false));
    const meta = decodeMetadataResponse(v, response);
    assert.equal(meta.topics[0].partitions[0].leaderId, 0);
    assert.equal(meta.topics[1].errorCode, 3);
  }
  const bytes = await request(addr, 3, 12, encodeMetadataRequest(12, [{ name: null, topicId: id }]));
  assert.equal(decodeMetadataResponse(12, bytes).topics[0].name, topic);
});

test('fetch waits for committed bytes, preserves acks=0 framing and handles out-of-range errors', async (t) => {
  const addr = await start(t);
  await addr.server.createTopic(topic);
  const fetchAt = async (fetchOffset) => {
    const req = encodeFetchRequest(12, {
      maxWaitMs: 2000,
      minBytes: 1,
      maxBytes: 65536,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, fetchOffset, maxBytes: 65536 }] }],
    });
    const reply = await request(addr, 1, 12, req);
    return decodeFetchResponse(12, reply).topics[0].partitions[0];
  };
  const waiting = fetchAt(0n);
  await delay(50);
  const socket = connect(addr.port, addr.host);
  try {
    await once(socket, 'connect');
    const produce = encodeProduceRequest(3, {
      acks: 0,
      timeoutMs: 1000,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, records: [{ value: 'ready' }] }] }],
    });
    socket.write(
      Buffer.concat([
        encodeRequestFrame({ apiKey: 0, apiVersion: 3, clientId: null, correlationId: 90 }, produce),
        encodeRequestFrame(
          { apiKey: 18, apiVersion: 0, clientId: null, correlationId: 91 },
          Buffer.alloc(0),
        ),
      ]),
    );
    const decoder = new KafkaFrameDecoder();
    const [frame] = decoder.push((await once(socket, 'data'))[0]);
    assert.equal(decodeApiVersionsResponseBody(0, decodeResponseBody(frame, 91, 0)).errorCode, 0);
  } finally {
    socket.destroy();
  }
  const page = await waiting;
  assert.equal(page.highWatermark, 1n);
  assert.equal(Buffer.from(decodeRecordSet(page.records)[0].value).toString(), 'ready');
  assert.equal((await fetchAt(2n)).errorCode, 1);
});

test('oversized and invalid frames only close the offending connection', async (t) => {
  const addr = await start(t);
  for (const data of ['ffffffff', '7fffffff', '000000020000']) {
    const s = connect(addr.port, addr.host);
    await once(s, 'connect');
    s.write(Buffer.from(data, 'hex'));
    await once(s, 'close');
  }
  assert.equal(
    decodeApiVersionsResponseBody(0, await request(addr, 18, 0, Buffer.alloc(0))).errorCode,
    0,
  );
});
