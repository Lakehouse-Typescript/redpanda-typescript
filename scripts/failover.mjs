import assert from 'node:assert/strict';
import { KafkaClient } from 'kafka-platform/client';
import { localCluster, eventually } from '../examples/local-cluster.mjs';

const cluster = await localCluster();
const topic = 'events';
const client = new KafkaClient({
  brokers: cluster.brokers(),
  idempotent: true,
  requestTimeoutMs: 5000,
  deliveryTimeoutMs: 25000,
});
try {
  const created = await client.createTopics({
    topics: [{ name: topic, numPartitions: 1, replicationFactor: 3 }],
  });
  assert.equal(created.topics[0].errorCode, 0);
  await eventually(async () => (await cluster.partitions(0))[0]?.in_sync_replicas.length === 3);
  const write = async (i) => {
    const [result] = await client.send({
      topic,
      acks: -1,
      messages: [{ key: 'order', value: 'event-' + i }],
    });
    assert.equal(result.baseOffset, BigInt(i));
  };
  let next = 0;
  for (let round = 0; round < 3; round++) {
    for (let i = 0; i < 20; i++) await write(next++);
    const [current] = await cluster.partitions(0);
    const id = current.leader_id;
    const pending = write(next++);
    await Promise.all([pending, cluster.stop(id, 'SIGKILL')]);
    for (let i = 0; i < 5; i++) await write(next++);
    await cluster.start(id);
    await cluster.ready();
    console.log('Replaced leader ' + id + ' and wrote through offset ' + (next - 1));
  }
  const consumer = client.consumer({
    groupId: 'verify',
    autoOffsetReset: 'earliest',
    fetchMaxWaitMs: 200,
  });
  try {
    await consumer.subscribe([topic]);
    const signal = AbortSignal.timeout(10000);
    let read = 0;
    while (read < next) {
      for (const row of await consumer.poll({ signal })) {
        assert.equal(row.offset, BigInt(read));
        assert.equal(Buffer.from(row.value).toString(), 'event-' + read);
        read++;
      }
    }
    assert.equal(read, next);
    await consumer.commit();
    assert.equal((await cluster.partitions(0))[0].high_watermark, String(read));
    console.log('Verified ' + read + ' unique records across three abrupt leader exits');
  } finally {
    await consumer.close();
  }
} finally {
  await client.disconnectAsync().finally(() => cluster.close());
}
