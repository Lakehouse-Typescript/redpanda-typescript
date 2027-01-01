import assert from 'node:assert/strict';
import { KafkaClient } from 'kafka-platform/client';
import { localCluster, eventually } from './local-cluster.mjs';

const cluster = await localCluster();
const topic = 'orders';
let client = new KafkaClient({ brokers: cluster.brokers() });
try {
  await client.createTopics({ topics: [{ name: topic, numPartitions: 1, replicationFactor: 3 }] });
  const leader = await eventually(async () => {
    const [p] = await cluster.partitions(0);
    return p?.in_sync_replicas.length === 3 && p;
  });
  await client.send({ topic, messages: [{ key: 'order-42', value: 'paid' }], acks: -1 });
  await client.disconnectAsync();
  console.log('Stopping leader ' + leader.leader_id + ' after the first commit');
  await cluster.stop(leader.leader_id, 'SIGKILL');
  const live = (leader.leader_id + 1) % 3;
  const next = await eventually(async () => {
    const [p] = await cluster.partitions(live);
    const status = await cluster.health(live);
    return (
      status.controller_id >= 0 &&
      status.controller_id !== leader.leader_id &&
      p.leader_id >= 0 &&
      p.leader_id !== leader.leader_id &&
      p
    );
  });
  client = new KafkaClient({ brokers: cluster.brokers() });
  await client.send({ topic, messages: [{ key: 'order-42', value: 'shipped' }], acks: -1 });
  const consumer = client.consumer({ groupId: 'shipping', autoOffsetReset: 'earliest' });
  try {
    await consumer.subscribe([topic]);
    const records = await consumer.poll({ signal: AbortSignal.timeout(5000) });
    const events = records.map((r) => Buffer.from(r.value).toString());
    assert.deepEqual(events, ['paid', 'shipped']);
    await consumer.commit();
    console.log('Leader ' + next.leader_id + ' returned ' + events.join(', '));
  } finally {
    await consumer.close();
  }
  await cluster.start(leader.leader_id);
  await cluster.ready();
  console.log('All three replicas caught up');
} finally {
  await client.disconnectAsync().finally(() => cluster.close());
}
