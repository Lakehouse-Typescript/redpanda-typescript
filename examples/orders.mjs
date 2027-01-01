// Run `npm run demo` from the repository root.

import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createRedpandaServer } from 'redpanda-typescript';
import { KafkaClient } from 'kafka-platform/client';

const dataDirectory = await mkdtemp(join(tmpdir(), 'orders-'));
const server = createRedpandaServer({ dataDirectory });
const topic = 'orders';
async function deliver(value) {
  const { brokers } = await server.start();
  const client = new KafkaClient({ brokers });
  const reader = client.consumer({ groupId: 'receipts', autoOffsetReset: 'earliest' });
  try {
    await client.send({ topic, messages: [{ key: 'order-42', value }] });
    await reader.subscribe([topic]);
    const records = await reader.poll({ signal: AbortSignal.timeout(5000) });
    assert.equal(records.length, 1);
    const [record] = records;
    assert.equal(Buffer.from(record.value).toString(), value);
    await reader.commit();
    console.log('Committed ' + value + ' at offset ' + record.offset);
    return record.offset;
  } finally {
    await reader
      .close()
      .finally(() => client.disconnectAsync())
      .finally(() => server.close());
  }
}
try {
  assert.equal(await deliver('paid'), 0n);
  assert.equal(await deliver('shipped'), 1n);
} finally {
  await server.close();
  await rm(dataDirectory, { recursive: true, force: true });
}
