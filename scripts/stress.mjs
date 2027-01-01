import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import assert from 'node:assert/strict';
import { performance } from 'node:perf_hooks';
import { createRedpandaServer } from 'redpanda-typescript';
import { KafkaClient } from 'kafka-platform/client';

const count = Number(process.argv[2] ?? 100000);
if (!Number.isSafeInteger(count) || count <= 0)
  throw new RangeError('Provide a positive number of records');
const dir = await mkdtemp(join(tmpdir(), 'redpanda-stress-'));
const server = createRedpandaServer({ dataDirectory: dir });
const topic = 'telemetry';
const partitions = 4;
const batch = 250;
const run = async (partition, client) => {
  let cursor = 0n;
  for (let base = partition; base < count; base += batch * partitions) {
    const messages = [];
    for (let i = base; i < Math.min(base + batch * partitions, count); i += partitions)
      messages.push({ partition, key: String(partition), value: 'event-' + i });
    const [ack] = await client.send({ topic, messages, acks: -1 });
    assert.equal(ack.baseOffset, cursor);
    cursor += BigInt(messages.length);
  }
  return cursor;
};

try {
  const { brokers } = await server.start();
  await server.createTopic(topic, { partitions });
  const client = new KafkaClient({ brokers, idempotent: true, compression: 'lz4' });
  const start = performance.now();
  let sizes;
  try {
    sizes = await Promise.all(Array.from({ length: partitions }, (_, p) => run(p, client)));
  } finally {
    await client.disconnectAsync();
  }
  const elapsed = performance.now() - start;
  await server.close();
  await server.start();
  let total = 0;
  for (const [partition, size] of sizes.entries()) {
    let offset = 0n;
    while (offset < size) {
      const result = await server.fetch({ topic, partition, offset, maxBytes: 65536, maxRecords: 751 });
      assert.equal(result.highWatermark, size);
      assert.ok(result.records.length > 0);
      for (const row of result.records) {
        assert.equal(row.offset, offset++);
        assert.equal(
          Buffer.from(row.value).toString(),
          'event-' + (Number(row.offset) * partitions + partition),
        );
        total++;
      }
    }
  }
  assert.equal(total, count);
  console.log(
    'Verified ' +
      total +
      ' records across restart. Write phase ' +
      Math.round((total * 1000) / elapsed) +
      ' records/s.',
  );
} finally {
  await server.close();
  await rm(dir, { recursive: true, force: true });
}
