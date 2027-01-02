import assert from 'node:assert/strict';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { createRedpandaServer } from 'redpanda-typescript';

// Use a local LakeFlow build or the package installed with this example.
const local = new URL('../../lakeflow-typescript/dist/checkpoints/', import.meta.url);
const checkpoints = await import('lakeflow/checkpoints').catch(() => import(new URL('index.js', local)));
const { SqliteStore } = await import('lakeflow/checkpoints/sqlite').catch(
  () => import(new URL('sqlite.js', local)),
);
const { kafkaRanges, openWriter, publishFile, publishSqlite, fingerprint } = checkpoints;

const root = await mkdtemp(join(tmpdir(), 'redpanda-checkpoints-'));
const server = createRedpandaServer({ dataDirectory: join(root, 'broker') });
const input = 'purchases';
const archive = join(root, 'purchases.jsonl');
const output = join(root, 'warehouse.sqlite');
const progress = join(root, 'checkpoint.sqlite');
const calls = [];
let loseReply = true;

async function deliver(source) {
  const store = new SqliteStore(progress);
  const db = new DatabaseSync(output);
  try {
    db.exec('CREATE TABLE IF NOT EXISTS items (id TEXT, sku TEXT)');
    const writer = await openWriter(store, {
      source,
      pipeline: 'order-items-v1',
      sinks: ['archive', 'warehouse'],
    });
    const { offsets } = await writer.snapshot();
    const { records } = await server.fetch({ topic: input, offset: offsets.get(0) ?? 0n });
    const rows = records.map((record) => JSON.parse(Buffer.from(record.value).toString()));
    const json = rows.map((row) => JSON.stringify(row) + '\n').join('');
    const ranges = kafkaRanges(records, { start: offsets });
    const batch = {
      id: 'orders-' + ranges[0].from + '-' + ranges[0].to,
      ranges,
      digest: fingerprint(json),
    };
    return await writer.run(batch, async (delivery) => {
      calls.push(delivery.sink);
      if (delivery.sink === 'archive') return (await publishFile(archive, delivery, json)).receipt;
      const publication = await publishSqlite(db, delivery, (tx) => {
        const insert = tx.prepare('INSERT INTO items VALUES (?,?)');
        for (const row of rows) for (const sku of row.items) insert.run(row.id, sku);
      });
      if (loseReply) {
        loseReply = false;
        throw new Error('Lost warehouse response after commit');
      }
      assert.equal(publication.written, false);
      return publication.receipt;
    });
  } finally {
    store.close();
    db.close();
  }
}

try {
  const { clusterId } = await server.start();
  const { id } = await server.createTopic(input);
  const source = clusterId + '/' + id;
  await server.produce({
    topic: input,
    messages: [
      { value: JSON.stringify({ id: '42', items: ['A', 'B'] }) },
      { value: JSON.stringify({ id: '43', items: ['C'] }) },
    ],
  });
  await assert.rejects(deliver(source), /Lost warehouse response/);
  await server.close();
  assert.equal((await server.start()).clusterId, clusterId);
  const recovered = await deliver(source);
  assert.deepEqual(calls, ['archive', 'warehouse', 'warehouse']);
  assert.equal(recovered.offsets.get(0), 2n);
  assert.equal((await readFile(archive, 'utf8')).trim().split('\n').length, 2);
  const db = new DatabaseSync(output, { readOnly: true });
  try {
    assert.deepEqual(
      db
        .prepare('SELECT sku FROM items ORDER BY sku')
        .all()
        .map((row) => row.sku),
      ['A', 'B', 'C'],
    );
  } finally {
    db.close();
  }
  console.log('Recovered 2 orders and 3 items, next Kafka offset 2');
} finally {
  await server.close();
  await rm(root, { recursive: true, force: true });
}
