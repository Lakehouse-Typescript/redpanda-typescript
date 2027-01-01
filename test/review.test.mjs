import test from 'node:test';
import assert from 'node:assert/strict';
import { Controller } from '../dist/controller.js';
import { Partition } from '../dist/partition.js';
import { Transport } from '../dist/raft/transport.js';
import { start } from './helpers.mjs';

test('single-partition topics rotate across the cluster and expansions continue in order', () => {
  const controller = new Controller();
  const cfg = {
    members: [0, 1, 2].map((nodeId) => ({ nodeId })),
    defaultPartitions: 1,
    defaultReplicationFactor: 1,
  };
  for (let i = 0; i < 4; i++) {
    const change = controller.decide(cfg, { kind: 'create', name: 't' + i, options: {} });
    assert.deepEqual(change.topic.replicas, [[i % 3]]);
    controller.apply(JSON.stringify(change));
  }
  assert.deepEqual(controller.decide(cfg, { kind: 'expand', name: 't1', count: 3 }).topic.replicas, [
    [1],
    [2],
    [0],
  ]);
});

test('producer expiry follows committed broker time, with active producers surviving replay', () => {
  const p = new Partition();
  p.restore(null);
  const append = (received, id) =>
    p.apply(
      JSON.stringify({
        kind: 'append',
        end: '1',
        received,
        bytes: 5,
        receipts: [{ producer: id, epoch: 0, first: 0, count: 1, offset: '0', timestamp: '0' }],
      }),
    );
  append(1, '1');
  append(2, '2');
  append(3, '1');
  append(7 * 86400000 + 2, '3');
  assert.deepEqual(
    p.activeProducers().map((x) => x.producerId),
    [1n, 3n],
  );
});

test('byte retention reuses the total and timestamp lookup skips cold blobs', async (t) => {
  const { server } = await start(t);
  await server.produce({
    topic: 'logs',
    messages: [{ timestamp: 123, value: 'data' }],
    compression: 'gzip',
  });
  const {
    state,
    group: { log },
  } = server.cluster.local('logs', 0);
  const sql = log.store.sql.bind(log.store);
  let sums = 0,
    reads = 0;
  t.mock.method(log.store, 'sql', (query) => {
    if (query.includes('sum(length(data))')) sums++;
    if (query.startsWith('SELECT data')) reads++;
    return sql(query);
  });
  assert.equal((await state.find(log, 124n)).offset, -1n);
  assert.equal(reads, 0);
  for (let i = 0; i < 3; i++) assert.equal(state.retentionCut(log, -1, 10000), 0n);
  assert.equal(sums, 0);
  await server.deleteRecords('logs', 0, 1n);
  await server.produce({ topic: 'logs', messages: [{ value: 'x' }] });
  for (let i = 0; i < 3; i++) assert.equal(state.retentionCut(log, -1, 0), 2n);
  assert.ok(sums <= 1);
});

test('Raft batches control traffic and retries only a missing bulk chunk', async (t) => {
  const cfg = { nodeId: 1, clusterId: 'a', members: [{ nodeId: 1 }, { nodeId: 2 }] };
  const from = new Transport(cfg),
    to = new Transport({ ...cfg, nodeId: 2 });
  t.after(async () => Promise.all([from.close(), to.close()]));
  let calls = 0,
    applied = 0;
  const indexes = [];
  t.mock.method(from, 'post', async (_peer, payload) => {
    calls++;
    if (payload.batch) return payload.batch.map((m) => ({ term: m.rpc.term, ok: true }));
    indexes.push(payload.chunk.index);
    if (indexes.length === 2) return undefined;
    return to.accept(1, payload.chunk, async (_, msg) => {
      applied++;
      assert.equal(msg.rpc.snapshot.state.length, 600000);
      return { term: 2, ok: true };
    });
  });
  const replies = await Promise.all(
    Array.from({ length: 10000 }, (_, i) =>
      from.call(2, { kind: 'raft', gid: String(i), rpc: { kind: 'contact', term: i } }),
    ),
  );
  assert.equal(calls, 20);
  assert.ok(replies.every((r, i) => r.term === i));
  const response = await from.call(2, {
    kind: 'raft',
    gid: 'topic',
    rpc: { kind: 'install', term: 2, snapshot: { idx: 1, term: 1, state: 'x'.repeat(600000) } },
  });
  assert.equal(response.ok, true);
  assert.deepEqual(indexes, [0, 1, 1, 2]);
  assert.equal(applied, 1);
});

test('bad admin URLs get a client error without reporting a broker failure', async (t) => {
  const errors = [];
  const { adminUrl } = await start(t, { onError: (error) => errors.push(error) });
  const response = await fetch(adminUrl + '//');
  assert.equal(response.status, 400);
  await response.text();
  assert.deepEqual(errors, []);
});
