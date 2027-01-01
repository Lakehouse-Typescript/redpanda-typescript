import test from 'node:test';
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { join } from 'node:path';
import { writeFile } from 'node:fs/promises';
import { createRedpandaServer } from 'redpanda-typescript';
import { folder, start } from './helpers.mjs';

const exec = promisify(execFile);

test('start and close coalesce concurrent calls and reopen on the same store', async (t) => {
  const dataDirectory = await folder(t);
  const server = createRedpandaServer({ dataDirectory });
  t.after(() => server.close());
  assert.throws(() => server.partitions(), /Start the broker/);
  const [a, b] = await Promise.all([server.start(), server.start()]);
  assert.deepEqual(a, b);
  a.brokers.pop();
  assert.equal((await server.start()).brokers.length, 1);
  await server.waitForReady();
  await assert.rejects(server.waitForReady(NaN), RangeError);
  await server.createTopic('orders', { partitions: 2 });
  const result = await server.produce({ topic: 'orders', messages: [{ partition: 1, value: 'saved' }] });
  assert.equal(result.partition, 1);
  await assert.rejects(
    server.produce({ topic: 'orders', partition: 0, messages: [{ partition: 1, value: null }] }),
    { code: 42 },
  );
  await assert.rejects(server.produce({ topic: 'orders', messages: [] }), { code: 87 });
  const closing = server.close();
  const restarting = server.start();
  await closing;
  const c = await restarting;
  assert.equal(c.clusterId, a.clusterId);
  assert.equal((await server.fetch({ topic: 'orders', partition: 1 })).records.length, 1);
  await assert.rejects(server.transferLeadership('orders', 1), { code: 107 });
  await server[Symbol.asyncDispose]();
  await server.close();
});

test('a failed admin or proxy bind releases the exclusive store for a retry', async (t) => {
  const addr = await start(t);
  const dataDirectory = await folder(t);
  for (const key of ['adminPort', 'proxyPort']) {
    const occupied = createRedpandaServer({ dataDirectory, [key]: addr.port });
    await assert.rejects(occupied.start(), { code: 'EADDRINUSE' });
    await occupied.close();
    const available = createRedpandaServer({ dataDirectory });
    await available.start();
    await available.close();
  }
});

test('validates cluster membership and listener settings before opening storage', async (t) => {
  const dataDirectory = await folder(t);
  const member = { nodeId: 0, port: 23001, rpcPort: 23002, host: '127.0.0.1' };
  const config = { members: [member], clusterId: 'demo', dataDirectory };
  for (const options of [
    { members: [member] },
    { ...config, nodeId: 7 },
    { ...config, members: [member, member] },
    { ...config, members: [member, { ...member, nodeId: 1 }] },
    { ...config, port: 23003 },
    { rpcToken: ' ' },
    { clusterId: 'invalid cluster' },
    { autoCreateTopics: 'false' },
    { adminPort: -1 },
    { port: 65536 },
    { host: 'foo:9092' },
    { maxMessageBytes: 1 },
    { dataDirectory: '' },
    { defaultReplicationFactor: 2 },
    { members: 'bad' },
    { proxyPort: 1.5 },
  ])
    await assert.rejects(createRedpandaServer(options).start());
});

test('CLI reports configuration mistakes with a nonzero exit and prints version and help', async (t) => {
  const dir = await folder(t);
  const path = join(dir, 'config.json');
  await writeFile(path, '[]');
  const cli = (...args) => exec(process.execPath, ['dist/cli.js', ...args], { timeout: 5000 });
  assert.match((await cli('--help')).stdout, /--proxy-port/);
  assert.match((await cli('--version')).stdout, /^\d+\.\d+\.\d+/);
  await assert.rejects(cli('--config', path), (e) => e.code === 1 && /configuration/.test(e.stderr));
  await assert.rejects(cli('--port', 'NaN'), (e) => e.code === 1 && /integer/.test(e.stderr));
  await assert.rejects(cli('--unknown'), (e) => e.code === 1);
});
