import { spawn } from 'node:child_process';
import { once } from 'node:events';
import assert from 'node:assert/strict';
import { createRedpandaServer } from 'redpanda-typescript';

const broker = createRedpandaServer();
try {
  const { brokers, adminUrl } = await broker.start();
  const run = async (args, stdin = '') => {
    const child = spawn(
      process.env.RPK ?? 'rpk',
      ['-X', 'brokers=' + brokers[0], '-X', 'admin.hosts=' + new URL(adminUrl).host, ...args],
      { timeout: 10000 },
    );
    let stdout = '',
      stderr = '';
    child.stdout.on('data', (data) => (stdout += data));
    child.stderr.on('data', (data) => (stderr += data));
    child.stdin.end(stdin);
    const [exit, signal] = await once(child, 'close');
    assert.equal(exit, 0, args.join(' ') + ' ' + (signal ?? '') + ' ' + stderr + ' ' + stdout);
    return stdout.trim();
  };
  const health = JSON.parse(await run(['cluster', 'health', '--format', 'json']));
  assert.equal(health.is_healthy, true);
  await run(['topic', 'create', 'orders', '-p', '1', '-r', '1']);
  assert.match(await run(['topic', 'list']), /orders/);
  await run(['topic', 'produce', 'orders'], 'paid\nshipped\n');
  const records = await run(['topic', 'consume', 'orders', '-o', 'start', '-n', '2', '-f', '%o:%v\\n']);
  assert.equal(records, '0:paid\n1:shipped');
  assert.match(await run(['topic', 'describe', 'orders']), /orders/);
  await run(['topic', 'delete', 'orders']);
  assert.equal(broker.partitions().length, 0);
  console.log('rpk checked health, created a topic, wrote and read two orders, then deleted the topic');
} finally {
  await broker.close();
}
