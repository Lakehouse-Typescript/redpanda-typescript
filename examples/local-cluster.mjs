import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, writeFile, rm } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { randomUUID } from 'node:crypto';

export async function eventually(read, timeout = 10000) {
  const until = Date.now() + timeout;
  let error;
  do {
    try {
      const result = await read();
      if (result) return result;
    } catch (e) {
      error = e;
    }
    await delay(50);
  } while (Date.now() < until);
  throw new Error('Timed out waiting for the cluster', { cause: error });
}

async function ports(n) {
  const sockets = Array.from({ length: n }, () => createServer());
  try {
    await Promise.all(
      sockets.map((server) => {
        server.listen(0, '127.0.0.1');
        return once(server, 'listening');
      }),
    );
    return sockets.map((s) => s.address().port);
  } finally {
    await Promise.all(sockets.map((s) => new Promise((resolve) => s.close(resolve))));
  }
}

export async function localMembers() {
  const addresses = await ports(6);
  return [0, 1, 2].map((nodeId) => ({
    nodeId,
    host: '127.0.0.1',
    port: addresses[2 * nodeId],
    rpcPort: addresses[2 * nodeId + 1],
  }));
}

export async function localCluster() {
  const members = await localMembers();
  const root = await mkdtemp(join(tmpdir(), 'redpanda-cluster-'));
  const cli = fileURLToPath(new URL('../dist/cli.js', import.meta.url));
  const clusterId = randomUUID();
  const children = new Map();
  const urls = new Map();
  const token = randomUUID();
  async function start(nodeId) {
    if (children.has(nodeId)) throw new Error('Already running');
    const config = join(root, nodeId + '.json');
    await writeFile(
      config,
      JSON.stringify({
        clusterId,
        nodeId,
        members,
        dataDirectory: join(root, String(nodeId)),
        adminPort: 0,
      }),
    );
    const child = spawn(process.execPath, [cli, '--config', config], {
      env: { ...process.env, REDPANDA_RPC_TOKEN: token },
      stdio: ['ignore', 'pipe', 'inherit'],
    });
    children.set(nodeId, child);
    const lines = createInterface({ input: child.stdout });
    const line = await Promise.race([
      once(lines, 'line').then(([text]) => text),
      once(child, 'exit').then(() => {
        throw new Error('Broker exited before startup');
      }),
      once(child, 'error').then(([e]) => {
        throw e;
      }),
    ]);
    lines.close();
    urls.set(nodeId, JSON.parse(line).adminUrl);
  }
  async function stop(nodeId, signal = 'SIGTERM') {
    const child = children.get(nodeId);
    if (!child) return;
    if (child.exitCode === null && child.signalCode === null) {
      const exit = once(child, 'exit');
      child.kill(signal);
      const force = setTimeout(() => child.kill('SIGKILL'), 3000);
      try {
        await exit;
      } finally {
        clearTimeout(force);
      }
    }
    children.delete(nodeId);
    urls.delete(nodeId);
  }
  async function close() {
    await Promise.all([...children.keys()].map((id) => stop(id)));
    await rm(root, { recursive: true, force: true });
  }
  async function get(id, path) {
    const res = await fetch(urls.get(id) + path, { signal: AbortSignal.timeout(2000) });
    if (!res.ok) throw new Error(await res.text());
    return res.json();
  }
  const health = (id) => get(id, '/v1/cluster/health_overview');
  const partitions = (id) => get(id, '/v1/partitions');
  const brokers = () => members.filter((m) => children.has(m.nodeId)).map((m) => m.host + ':' + m.port);
  async function ready() {
    await eventually(async () => {
      const statuses = await Promise.all([...children.keys()].map(health));
      return statuses.every((s) => s.is_healthy && s.controller_id === statuses[0].controller_id);
    });
  }
  try {
    await Promise.all(members.map((m) => start(m.nodeId)));
    await ready();
    return { start, stop, close, brokers, health, partitions, ready, urls };
  } catch (e) {
    await close();
    throw e;
  }
}
