import test from 'node:test';
import assert from 'node:assert/strict';
import { start } from './helpers.mjs';

const json = 'application/vnd.kafka.json.v2+json';
const binary = 'application/vnd.kafka.binary.v2+json';
const topic = 'events';

async function call(url, method = 'GET', data, type = json, expected = 200) {
  const res = await fetch(url, {
    method,
    headers: { 'content-type': type, accept: type },
    body: JSON.stringify(data),
    signal: AbortSignal.timeout(6000),
  });
  const body = await res.text();
  assert.equal(res.status, expected, body);
  return body ? JSON.parse(body) : undefined;
}

test('health and metrics report the actual broker and partition state', async (t) => {
  const { server, adminUrl, clusterId, proxyUrl, port } = await start(t);
  assert.equal(proxyUrl, null);
  assert.deepEqual(await call(adminUrl + '/v1/status/ready'), { status: 'ready' });
  assert.equal((await call(adminUrl + '/v1/cluster/uuid')).cluster_uuid, clusterId);
  assert.equal((await call(adminUrl + '/v1/brokers/0')).node_id, 0);
  assert.equal((await call(adminUrl + '/v1/node_config')).kafka_api[0].port, port);
  assert.equal((await call(adminUrl + '/v1/cluster_view')).brokers.length, 1);
  assert.deepEqual(await call(adminUrl + '/v1/cluster/health_overview'), server.health());
  await server.createTopic(topic, { partitions: 2 });
  await server.produce({ topic, messages: [{ value: 'a' }, { value: 'b' }] });
  const path = adminUrl + '/v1/partitions/kafka/events';
  const p = await call(path + '/0');
  assert.equal(p.raft_state.role, 'leader');
  assert.equal(p.high_watermark, '2');
  assert.equal(p.partition_id, 0);
  assert.equal((await call(path)).length, 2);
  assert.equal((await call(adminUrl + '/v1/partitions/local')).length, 2);
  await call(path + '/0/transfer_leadership?target=bad', 'POST', {}, json, 400);
  await call(path + '/0/transfer_leadership?target=9', 'POST', {}, json, 409);
  await call(path + '/99', 'GET', undefined, json, 404);
  await call(path, 'PUT', {}, json, 405);
  const metrics = await (await fetch(adminUrl + '/public_metrics')).text();
  assert.match(metrics, /redpanda_cluster_healthy 1/);
  assert.match(metrics, /redpanda_kafka_max_offset\{.*redpanda_partition="0"\} 1/);
  const disabled = await start(t, { adminPort: false });
  assert.equal(disabled.adminUrl, null);
});

test('HTTP Proxy preserves JSON values, binary records and Kafka offsets on both paths', async (t) => {
  const { server, proxyUrl: u } = await start(t, { proxyPort: 0 });
  assert.equal((await call(u + '/status/ready')).status, 'ready');
  assert.deepEqual(await call(u + '/brokers'), { brokers: [0] });
  await server.createTopic(topic, { partitions: 2 });
  const records = [
    { key: 'A', value: { amount: 50 }, partition: 0 },
    { key: false, value: null, partition: 1 },
  ];
  const ack = await call(u + '/topics/events', 'POST', { records });
  assert.deepEqual(
    ack.offsets.sort((a, b) => a.partition - b.partition),
    [
      { partition: 0, offset: 0 },
      { partition: 1, offset: 0 },
    ],
  );
  assert.deepEqual(await call(u + '/topics'), [topic]);
  const path = u + '/topics/events/partitions/';
  for (const item of records) {
    const rows = await call(path + item.partition + '/records?offset=0&max_bytes=100000&timeout=100');
    assert.deepEqual(rows, [{ topic, offset: 0, ...item }]);
  }
  const bytes = Buffer.from([0, 255, 1, 7]);
  const value = bytes.toString('base64');
  await call(u + '/topics/events', 'POST', { records: [{ key: value, value, partition: 1 }] }, binary);
  const page = await server.fetch({ topic, partition: 1, offset: 1n });
  assert.deepEqual(Buffer.from(page.records[0].value), bytes);
  const binaryRows = await call(path + '1/records?offset=1', 'GET', undefined, binary);
  assert.deepEqual(binaryRows, [{ topic, key: value, value, partition: 1, offset: 1 }]);
  await call(path + '1/records?offset=1', 'GET', undefined, json, 422);
  await call(path + '5/records', 'GET', undefined, json, 404);
  await call(path + '0/records?offset=-1', 'GET', undefined, json, 400);
  await call(u + '/topics/events', 'POST', { records: [{ value: '$' }] }, binary, 400);
  await call(u + '/topics/events', 'POST', { records }, 'text/plain', 415);
  await call(u + '/topics/events', 'POST', { records: [] }, json, 400);
});

test('HTTP consumers subscribe, commit, restart from a durable cursor and release their instance', async (t) => {
  const { server, proxyUrl: u } = await start(t, { proxyPort: 0 });
  const create = u + '/consumers/load';
  const cfg = {
    name: 'one',
    format: 'json',
    'auto.offset.reset': 'earliest',
    'auto.commit.enable': 'false',
  };
  const subscribe = async () => {
    const { base_uri, instance_id } = await call(create, 'POST', cfg);
    assert.equal(instance_id, 'one');
    await call(base_uri + '/subscription', 'POST', { topics: [topic] }, json, 204);
    return base_uri;
  };
  await server.produce({ topic, messages: [{ value: '"first"' }, { value: '"second"' }] });
  const url = await subscribe();
  await call(create, 'POST', cfg, json, 409);
  assert.deepEqual(
    (await call(url + '/records?max_bytes=1')).map((r) => r.value),
    ['first'],
  );
  await call(url + '/offsets', 'POST', {}, json, 204);
  const { offsets } = await call(url + '/offsets');
  assert.equal(offsets[0].offset, 1);
  await call(url, 'DELETE', undefined, json, 204);
  await call(url + '/records', 'GET', undefined, json, 404);
  await subscribe();
  assert.deepEqual(
    (await call(url + '/records')).map((r) => r.value),
    ['second'],
  );
  await call(url + '/offsets', 'POST', { partitions: [{ topic, partition: 0, offset: 2 }] }, json, 204);
  assert.equal((await call(url + '/offsets')).offsets[0].offset, 2);
  assert.deepEqual(await call(url + '/records?timeout=50'), []);
  await call(url, 'DELETE', undefined, json, 204);
});

test('a disconnected poll preserves unseen records and wildcard bindings advertise a usable URL', async (t) => {
  const { server, proxyUrl } = await start(t, {
    proxyHost: '0.0.0.0',
    proxyPort: 0,
    advertisedHost: '127.0.0.1',
  });
  assert.equal(new URL(proxyUrl).hostname, '127.0.0.1');
  await server.produce({ topic, messages: [{ value: '1' }] });
  const { base_uri: url } = await call(proxyUrl + '/consumers/load', 'POST', {
    name: 'one',
    format: 'json',
    'auto.offset.reset': 'earliest',
    'auto.commit.enable': 'false',
  });
  await call(url + '/subscription', 'POST', { topics: [topic] }, json, 204);
  assert.equal((await call(url + '/records'))[0].value, 1);
  const controller = new AbortController();
  const poll = fetch(url + '/records?timeout=5000', {
    headers: { accept: json },
    signal: controller.signal,
  });
  await new Promise((resolve) => setTimeout(resolve, 100));
  await call(url + '/offsets', 'GET', undefined, json, 409);
  controller.abort();
  await assert.rejects(poll, { name: 'AbortError' });
  await new Promise((resolve) => setTimeout(resolve, 80));
  await server.produce({ topic, messages: [{ value: '2' }] });
  for (let i = 0; i < 40; i++) {
    const res = await fetch(url + '/records?timeout=100', { headers: { accept: json } });
    if (res.status === 409) {
      await res.text();
      await new Promise((resolve) => setTimeout(resolve, 50));
      continue;
    }
    assert.deepEqual(
      (await res.json()).map((r) => r.value),
      [2],
    );
    return;
  }
  assert.fail('abandoned poll retained the instance');
});
