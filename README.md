# Redpanda TypeScript - Kafka-compatible broker with Raft replication

Run a Kafka-compatible streaming broker inside a Node.js process or start a cluster of independent processes. Each topic partition elects its own Raft leader. A separate controller group replicates the topic catalog, producer ID allocation and committed consumer offsets.

Node.js 22.15+ · TypeScript · ESM · [Quick start](#try-it-locally) · [Install from source](#install-from-source) · [CLI](#run-the-local-cli) · [Operations guide](GUIDE.md) · [Apache 2.0](LICENSE)

## Try it locally

```sh
npm ci
npm run demo
npm run demo:cluster
```

The [orders example](examples/orders.mjs) commits one event, restarts the broker and resumes at the next offset. The [cluster example](examples/cluster.mjs) starts three processes, stops the partition leader immediately after a commit, and reads both events from its successor. It then restarts the original leader and waits for all replicas to catch up.

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `redpanda-typescript`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

From the repository root, build the package and try it in a temporary project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node node_modules/redpanda-typescript/examples/orders.mjs)
```

The installed example prints `Committed paid at offset 0` and `Committed shipped at offset 1`.

## Embed a broker

Run `npm run build` and save this example as `example.mjs` in the project root. Run it with `node example.mjs`.

```js
import { createRedpandaServer } from 'redpanda-typescript';

const server = createRedpandaServer();
try {
  const { brokers } = await server.start();
  console.log('Kafka endpoints', brokers);

  const { id: topicId } = await server.createTopic('orders', { partitions: 2 });
  await server.produce({
    topic: 'orders',
    topicId,
    partition: 1,
    messages: [{ key: '42', value: 'paid' }, { key: '42', value: 'shipped' }],
  });

  const page = await server.fetch({ topic: 'orders', topicId, partition: 1, offset: 0n });
  for (const event of page.records) {
    console.log(event.offset, Buffer.from(event.value).toString());
  }
  console.log('Next offset', page.nextOffset);
} finally {
  await server.close();
}
```

The embedded defaults use memory and free loopback ports. Set `dataDirectory` to a directory for durable storage. The returned `brokers` array works directly with [kafka-platform](https://github.com/Lakehouse-Typescript/kafka-platform) and KafkaJS.

## Start a server

```sh
npm run build
node dist/cli.js --data-dir ./redpanda-data --port 9092 --admin-port 9644 --proxy-port 8082
```

Connect a Kafka client to `127.0.0.1:9092`. Inspect [cluster health](http://127.0.0.1:9644/v1/cluster/health_overview) or [metrics](http://127.0.0.1:9644/public_metrics). The CLI prints the bound endpoints as one JSON line. Press Ctrl+C for a graceful shutdown.

With Redpanda's `rpk` installed, use a second terminal.

```sh
rpk -X brokers=127.0.0.1:9092 topic create orders -p 1 -r 1
printf 'paid\nshipped\n' | rpk -X brokers=127.0.0.1:9092 topic produce orders
rpk -X brokers=127.0.0.1:9092 topic consume orders -o start -n 2
rpk -X admin.hosts=127.0.0.1:9644 cluster health
```

The optional HTTP Proxy accepts JSON and Base64-encoded binary records.

```sh
curl -sS -H 'Content-Type: application/vnd.kafka.json.v2+json' \
  -d '{"records":[{"partition":0,"key":"42","value":{"status":"paid"}}]}' \
  http://127.0.0.1:8082/topics/purchases
curl -sS -H 'Accept: application/vnd.kafka.json.v2+json' \
  'http://127.0.0.1:8082/topics/purchases/partitions/0/records?offset=0&timeout=1000&max_bytes=100000'
```

## Compatibility

| Area | Supported paths |
| --- | --- |
| Kafka records | Magic 2 batches, binary keys and values, tombstones, ordered headers, timestamps, CRC-32C, gzip, Snappy, LZ4 and Zstandard |
| Replication | Fixed membership, durable votes, majority commits, independent elections, leader transfer, checkpoint installation and suffix repair |
| Consumers | Classic groups, static membership, client-side assignment, rebalances, session expiry, offset commits, timestamp lookup and restart |
| Topic IDs | Generation-aware production, fetching and group offsets, plus optional topic IDs for embedded reads and writes |
| Operations | Topic creation and expansion, explicit replica placement, configuration changes, time and byte retention, prefix deletion and producer inspection |
| HTTP | Admin health, brokers, partitions, Prometheus metrics, optional HTTP Proxy topic and consumer operations |
| Lakehouse | [Checkpoint example](examples/checkpoints.mjs) with durable archive and SQLite receipts for a batch that expands into multiple rows |
| Transferia | [Embedded source and Kafka consumer](GUIDE.md#read-with-transferia) for JSON rows and Debezium changes |

This independent implementation targets local development, integration tests and trusted clusters. The [guide](GUIDE.md) lists protocol versions, persistence rules and deployment assumptions.

## Verify

```sh
npm run typecheck
npm run lint
npm test
npm run test:package
```

[Additional local checks](GUIDE.md#verification) cover Java, Python, rpk, sustained writes and multi-sink recovery.
