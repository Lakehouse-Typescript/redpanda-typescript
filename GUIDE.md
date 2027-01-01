# Operating redpanda-typescript

[Project overview](README.md) · [Quick start](README.md#try-it-locally) · [CLI](README.md#run-the-local-cli)

[Choose a deployment](#choose-a-deployment) · [Three brokers](#three-brokers) · [Durability and recovery](#durability-and-recovery) · [Kafka API](#kafka-api) · [HTTP surfaces](#http-surfaces) · [Verification](#verification)

## Choose a deployment

Start with `createRedpandaServer(options)` for a test fixture or `redpanda-typescript --config broker.json` for a process. A JSON config accepts the same serializable options as the embedded API. CLI flags take precedence. Run the server on a trusted network. Kafka, the Admin API, HTTP Proxy and peer transport use plaintext TCP. Use an isolated network and an authenticated, encrypted gateway when extending access.

| Option | CLI | Default and behavior |
| --- | --- | --- |
| `host`, `port` | `--host`, `--port` | Kafka listens on loopback. The library picks a free port, the CLI uses 9092. |
| `advertisedHost` | Config | Client-facing hostname, defaults to the bind host. Use a routable address when binding a wildcard. |
| `adminHost`, `adminPort` | `--admin-host`, `--admin-port` | HTTP on loopback, ephemeral in the library, 9644 in the CLI. Set `adminPort: false` or use `--no-admin` for Kafka only. |
| `proxyHost`, `proxyPort` | `--proxy-host`, `--proxy-port` | Opt into HTTP Proxy by setting a port. Host defaults to loopback. |
| `dataDirectory` | `--data-dir` | Library default `:memory:`, CLI default `./redpanda-data`. Use a separate directory per node. |
| `nodeId`, `clusterId` | `--node-id`, `--cluster-id` | Standalone ID 0, generated cluster identity persisted on disk. Set both explicitly for a cluster. |
| `members` | Config | Fixed list of peer IDs, advertised hosts, Kafka ports and RPC ports. |
| `rpcToken` | `REDPANDA_RPC_TOKEN` | Optional shared credential for peer requests. Give every member the same value. The CLI environment takes precedence. |
| `autoCreateTopics` | `--no-auto-create` for explicit creation | Enabled for metadata requests that permit creation. |
| `defaultPartitions` | Config | 1 partition per topic, configurable up to 10,000. |
| `defaultReplicationFactor` | Config | The smaller of 3 and the cluster size. |
| `maxMessageBytes` | Config | 1 MiB per partition record set, configurable from 61 bytes through 8 MiB. |
| `onError` | Embedded callback | Receives server and storage errors. Defaults to standard error. |

Port 0 selects a free port for standalone listeners, the Admin API and the HTTP Proxy. `start()` returns the bound addresses. `waitForReady(timeoutMs)` waits for controller and partition leadership. `close()` releases the listeners and storage. Multiple calls share the in-flight operation.

## Three brokers

For an automated exercise run `npm run demo:cluster`. For a persistent cluster, save this file as `cluster.json` and build once with `npm run build`.

```json
{
  "clusterId": "orders-lab",
  "members": [
    { "nodeId": 0, "host": "127.0.0.1", "port": 19092, "rpcPort": 19345 },
    { "nodeId": 1, "host": "127.0.0.1", "port": 29092, "rpcPort": 29345 },
    { "nodeId": 2, "host": "127.0.0.1", "port": 39092, "rpcPort": 39345 }
  ]
}
```

Run each line in its own terminal. Reuse the same member list and data directories across restarts.

```sh
node dist/cli.js --config cluster.json --node-id 0 --data-dir ./redpanda-data/0 --admin-port 19644
node dist/cli.js --config cluster.json --node-id 1 --data-dir ./redpanda-data/1 --admin-port 29644
node dist/cli.js --config cluster.json --node-id 2 --data-dir ./redpanda-data/2 --admin-port 39644
```

```sh
rpk -X admin.hosts=127.0.0.1:19644 cluster health
rpk -X brokers=127.0.0.1:19092 topic create orders -p 3 -r 3
curl -sS http://127.0.0.1:19644/v1/partitions/kafka/orders
```

The first replica in each assignment gets an earlier initial election. Placement rotates by partition index. Use `createTopic('orders', { assignments: [[0, 1, 2], [1, 2, 0]] })` for explicit placement. Each list must have the same size and contain distinct configured IDs. Choose an odd replica count for efficient fault tolerance.

The controller owns metadata, producer IDs and group offsets. Each partition replicates its own Kafka batches. A three-replica group continues with two available members. A single-replica partition needs its assigned node. Kafka clients route requests to the advertised leader and rediscover it following a change. Embedded data operations target the local leader. `server.partitions()` exposes leader IDs and local log positions.

## Durability and recovery

The replication design follows [Redpanda's Raft architecture](https://docs.redpanda.com/streaming/24.3/manage/raft-group-reconfiguration/) with a TypeScript peer protocol and SQLite storage. Run this package on every member of a fixed cluster. Keep one process per directory. SQLite uses exclusive locking, WAL and FULL synchronization. Stop the process before copying a complete directory as a backup.

* The broker records the term and vote before replying. A new leader commits a current-term barrier before accepting writes. A read confirms leadership with a fresh majority round.
* Writes wait for a majority even with `acks=1`. Kafka `acks=0` sends a request without a response. After an ambiguous network failure, an idempotent producer can retry the same sequence. The broker retains the last five batch receipts per producer and partition, including across log trims. Committed writes advance the partition clock and retire producers after seven days of inactivity. Start a fresh producer session after that window.
* Consumers see the committed prefix. The high watermark and committed consumer position both use the next offset. A coordinator election restores durable offsets and starts a fresh classic group session. Consumers rejoin and resume from their committed position.
* Every 128 committed controller entries, a checkpoint captures topics, producer allocation and offsets. A partition trim checkpoints the removed prefix and preserves the remaining indexed batches. A returning replica installs a checkpoint as needed and fetches the suffix.
* Topic recreation assigns a fresh topic ID. Include the cluster and topic IDs in external checkpoint keys to distinguish separate generations.

### Pin a topic generation

Pass the optional `topicId` alongside `topic` to keep embedded reads and writes on the same generation. Store the ID with your checkpoint and reuse it across restarts. This example uses a running embedded server.

```js
await server.createTopic('receipts');
const { name, id } = await server.describeTopic('receipts');
const target = { topic: name, topicId: id, partition: 0 };
const ack = await server.produce({ ...target, messages: [{ value: 'paid' }] });
const page = await server.fetch({ ...target, offset: ack.baseOffset });
console.log({ topicId: id, nextOffset: String(page.nextOffset) });
```

`describeTopic(name)` asks the controller for a copy of the committed topic metadata, including the ID, replica assignments and configuration. Call it from any broker after restart to compare the current ID with a saved checkpoint. A missing topic returns `UNKNOWN_TOPIC_OR_PARTITION` (3).

An ID selects an existing topic. A retired ID returns `UNKNOWN_TOPIC_ID` (100). A live ID paired with a different name returns `INCONSISTENT_TOPIC_ID` (103). Name-only requests follow the current topic and the broker's automatic creation setting.

### Read with Transferia

For an embedded server that leads the topic's partitions, use the optional `transferia-typescript` package. Transferia discovers the partitions, pins the topic ID and manages the read offsets. Choose `format: 'debezium'` for change events or `format: 'json'` for ordinary rows.

```js
import { redpandaSource } from 'transferia-typescript';

const source = await redpandaSource({
  id: 'orders-v1',
  topic: 'orders',
  server,
  format: 'debezium',
});
```

For a networked cluster, use Transferia's `kafkaSource` with a `KafkaClient` from `kafka-platform/client`, the broker addresses, a group ID and the partition list. The client follows partition leaders and commits group offsets. The sibling `transferia-typescript` project exercises both paths with `npm run test:streaming`.

### Topic settings

Set string values in `configs` when creating a topic, or use Kafka AlterConfigs and IncrementalAlterConfigs. The cleanup policy is `delete`. Both `retention.ms` and `retention.bytes` default to `-1` for unlimited retention. A leader checks these limits every second, using broker receipt time and stored batch bytes. The leader replicates a trim at a complete record-set boundary. The topic-level `max.message.bytes` can lower the broker limit.

Use `deleteRecords(topic, partition, before)` for an exact logical lower bound, including inside a compressed batch. Use `-1n` to advance to the committed end. Existing offsets stay stable. SQLite reuses reclaimed pages for later writes.

## Kafka API

The server negotiates the following [Kafka protocol](https://kafka.apache.org/40/design/protocol/) versions through ApiVersions. Producers use ordinary or idempotent delivery. Use classic group mode for consumers and full fetch requests. A client requesting an incremental fetch session receives the sessionless mode, ID 0.

| API | Versions |
| --- | --- |
| ApiVersions, Metadata, DescribeCluster | 0-4, 0-12, 0-1 |
| Produce, Fetch, ListOffsets | 3-13, 4-18, 1-7 |
| InitProducerId, DescribeProducers, OffsetForLeaderEpoch | 0-4, 0, 2-4 |
| FindCoordinator, JoinGroup, SyncGroup | 0-4, 0-9, 0-5 |
| Heartbeat, LeaveGroup, ListGroups, DescribeGroups, DeleteGroups | 0-4, 0-5, 0-5, 0-5, 0-2 |
| OffsetCommit, OffsetFetch, OffsetDelete | 2-10, 1-10, 0 |
| CreateTopics, DeleteTopics, CreatePartitions, DeleteRecords | 0-4, 0-3, 0-1, 0-1 |
| DescribeConfigs, AlterConfigs, IncrementalAlterConfigs | 1-4, 0-2, 0-1 |

Produce v13, Fetch v13 and later, OffsetCommit v10 and OffsetFetch v10 address a topic by ID. The controller restores this mapping from the replicated catalog. A pending fetch for a retired ID returns `UNKNOWN_TOPIC_ID` when the catalog changes.

Classic consumers vote for the first assignment protocol in their preference list that every member supports. Set a distinct `group.instance.id` for each static consumer. A replacement with the same instance ID and selected protocol keeps its assignment and generation in a stable group. The coordinator fences the previous owner. During a rebalance, consumers can finish commits while they revoke partitions and resume committing after assignment.

The Kafka listener accepts frames up to 32 MiB. Fetch responses use a 32 MiB record budget, with progress for the first complete batch. Long polls wait up to 30 seconds. The embedded API exposes offsets as `bigint`, record values as bytes or null, headers as ordered entries, and typed `RedpandaError` instances carrying Kafka error codes.

## HTTP surfaces

The [Admin API](https://docs.redpanda.com/api/doc/admin/) exposes the following operations on the admin listener.

| Method | Path |
| --- | --- |
| GET | `/v1/status/ready`, `/v1/cluster/health_overview`, `/v1/cluster/uuid`, `/v1/cluster_view` |
| GET | `/v1/node_config`, `/v1/brokers`, `/v1/brokers/{id}` |
| GET | `/v1/partitions`, `/v1/partitions/local`, `/v1/partitions/kafka/{topic}`, `/v1/partitions/kafka/{topic}/{partition}` |
| POST | `/v1/partitions/kafka/{topic}/{partition}/transfer_leadership?target={id}`, `/v1/raft/{group}/transfer_leadership?target={id}` |
| GET | `/metrics`, `/public_metrics` in Prometheus text format |

Send transfers to the current leader and choose a caught-up follower. Group 0 is the controller. Check the partition endpoint for the newly elected leader. Admin offsets use decimal strings to preserve integer precision.

### HTTP Proxy

The optional [HTTP Proxy](https://docs.redpanda.com/api/doc/http-proxy/) uses a Kafka client connected to the advertised brokers. Readiness is available at `GET /status/ready`. List topics and brokers at `GET /topics` and `GET /brokers`. Use `POST /topics/{topic}` and `GET /topics/{topic}/partitions/{partition}/records` as shown in the [quick start](README.md#start-a-server).

Use `application/vnd.kafka.json.v2+json` for JSON values and `application/vnd.kafka.binary.v2+json` for Base64. Requests accept up to 8 MiB. Fetch query options include `timeout` in milliseconds and `max_bytes`. The first full record can exceed the requested budget. Large offsets above JavaScript's safe integer range use decimal strings.

1. Create a consumer with `POST /consumers/load` and `{"name":"worker","format":"json","auto.offset.reset":"earliest"}`.
2. Use the returned `base_uri` for this consumer. Send `POST /subscription` with `{"topics":["purchases"]}`.
3. Fetch with `GET /records?timeout=1000`. After processing the response, send `POST /offsets` with `{}` to commit current positions. Alternatively send `{"partitions":[{"topic":"purchases","partition":0,"offset":1}]}` to commit a specific next offset.
4. Read saved positions with `GET /offsets`. Send `DELETE` to the instance URI when finished.

Each instance accepts one in-flight request. Idle instances expire after five minutes. Committed offsets stay with the group when an instance closes.

## Verification

Run the fast suite using `npm test`. It includes three-process elections, abrupt exits, loss of a quorum, replacement of an uncommitted suffix, controller and data checkpoint recovery, client rebalances, malformed frames, retention and HTTP calls. The following checks are local and optional.

| Command | Setup and result |
| --- | --- |
| `npm run coverage` | Reports line, branch and function coverage for compiled broker modules. |
| `npm run test:package` | Packs and installs the tarball in a clean project, compiles a strict TypeScript consumer and exercises the installed CLI. |
| `npm run test:failover` | Keeps an idempotent producer connected through three abrupt leader exits and checks every offset and value. |
| `npm run test:stress -- 250000` | Writes numbered, compressed records to four partitions and verifies every value and offset after reopening the store. |
| `npm run test:rpk` | Set `RPK` to an [rpk executable](https://docs.redpanda.com/cloud-data-platform/manage/rpk/rpk-install/) or use the one on PATH. Checks health, topic lifecycle and record delivery. |
| `npm run test:java` | Use JDK 17+ and set `KAFKA_CLASSPATH` to the Kafka client and SLF4J jars. Exercises the Java admin, idempotent producer and a static consumer restart. |
| `npm run test:python` | Set `PYTHON` to a Python interpreter with `confluent-kafka` installed. Exercises Snappy with the librdkafka producer and consumer. |
| `npm run demo:checkpoints` | Install `lakecheckpoints` locally or build the sibling `lakecheckpoints-typescript` project. A file archive and SQLite warehouse recover after a lost commit response. |
