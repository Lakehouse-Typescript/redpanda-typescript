import { createServer, type ServerResponse, type IncomingMessage } from 'node:http';
import type { Cluster } from './cluster.js';
import { offsetKey } from './controller.js';
import type { KafkaServer } from './kafka/server.js';
import { RedpandaError } from './errors.js';
import { connections, listen } from './network.js';

export function partitions(cluster: Cluster) {
  return [...cluster.controller.topics.values()].flatMap((t) =>
    t.replicas.map((nodes, index) => {
      const { leader, term, inSync } = cluster.describe(t, index);
      const replica = cluster.replicas.get(offsetKey(t.id, index));
      return {
        ns: 'kafka',
        topic: t.name,
        partition_id: index,
        raft_group_id: t.groups[index]!,
        leader_id: leader,
        leader_epoch: term,
        replicas: nodes.map((node_id) => ({ node_id, core: 0 })),
        status: leader < 0 ? 'leaderless' : 'done',
        in_sync_replicas: inSync,
        ...(replica
          ? {
              log_start_offset: String(replica.state.start),
              high_watermark: String(replica.state.end),
              raft_state: replica.group.status,
            }
          : {}),
      };
    }),
  );
}

export function health(cluster: Cluster) {
  const all_nodes = cluster.cfg.members.map((m) => m.nodeId);
  const nodes_down = all_nodes.filter((id) => cluster.down(id));
  const leaderless_partitions: string[] = [],
    under_replicated_partitions: string[] = [];
  for (const p of partitions(cluster)) {
    const name = 'kafka/' + p.topic + '/' + p.partition_id;
    if (p.leader_id === -1) leaderless_partitions.push(name);
    if (p.in_sync_replicas.length < p.replicas.length) under_replicated_partitions.push(name);
  }
  const controller_id = cluster.control.leader;
  return {
    all_nodes,
    controller_id,
    nodes_down,
    leaderless_partitions,
    under_replicated_partitions,
    is_healthy:
      controller_id >= 0 &&
      !nodes_down.length &&
      !leaderless_partitions.length &&
      !under_replicated_partitions.length,
    bytes_in_cloud_storage: -1,
  };
}

function metrics(cluster: Cluster, kafka: KafkaServer) {
  const rows = [
    '# TYPE redpanda_kafka_requests_total counter',
    'redpanda_kafka_requests_total ' + kafka.requests,
    '# TYPE redpanda_kafka_request_errors_total counter',
    'redpanda_kafka_request_errors_total ' + kafka.errors,
    '# TYPE redpanda_cluster_healthy gauge',
    'redpanda_cluster_healthy ' + Number(health(cluster).is_healthy),
  ];
  for (const { group, state, name, partition } of cluster.replicas.values()) {
    const labels =
      '{redpanda_namespace="kafka",redpanda_topic="' +
      name +
      '",redpanda_partition="' +
      partition +
      '"} ';
    rows.push(
      'redpanda_kafka_max_offset' + labels + (state.end - 1n),
      'redpanda_kafka_start_offset' + labels + state.start,
      'redpanda_raft_leader' + labels + Number(group.ready),
      'redpanda_raft_committed_offset' + labels + group.log.committed,
    );
  }
  return rows.join('\n') + '\n';
}

export class Admin {
  private server = createServer({ requestTimeout: 10000 }, (req, res) => {
    this.handle(req, res).catch((e) => {
      const expected = e instanceof RedpandaError;
      res
        .writeHead(expected ? 409 : 500, { 'content-type': 'application/json' })
        .end(JSON.stringify({ message: expected ? e.message : 'Server error' }));
      if (!expected) this.c.cfg.onError(e);
    });
  });
  close = connections(this.server);
  constructor(
    private c: Cluster,
    private kafka: KafkaServer,
  ) {
    this.server.headersTimeout = 5000;
  }
  start(port: number) {
    return listen(this.server, this.c.cfg.adminHost, port);
  }

  private async handle(req: IncomingMessage, res: ServerResponse) {
    req.resume();
    const json = (data: unknown, status = 200) =>
      res
        .writeHead(status, { 'content-type': 'application/json', 'cache-control': 'no-store' })
        .end(JSON.stringify(data));
    const url = URL.parse(req.url ?? '/', 'http://localhost');
    if (!url) return json({ message: 'Invalid request URL' }, 400);
    const path = url.pathname;
    const c = this.c;
    const brokers = c.cfg.members.map((m) => ({
      node_id: m.nodeId,
      num_cores: 1,
      membership_status: 'active',
      is_alive: !c.down(m.nodeId),
      internal_rpc_address: m.host,
      internal_rpc_port: m.rpcPort,
    }));
    if (req.method === 'GET') {
      switch (path) {
        case '/v1/status/ready':
          return json({ status: c.control.leader >= 0 ? 'ready' : 'booting' });
        case '/v1/cluster/health_overview':
          return json(health(c));
        case '/v1/cluster/uuid':
          return json({ cluster_uuid: c.cfg.clusterId });
        case '/v1/brokers':
          return json(brokers);
        case '/v1/cluster_view':
          return json({ version: c.control.log.committed, brokers });
        case '/v1/partitions':
          return json(partitions(c));
        case '/v1/partitions/local':
          return json(partitions(c).filter((p) => p.raft_state !== undefined));
        case '/v1/node_config':
          return json({
            node_id: c.id,
            kafka_api: [{ address: c.cfg.host, port: c.cfg.port }],
            rpc_server: { address: c.cfg.host, port: c.cfg.rpcPort },
          });
        case '/metrics':
        case '/public_metrics':
          return res
            .writeHead(200, { 'content-type': 'text/plain; version=0.0.4; charset=utf-8' })
            .end(metrics(c, this.kafka));
      }
      const broker = brokers.find((m) => path === '/v1/brokers/' + m.node_id);
      if (broker) return json(broker);
      const match = /^\/v1\/partitions\/kafka\/([\w.-]+)(?:\/(\d+))?$/.exec(path);
      if (match) {
        const list = partitions(c).filter((p) => p.topic === match[1]);
        if (list.length && match[2] === undefined) return json(list);
        const item = list[Number(match[2])];
        if (item) return json(item);
      }
    } else if (req.method === 'POST') {
      const match = /^\/v1\/partitions\/kafka\/([\w.-]+)\/(\d+)\/transfer_leadership$/.exec(path);
      const raft = /^\/v1\/raft\/(\d+)\/transfer_leadership$/.exec(path);
      if (match || raft) {
        const id = url.searchParams.get('target');
        if (id !== null && !/^\d+$/.test(id)) return json({ message: 'Expected a node ID' }, 400);
        const p = partitions(c).find((p) =>
          raft
            ? p.raft_group_id === Number(raft[1])
            : p.topic === match![1] && p.partition_id === Number(match![2]),
        );
        const group = raft?.[1] === '0' ? c.control : p ? c.local(p.topic, p.partition_id).group : null;
        if (group) {
          await group.transfer(id === null ? undefined : Number(id));
          return json({});
        }
      }
    } else return json({ message: 'Use GET or POST' }, 405);
    return json({ message: 'Unknown resource' }, 404);
  }
}
