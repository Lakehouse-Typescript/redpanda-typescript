#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { readFileSync } from 'node:fs';
import { createRedpandaServer, type RedpandaOptions } from './index.js';

const help = `Usage: redpanda-typescript [start] [options]

  --config FILE          Broker options as JSON, including members for a cluster
  --data-dir DIR         Durable storage (default ./redpanda-data)
  --host HOST            Kafka and peer bind address (default 127.0.0.1)
  --port PORT            Kafka port (default 9092, 0 picks a free port)
  --admin-host HOST      HTTP bind address (default 127.0.0.1)
  --admin-port PORT      HTTP port (default 9644, 0 picks a free port)
  --proxy-port PORT      Enable the HTTP Proxy (0 picks a free port)
  --proxy-host HOST      Proxy bind address (default 127.0.0.1)
  --no-admin             Disable the HTTP listener
  --no-auto-create       Require explicit topic creation
  --node-id ID           Member ID (default 0)
  --cluster-id ID        Persistent cluster identifier
  --help, -h             Print usage
  --version, -v          Print package version`;

async function main() {
  const args = process.argv.slice(2);
  if (args[0] === 'start') args.shift();
  const { values: v } = parseArgs({
    args,
    options: {
      config: { type: 'string' },
      'data-dir': { type: 'string' },
      host: { type: 'string' },
      port: { type: 'string' },
      'proxy-host': { type: 'string' },
      'proxy-port': { type: 'string' },
      'admin-host': { type: 'string' },
      'admin-port': { type: 'string' },
      'no-admin': { type: 'boolean' },
      'no-auto-create': { type: 'boolean' },
      'node-id': { type: 'string' },
      'cluster-id': { type: 'string' },
      help: { type: 'boolean', short: 'h' },
      version: { type: 'boolean', short: 'v' },
    },
  });
  if (v.help) return console.log(help);
  if (v.version)
    return console.log(
      JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')).version,
    );
  const cfg: RedpandaOptions = v.config ? JSON.parse(readFileSync(v.config, 'utf8')) : {};
  if (!cfg || typeof cfg !== 'object' || Array.isArray(cfg))
    throw new TypeError('Expected a broker configuration object');
  for (const name of ['port', 'node-id', 'proxy-port', 'admin-port'] as const) {
    if (v[name] !== undefined && !/^\d+$/.test(v[name]))
      throw new TypeError('Expected a nonnegative integer for --' + name);
  }
  cfg.dataDirectory = v['data-dir'] ?? cfg.dataDirectory ?? './redpanda-data';
  if (v.host !== undefined) cfg.host = v.host;
  if (v.port !== undefined) cfg.port = Number(v.port);
  if (!cfg.members) cfg.port ??= 9092;
  if (v['proxy-host'] !== undefined) cfg.proxyHost = v['proxy-host'];
  if (v['proxy-port'] !== undefined) cfg.proxyPort = Number(v['proxy-port']);
  if (v['admin-host'] !== undefined) cfg.adminHost = v['admin-host'];
  if (v['admin-port'] !== undefined) cfg.adminPort = Number(v['admin-port']);
  cfg.adminPort ??= 9644;
  if (v['no-admin']) cfg.adminPort = false;
  if (v['no-auto-create']) cfg.autoCreateTopics = false;
  if (v['node-id'] !== undefined) cfg.nodeId = Number(v['node-id']);
  if (v['cluster-id'] !== undefined) cfg.clusterId = v['cluster-id'];
  if (process.env.REDPANDA_RPC_TOKEN) cfg.rpcToken = process.env.REDPANDA_RPC_TOKEN;
  cfg.onError = (e) => {
    console.error(e);
    process.exitCode = 1;
  };
  const broker = createRedpandaServer(cfg);
  const address = await broker.start();
  console.log(JSON.stringify(address));
  const stop = () => {
    void broker.close().catch((e) => {
      console.error(e);
      process.exitCode = 1;
    });
  };
  process.once('SIGINT', stop);
  process.once('SIGTERM', stop);
}

main().catch((e) => {
  console.error(e.message);
  process.exitCode = 1;
});
