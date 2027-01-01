import { randomBytes } from 'node:crypto';
import { isIP } from 'node:net';

export interface BrokerMember {
  nodeId: number;
  host: string;
  port: number;
  rpcPort: number;
}

export interface RedpandaOptions {
  /** A private in-memory database is used when omitted. */
  dataDirectory?: string;
  host?: string;
  port?: number;
  advertisedHost?: string;
  adminHost?: string;
  proxyHost?: string;
  /** Enable the HTTP Proxy on this port. Use 0 for an ephemeral port. */
  proxyPort?: number;
  /** Use 0 for an ephemeral port or false to disable HTTP. */
  adminPort?: number | false;
  nodeId?: number;
  clusterId?: string;
  /** Fixed membership, including this node. */
  members?: readonly BrokerMember[];
  rpcToken?: string;
  autoCreateTopics?: boolean;
  defaultPartitions?: number;
  defaultReplicationFactor?: number;
  maxMessageBytes?: number;
  onError?: (error: Error) => void;
}

export interface BrokerAddress {
  host: string;
  port: number;
  brokers: string[];
  adminUrl: string | null;
  proxyUrl: string | null;
  nodeId: number;
  clusterId: string;
}

export function endpoint(host: string, port: number) {
  return (isIP(host) === 6 ? '[' + host + ']' : host) + ':' + port;
}

function integer(n: number, label: string, min = 0, max = 65535) {
  if (!Number.isInteger(n) || n < min || n > max)
    throw new RangeError(`${label} must be an integer in [${min}, ${max}]`);
  return n;
}

function hostname(s: string) {
  if (typeof s !== 'string' || (!isIP(s) && !/^[a-zA-Z0-9._-]+$/.test(s)))
    throw new Error('Invalid host');
  return s;
}

export function configure(opts: RedpandaOptions) {
  const nodeId = integer(opts.nodeId ?? 0, 'nodeId', 0, 2147483647);
  const fixed = opts.members !== undefined;
  if (fixed && !Array.isArray(opts.members)) throw new TypeError('Expected an array of members');
  if (opts.autoCreateTopics !== undefined && typeof opts.autoCreateTopics !== 'boolean')
    throw new TypeError('Expected a boolean autoCreateTopics option');
  if (opts.dataDirectory !== undefined && typeof opts.dataDirectory !== 'string')
    throw new TypeError('Expected a data directory path');
  const members =
    opts.members
      ?.map((m) => ({
        nodeId: integer(m.nodeId, 'member nodeId', 0, 2147483647),
        host: hostname(m.host),
        port: integer(m.port, 'Kafka port', 1),
        rpcPort: integer(m.rpcPort, 'RPC port', 1),
      }))
      .sort((a, b) => a.nodeId - b.nodeId) ?? [];
  const me = members.find((m) => m.nodeId === nodeId);
  if (fixed) {
    if (!me || new Set(members.map((m) => m.nodeId)).size !== members.length)
      throw new Error('Members need unique IDs and must include nodeId');
    const addresses = members.flatMap((m) => [endpoint(m.host, m.port), endpoint(m.host, m.rpcPort)]);
    if (new Set(addresses).size !== addresses.length)
      throw new Error('Each Kafka and RPC endpoint must be unique');
    if (!opts.clusterId || !opts.dataDirectory || opts.dataDirectory === ':memory:')
      throw new Error('Fixed membership requires clusterId and a durable dataDirectory');
    if (
      (opts.port !== undefined && opts.port !== me.port) ||
      (opts.advertisedHost && opts.advertisedHost !== me.host)
    )
      throw new Error('Kafka endpoint must match the configured member');
  }
  if (
    opts.clusterId !== undefined &&
    (typeof opts.clusterId !== 'string' || !/^[A-Za-z0-9._-]{1,128}$/.test(opts.clusterId))
  )
    throw new Error('Invalid clusterId');
  if (
    opts.rpcToken !== undefined &&
    (typeof opts.rpcToken !== 'string' || !/^[!-~]{1,512}$/.test(opts.rpcToken))
  )
    throw new Error('Invalid RPC token');
  if (opts.dataDirectory === '') throw new Error('Provide a data directory or omit dataDirectory');
  const host = hostname(opts.host ?? me?.host ?? '127.0.0.1');
  const advertisedHost = hostname(me?.host ?? opts.advertisedHost ?? host);
  const port = integer(me?.port ?? opts.port ?? 0, 'port');
  if (!fixed) members.push({ nodeId, host: advertisedHost, port, rpcPort: 0 });
  return {
    nodeId,
    host,
    port,
    advertisedHost,
    members,
    fixed,
    rpcPort: me?.rpcPort ?? 0,
    rpcToken: opts.rpcToken,
    proxyHost: hostname(opts.proxyHost ?? '127.0.0.1'),
    proxyPort: opts.proxyPort === undefined ? undefined : integer(opts.proxyPort, 'proxyPort'),
    adminHost: hostname(opts.adminHost ?? '127.0.0.1'),
    adminPort: opts.adminPort === false ? (false as const) : integer(opts.adminPort ?? 0, 'adminPort'),
    dataDirectory: opts.dataDirectory ?? ':memory:',
    clusterId: opts.clusterId ?? randomBytes(16).toString('base64url'),
    explicitId: opts.clusterId !== undefined,
    autoCreateTopics: opts.autoCreateTopics ?? true,
    defaultPartitions: integer(opts.defaultPartitions ?? 1, 'defaultPartitions', 1, 10000),
    defaultReplicationFactor: integer(
      opts.defaultReplicationFactor ?? Math.min(3, members.length),
      'defaultReplicationFactor',
      1,
      members.length,
    ),
    maxMessageBytes: integer(opts.maxMessageBytes ?? 1048576, 'maxMessageBytes', 61, 8 * 1024 * 1024),
    onError: opts.onError ?? ((err: Error) => console.error(err)),
  };
}

export type Config = ReturnType<typeof configure>;
