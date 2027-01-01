import { randomUUID } from 'node:crypto';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import {
  KafkaClient,
  type KafkaConsumer,
  type KafkaConsumerRecord,
  type KafkaConsumerPartition,
} from 'kafka-platform/client';
import type { Cluster } from './cluster.js';
import { listen, connections } from './network.js';
import { endpoint } from './options.js';

type Format = 'json' | 'binary';
type Body = Record<string, unknown>;
interface Instance {
  consumer: KafkaConsumer;
  format: Format;
  busy: boolean;
  touched: number;
  timeout: number;
}
const common = 'application/vnd.kafka.v2+json';
const media = (format: Format) => 'application/vnd.kafka.' + format + '.v2+json';
const maxBytes = 8 * 1024 * 1024;
class ProxyError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

function object(value: unknown): Body {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    throw new ProxyError(400, 'Expected a JSON object');
  return value as Body;
}
function list(value: unknown) {
  if (!Array.isArray(value)) throw new ProxyError(400, 'Expected an array');
  return value as unknown[];
}
function name(value: unknown) {
  if (typeof value !== 'string' || !value || value.length > 249)
    throw new ProxyError(400, 'Expected a nonempty name');
  return value;
}
function integer(value: unknown, maximum = Number.MAX_SAFE_INTEGER, min = 0) {
  if (
    (typeof value !== 'string' && typeof value !== 'number') ||
    !/^\d+$/.test(String(value)) ||
    Number(value) > maximum ||
    Number(value) < min
  )
    throw new ProxyError(400, 'Expected an integer between ' + min + ' and ' + maximum);
  return Number(value);
}
function offset(value: unknown) {
  if (typeof value === 'string' && /^\d{1,19}$/.test(value) && BigInt(value) <= 0x7fff_ffff_ffff_ffffn)
    return BigInt(value);
  return BigInt(integer(value));
}
function external(value: bigint) {
  return value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : String(value);
}
function format(header: string | undefined, fallback: Format, status: number): Format {
  const type = header?.split(/[;,]/)[0]?.trim();
  if (!type || type === '*/*' || type === common) return fallback;
  if (type === media('json') || type === 'application/json') return 'json';
  if (type === media('binary')) return 'binary';
  throw new ProxyError(status, 'Choose a Kafka v2 JSON or binary media type');
}
function encode(value: unknown, f: Format) {
  if (value === undefined || value === null) return null;
  if (f === 'json') return JSON.stringify(value);
  if (typeof value !== 'string' || Buffer.from(value, 'base64').toString('base64') !== value)
    throw new ProxyError(400, 'Expected a Base64 string');
  return Buffer.from(value, 'base64');
}
function decode(value: Uint8Array | null, f: Format) {
  if (value === null) return null;
  const bytes = Buffer.from(value);
  if (f === 'binary') return bytes.toString('base64');
  try {
    return JSON.parse(bytes.toString());
  } catch {
    throw new ProxyError(422, 'Record contains non-JSON data. Select binary format.');
  }
}
function record(r: KafkaConsumerRecord, f: Format) {
  return {
    topic: r.topic,
    partition: r.partition,
    offset: external(r.offset),
    key: decode(r.key, f),
    value: decode(r.value, f),
  };
}
async function body(req: IncomingMessage): Promise<Body> {
  const chunks: Buffer[] = [];
  let size = 0;
  let exceeded = false;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > maxBytes) exceeded = true;
    else chunks.push(chunk);
  }
  if (exceeded) throw new ProxyError(413, 'Request exceeds 8 MiB');
  if (!size) return {};
  try {
    return object(JSON.parse(Buffer.concat(chunks).toString()));
  } catch {
    throw new ProxyError(400, 'Expected a JSON object');
  }
}
function coordinates(raw: unknown) {
  const item = object(raw);
  return { topic: name(item.topic), partition: integer(item.partition, 2147483647) };
}

export class ProxyServer {
  private server = createServer({ requestTimeout: 30000 }, (req, res) => {
    this.handle(req, res).catch((e) => {
      if (res.destroyed) return;
      const status = e instanceof ProxyError ? e.status : 503;
      res.writeHead(status, { 'content-type': 'application/json' }).end(
        JSON.stringify({
          error_code: status,
          message: e instanceof ProxyError ? e.message : 'Kafka request failed',
        }),
      );
    });
  });
  private shutdown = connections(this.server);
  private client: KafkaClient;
  private instances = new Map<string, Instance>();
  private base = '';
  private timer: NodeJS.Timeout;
  private stop = new AbortController();
  constructor(
    private cluster: Cluster,
    brokers: string[],
  ) {
    this.client = new KafkaClient({ brokers, clientId: 'redpanda-http', requestTimeoutMs: 35000 });
    this.timer = setInterval(() => {
      for (const [key, instance] of this.instances) {
        if (!instance.busy && Date.now() - instance.touched > 300000) {
          this.instances.delete(key);
          instance.consumer.close().catch((e) => cluster.cfg.onError(e));
        }
      }
    }, 30000);
    this.timer.unref();
  }

  async start(host: string, port: number) {
    const actual = await listen(this.server, host, port);
    let advertised = host;
    if (host === '0.0.0.0' || host === '::') {
      advertised = this.cluster.cfg.advertisedHost;
      if (advertised === '0.0.0.0' || advertised === '::')
        advertised = host === '::' ? '::1' : '127.0.0.1';
    }
    this.base = 'http://' + endpoint(advertised, actual);
    return this.base;
  }

  async close() {
    clearInterval(this.timer);
    this.stop.abort();
    await this.shutdown();
    await Promise.allSettled(
      [...this.instances.values()].map((i) => i.consumer.close({ timeoutMs: 1000 })),
    );
    this.instances.clear();
    await this.client.disconnectAsync();
  }

  private async produce(topic: string, req: IncomingMessage) {
    const f = format(req.headers['content-type'], 'binary', 415);
    const input = await body(req);
    const messages = list(input.records).map((raw) => {
      const r = object(raw);
      if (!Object.hasOwn(r, 'value')) throw new ProxyError(400, 'Expected a record value');
      return {
        key: encode(r.key, f),
        value: encode(r.value, f),
        ...(r.partition == null ? {} : { partition: integer(r.partition, 2147483647) }),
      };
    });
    if (!messages.length) throw new ProxyError(400, 'Provide at least one record');
    const t = this.cluster.controller.topics.get(topic);
    if (!t && !this.cluster.cfg.autoCreateTopics) throw new ProxyError(404, 'Unknown topic');
    if (
      messages.some(
        (m) =>
          m.partition !== undefined &&
          m.partition >= (t?.replicas.length ?? this.cluster.cfg.defaultPartitions),
      )
    )
      throw new ProxyError(404, 'Unknown partition');
    const results = await this.client.send({ topic, messages, acks: -1 });
    return {
      offsets: results.map((r) => ({ partition: r.partition, offset: external(r.baseOffset!) })),
    };
  }

  private async fetchPartition(at: KafkaConsumerPartition, url: URL, f: Format) {
    const { topic, partition } = at;
    if (!this.cluster.controller.topics.get(topic)?.replicas[partition])
      throw new ProxyError(404, 'Unknown topic or partition');
    const start = offset(url.searchParams.get('offset') ?? 0);
    const timeout = integer(url.searchParams.get('timeout') ?? 1000, 30000);
    const limit = integer(url.searchParams.get('max_bytes') ?? 1048576, maxBytes, 1);
    const c = this.client.consumer({
      autoOffsetReset: 'none',
      fetchMaxWaitMs: Math.max(timeout, 1),
      fetchMaxBytes: limit,
      partitionFetchMaxBytes: limit,
      maxPollRecords: 100000,
    });
    try {
      await c.assign([at]);
      await c.seek(at, start);
      const records = await c.poll({ signal: this.stop.signal });
      return records.map((r) => record(r, f));
    } finally {
      await c.close();
    }
  }

  private async create(group: string, req: IncomingMessage) {
    const data = await body(req);
    const id = name(data.name ?? randomUUID());
    const key = JSON.stringify([group, id]);
    if (this.instances.has(key)) throw new ProxyError(409, 'Consumer already exists');
    const f = data.format ?? 'binary';
    if (f !== 'binary' && f !== 'json') throw new ProxyError(400, 'Choose binary or json');
    const reset = data['auto.offset.reset'] ?? 'latest';
    if (reset !== 'earliest' && reset !== 'latest')
      throw new ProxyError(400, 'Choose earliest or latest');
    const timeout = integer(data['consumer.request.timeout.ms'] ?? 1000, 30000, 1);
    const consumer = this.client.consumer({
      groupId: group,
      autoOffsetReset: reset,
      enableAutoCommit: String(data['auto.commit.enable'] ?? 'false') === 'true',
      fetchMinBytes: integer(data['fetch.min.bytes'] ?? 1, maxBytes),
      fetchMaxWaitMs: Math.min(250, timeout),
      fetchMaxBytes: maxBytes,
    });
    this.instances.set(key, { consumer, format: f, busy: false, touched: Date.now(), timeout });
    return {
      instance_id: id,
      base_uri:
        this.base + '/consumers/' + encodeURIComponent(group) + '/instances/' + encodeURIComponent(id),
    };
  }

  private async poll(i: Instance, url: URL, res: ServerResponse) {
    const timeout = integer(url.searchParams.get('timeout') ?? i.timeout, 30000);
    const limit = integer(url.searchParams.get('max_bytes') ?? maxBytes, maxBytes, 1);
    const deadline = Date.now() + timeout;
    let rows: readonly KafkaConsumerRecord[];
    do {
      rows = await i.consumer.poll({ signal: this.stop.signal });
    } while (!res.destroyed && !rows.length && Date.now() < deadline);
    const result = [];
    let bytes = 0;
    let consumed = 0;
    try {
      if (res.destroyed) return [];
      for (const row of rows) {
        bytes += (row.key?.length ?? 0) + (row.value?.length ?? 0);
        if (bytes > limit && result.length) break;
        result.push(record(row, i.format));
      }
      consumed = result.length;
    } finally {
      // Rewind the whole response on a decoding error, or just its undelivered suffix.
      const rewound = new Set<string>();
      for (const r of rows.slice(consumed)) {
        const key = r.topic + '/' + r.partition;
        if (rewound.has(key)) continue;
        await i.consumer.seek({ topic: r.topic, partition: r.partition }, r.offset);
        rewound.add(key);
      }
    }
    return result;
  }

  private async handle(req: IncomingMessage, res: ServerResponse) {
    const send = (data?: unknown, type = common, status = 200) =>
      res
        .writeHead(data === undefined ? 204 : status, { 'content-type': type })
        .end(JSON.stringify(data));
    const url = new URL(req.url ?? '/', 'http://localhost');
    const { method } = req;
    const path = url.pathname;
    if (method === 'GET') {
      if (path === '/status/ready') {
        const ready = this.cluster.control.leader >= 0;
        return send({ status: ready ? 'ready' : 'booting' }, 'application/json', ready ? 200 : 503);
      }
      if (path === '/topics') return send([...this.cluster.controller.topics.keys()].sort());
      if (path === '/brokers') return send({ brokers: this.cluster.cfg.members.map((m) => m.nodeId) });
      const m = /^\/topics\/([\w.-]+)\/partitions\/(\d+)\/records$/.exec(path);
      if (m) {
        const f = format(req.headers.accept, 'binary', 406);
        return send(
          await this.fetchPartition({ topic: m[1]!, partition: integer(m[2]) }, url, f),
          media(f),
        );
      }
    }
    const topic = /^\/topics\/([\w.-]+)$/.exec(path);
    if (topic && method === 'POST') return send(await this.produce(topic[1]!, req));
    const route =
      /^\/consumers\/([^/]+)(?:\/instances\/([^/]+)(?:\/(subscription|records|offsets))?)?$/.exec(path);
    if (!route) throw new ProxyError(404, 'Unknown endpoint');
    const group = decodeURIComponent(route[1]!);
    if (!route[2] && method === 'POST') return send(await this.create(group, req));
    const key = JSON.stringify([group, decodeURIComponent(route[2] ?? '')]);
    const i = this.instances.get(key);
    if (!i) throw new ProxyError(404, 'Unknown consumer instance');
    if (i.busy) throw new ProxyError(409, 'Consumer already has a request in flight');
    i.busy = true;
    try {
      if (!route[3] && method === 'DELETE') {
        this.instances.delete(key);
        await i.consumer.close();
        return send();
      }
      if (route[3] === 'subscription' && method === 'POST') {
        const topics = list((await body(req)).topics).map(name);
        if (!topics.length) throw new ProxyError(400, 'Choose at least one topic');
        await i.consumer.subscribe(topics);
        return send();
      }
      if (route[3] === 'records' && method === 'GET') {
        if (format(req.headers.accept, i.format, 406) !== i.format)
          throw new ProxyError(406, 'Match the consumer format');
        const rows = await this.poll(i, url, res);
        if (!res.destroyed) send(rows, media(i.format));
        return;
      }
      if (route[3] === 'offsets' && method === 'GET') {
        const data = await body(req);
        const parts = data.partitions ? list(data.partitions).map(coordinates) : i.consumer.assignment;
        const offsets = await i.consumer.committed(parts);
        return send({
          offsets: offsets.map((p) => ({
            topic: p.topic,
            partition: p.partition,
            offset: external(p.offset ?? -1n),
            metadata: p.metadata ?? '',
          })),
        });
      }
      if (route[3] === 'offsets' && method === 'POST') {
        const data = await body(req);
        const parts = list(data.partitions ?? data.offsets ?? []).map((raw) => ({
          ...coordinates(raw),
          offset: offset(object(raw).offset),
        }));
        await i.consumer.commit(parts.length ? parts : undefined);
        return send();
      }
      throw new ProxyError(405, 'Unsupported method');
    } finally {
      i.busy = false;
      i.touched = Date.now();
    }
  }
}
