import { once } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { KafkaDecoder, KafkaEncoder } from 'kafka-platform/protocol/codec';
import {
  KafkaFrameDecoder,
  requestHeaderVersionForApi,
  responseHeaderVersionForApi,
} from 'kafka-platform/protocol/frame';
import { unsupportedVersion } from 'kafka-platform/protocol/error-codes';
import type { Cluster } from '../cluster.js';
import { listen, connections } from '../network.js';
import { describeProducers, offsetForEpoch, deleteOffsets } from './inspection.js';
import { Groups, coordinator } from './groups.js';
import { fetchOffsets, commitOffsets } from './offsets.js';
import { metadata, describeCluster } from './metadata.js';
import { topics, deleteRecords, describeConfigs, alterConfigs } from './topics.js';
import { produce, fetchRecords, listOffsets, initProducer } from './records.js';

const versions: [number, number, number][] = [
  [0, 3, 13],
  [1, 4, 18],
  [2, 1, 7],
  [3, 0, 12],
  [8, 2, 10],
  [9, 1, 10],
  [10, 0, 4],
  [11, 0, 9],
  [12, 0, 4],
  [13, 0, 5],
  [14, 0, 5],
  [15, 0, 5],
  [16, 0, 5],
  [18, 0, 4],
  [19, 0, 4],
  [20, 0, 3],
  [21, 0, 1],
  [22, 0, 4],
  [23, 2, 4],
  [32, 1, 4],
  [33, 0, 2],
  [37, 0, 1],
  [42, 0, 2],
  [44, 0, 1],
  [47, 0, 0],
  [60, 0, 1],
  [61, 0, 0],
];

function apiVersions(v: number) {
  const supported = v >= 0 && v <= 4;
  const flexible = supported && v >= 3;
  const out = new KafkaEncoder().writeInt16(supported ? 0 : unsupportedVersion);
  if (flexible) out.writeUnsignedVarInt(versions.length + 1);
  else out.writeInt32(versions.length);
  for (const [key, min, max] of versions) {
    out.writeInt16(key).writeInt16(min).writeInt16(max);
    if (flexible) out.writeTaggedFields();
  }
  if (supported && v >= 1) out.writeInt32(0);
  if (flexible) out.writeTaggedFields();
  return out.toUint8Array();
}

export class KafkaServer {
  private server = createServer((socket) => {
    void this.accept(socket);
  });
  private shutdown = connections(this.server);
  private groups: Groups;
  requests = 0;
  errors = 0;
  constructor(private cluster: Cluster) {
    this.groups = new Groups(cluster);
  }
  start() {
    return listen(this.server, this.cluster.cfg.host, this.cluster.cfg.port);
  }
  close() {
    this.groups.close();
    return this.shutdown();
  }

  private async accept(socket: Socket) {
    const abort = new AbortController();
    const frames = new KafkaFrameDecoder(32 * 1024 * 1024);
    socket.setNoDelay(true);
    socket.on('close', () => abort.abort());
    socket.on('error', () => abort.abort());
    try {
      for await (const chunk of socket) {
        for (const frame of frames.push(chunk)) {
          if (socket.destroyed) return;
          const d = new KafkaDecoder(frame);
          const key = d.readInt16(),
            v = d.readInt16(),
            id = d.readInt32(),
            client = d.readNullableString() ?? '';
          if (requestHeaderVersionForApi(key, v) === 2) d.readTaggedFields();
          if (key !== 18 && !versions.some(([k, a, b]) => key === k && v >= a && v <= b))
            throw new Error('Unsupported Kafka API ' + key + ' v' + v);
          this.requests++;
          const body = await this.dispatch(
            key,
            v,
            d.readRawBytesView(d.remaining),
            client,
            socket.remoteAddress ?? '',
            abort.signal,
          );
          if (!body || socket.destroyed) continue;
          const header = responseHeaderVersionForApi(key, v) === 1 ? 9 : 8;
          const reply = Buffer.allocUnsafe(header + body.length);
          reply.writeInt32BE(reply.length - 4);
          reply.writeInt32BE(id, 4);
          if (header === 9) reply[8] = 0;
          reply.set(body, header);
          if (!socket.write(reply)) await once(socket, 'drain', { signal: abort.signal });
        }
      }
    } catch (e) {
      const code = (e as NodeJS.ErrnoException).code;
      if (!abort.signal.aborted && code !== 'ERR_STREAM_PREMATURE_CLOSE' && code !== 'ECONNRESET')
        this.errors++;
    } finally {
      socket.destroy();
    }
  }

  private dispatch(
    key: number,
    v: number,
    body: Uint8Array,
    client: string,
    address: string,
    signal: AbortSignal,
  ) {
    const c = this.cluster;
    switch (key) {
      case 0:
        return produce(c, v, body);
      case 1:
        return fetchRecords(c, v, body, signal);
      case 2:
        return listOffsets(c, v, body);
      case 3:
        return metadata(c, v, body);
      case 8:
        return commitOffsets(this.groups, v, body);
      case 9:
        return fetchOffsets(c, v, body);
      case 10:
        return coordinator(c, v, body);
      case 11:
        return this.groups.join(v, body, client, address);
      case 12:
        return this.groups.heartbeat(v, body);
      case 13:
        return this.groups.leave(v, body);
      case 14:
        return this.groups.sync(v, body);
      case 15:
        return this.groups.describe(v, body);
      case 16:
        return this.groups.list(v, body);
      case 18:
        return apiVersions(v);
      case 19:
      case 20:
      case 37:
        return topics(c, key, v, body);
      case 21:
        return deleteRecords(c, v, body);
      case 22:
        return initProducer(c, v, body);
      case 23:
        return offsetForEpoch(c, v, body);
      case 32:
        return describeConfigs(c, v, body);
      case 33:
      case 44:
        return alterConfigs(c, key, v, body);
      case 42:
        return this.groups.delete(v, body);
      case 47:
        return deleteOffsets(this.groups, body);
      case 61:
        return describeProducers(c, v, body);
      case 60:
        return describeCluster(c, v, body);
      default:
        throw new Error('Unsupported Kafka API');
    }
  }
}
