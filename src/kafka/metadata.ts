import { KafkaDecoder, KafkaEncoder } from 'kafka-platform/protocol/codec';
import * as codes from 'kafka-platform/protocol/error-codes';
import {
  decodeDescribeClusterRequest,
  encodeDescribeClusterResponse,
} from 'kafka-platform/protocol/describe-cluster';
import type { Cluster } from '../cluster.js';
import type { Topic } from '../controller.js';
import { errorCode } from '../errors.js';

const zero = Buffer.alloc(16).toString('base64url');
const omitted = -2147483648;
interface Query {
  name: string | null;
  id: string;
}

async function resolve(cluster: Cluster, query: Query, auto: boolean) {
  const topics = cluster.controller.topics;
  const { name, id } = query;
  let topic: Topic | undefined;
  let code = 0;
  if (id !== zero) {
    topic = cluster.controller.resolve({ topicId: id });
    if (!topic) code = codes.unknownTopicId;
    else if (name !== null && name !== topic.name) code = codes.inconsistentTopicId;
  } else if (name !== null) {
    if (auto && !topics.has(name)) {
      try {
        await cluster.ensureTopic(name);
      } catch (e) {
        code = errorCode(e);
      }
    }
    topic = topics.get(name);
    if (!topic && !code) code = codes.unknownTopicOrPartition;
  } else code = codes.invalidRequest;
  return { name: topic?.name ?? name, id: topic?.id ?? id, topic, code };
}

export async function metadata(cluster: Cluster, v: number, body: Uint8Array) {
  const input = new KafkaDecoder(body);
  const flexible = v >= 9;
  const parse = (d: KafkaDecoder): Query => {
    const id = v >= 10 ? Buffer.from(d.readRawBytes(16)).toString('base64url') : zero;
    const name = flexible ? d.readCompactNullableString() : d.readString();
    if (flexible) d.readTaggedFields();
    return { name, id };
  };
  let queries = flexible ? input.readCompactArray(parse, true) : input.readArray(parse, true);
  const auto = (v < 4 || input.readBoolean()) && cluster.cfg.autoCreateTopics;
  if (v >= 8 && v <= 10) input.readBoolean();
  if (v >= 8) input.readBoolean();
  if (flexible) input.readTaggedFields();
  input.expectEnd('Metadata');
  if (queries === null || (!v && !queries.length))
    queries = [...cluster.controller.topics.values()].map(({ name, id }) => ({ name, id }));
  const results = await Promise.all(queries.map((q) => resolve(cluster, q, auto)));
  const out = new KafkaEncoder();
  const array = <T>(values: readonly T[], write: (value: T, i: number) => void) => {
    if (flexible) out.writeUnsignedVarInt(values.length + 1);
    else out.writeInt32(values.length);
    values.forEach(write);
  };
  const string = (s: string | null) =>
    flexible ? out.writeCompactNullableString(s) : out.writeNullableString(s);
  const tags = () => {
    if (flexible) out.writeTaggedFields();
  };
  const int = (i: number) => out.writeInt32(i);
  if (v >= 3) int(0);
  array(cluster.cfg.members, (m) => {
    int(m.nodeId);
    string(m.host);
    int(m.port);
    if (v >= 1) string(null);
    tags();
  });
  if (v >= 2) string(cluster.cfg.clusterId);
  if (v >= 1) int(cluster.control.leader);
  array(results, ({ name, id, topic, code }) => {
    out.writeInt16(code);
    string(name);
    if (v >= 10) out.writeRawBytes(Buffer.from(id, 'base64url'));
    if (v >= 1) out.writeBoolean(false);
    array(topic?.replicas ?? [], (_, i) => {
      const p = cluster.describe(topic!, i);
      out.writeInt16(p.leader < 0 ? codes.leaderNotAvailable : 0);
      int(i);
      int(p.leader);
      if (v >= 7) int(p.term);
      array(p.replicas, int);
      array(p.inSync, int);
      if (v >= 5) array(p.offline, int);
      tags();
    });
    if (v >= 8) int(omitted);
    tags();
  });
  if (v >= 8 && v <= 10) int(omitted);
  tags();
  return out.toUint8Array();
}

export function describeCluster(cluster: Cluster, v: number, body: Uint8Array) {
  const r = decodeDescribeClusterRequest(v, body);
  return encodeDescribeClusterResponse(v, {
    throttleTimeMs: 0,
    errorCode: r.endpointType === 1 ? 0 : codes.unsupportedEndpointType,
    errorMessage: null,
    endpointType: 1,
    clusterId: cluster.cfg.clusterId,
    controllerId: cluster.control.leader,
    brokers: cluster.cfg.members.map((m) => ({
      brokerId: m.nodeId,
      host: m.host,
      port: m.port,
      rack: null,
    })),
    clusterAuthorizedOperations: omitted,
  });
}
