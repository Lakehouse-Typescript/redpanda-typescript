import { KafkaDecoder, KafkaEncoder } from 'kafka-platform/protocol/codec';
import * as codes from 'kafka-platform/protocol/error-codes';
import * as configs from 'kafka-platform/protocol/configs';
import type { Cluster } from '../cluster.js';
import { defaults, type Action, type TopicOptions } from '../controller.js';
import { RedpandaError, fail, errorCode } from '../errors.js';

type Creation = {
  name: string;
  count: number;
  factor: number;
  assignments: { index: number; ids: number[] }[];
  values: { key: string; value: string | null }[];
};

async function perform(cluster: Cluster, action: () => Action) {
  try {
    await cluster.action(action());
    return { errorCode: 0, errorMessage: null };
  } catch (e) {
    if (!(e instanceof RedpandaError)) throw e;
    return { errorCode: e.code, errorMessage: e.message };
  }
}

function create(req: Creation, validate: boolean): Action {
  const { name, count, factor, assignments, values } = req;
  const options: TopicOptions = {};
  if (count !== -1) options.partitions = count;
  if (factor !== -1) options.replicationFactor = factor;
  if (assignments.length) {
    assignments.sort((a, b) => a.index - b.index);
    if (assignments.some((a, i) => a.index !== i))
      fail(codes.invalidReplicaAssignment, 'Expected consecutive partition indexes');
    options.assignments = assignments.map((a) => a.ids);
  }
  if (new Set(values.map((k) => k.key)).size !== values.length)
    fail(codes.invalidConfig, 'Duplicate configs');
  options.configs = Object.fromEntries(
    values.filter((k) => k.value !== null).map((k) => [k.key, k.value!]),
  );
  return { kind: 'create', name, options, validate };
}

export async function topics(cluster: Cluster, key: number, v: number, body: Uint8Array) {
  const d = new KafkaDecoder(body);
  const brokers = (i: KafkaDecoder) => i.readArray((x) => x.readInt32());
  const requests = d.readArray((i) => {
    const name = i.readString();
    if (key === 20) return { name, action: (): Action => ({ kind: 'delete', name }) };
    const count = i.readInt32();
    if (key === 37) {
      const assignments = i.readArray(brokers, true);
      return {
        name,
        action: (validate: boolean): Action => ({
          kind: 'expand',
          name,
          count,
          validate,
          ...(assignments ? { assignments } : {}),
        }),
      };
    }
    const factor = i.readInt16();
    const assignments = i.readArray((x) => ({ index: x.readInt32(), ids: brokers(x) }));
    const values = i.readArray((x) => ({ key: x.readString(), value: x.readNullableString() }));
    return {
      name,
      action: (validate: boolean) => create({ name, count, factor, assignments, values }, validate),
    };
  });
  d.readInt32();
  const validate = (key === 37 || (key === 19 && v >= 1)) && d.readBoolean();
  d.expectEnd('Topic request');
  const results = await Promise.all(
    requests.map(async (r) => ({ name: r.name, ...(await perform(cluster, () => r.action(validate))) })),
  );
  const out = new KafkaEncoder();
  if (key === 37 || (key === 19 && v >= 2) || (key === 20 && v >= 1)) out.writeInt32(0);
  out.writeArray(results, (r, o) => {
    o.writeString(r.name).writeInt16(r.errorCode);
    if (key === 37 || (key === 19 && v >= 1)) o.writeNullableString(r.errorMessage);
  });
  return out.toUint8Array();
}

export async function deleteRecords(cluster: Cluster, v: number, body: Uint8Array) {
  const d = new KafkaDecoder(body);
  const requests = d.readArray((x) => ({
    name: x.readString(),
    partitions: x.readArray((p) => ({ idx: p.readInt32(), offset: p.readInt64() })),
  }));
  d.readInt32();
  d.expectEnd('DeleteRecords v' + v);
  const results = await Promise.all(
    requests.map(async (t) => ({
      name: t.name,
      partitions: await Promise.all(
        t.partitions.map(async ({ idx, offset }) => {
          try {
            const { group, state } = cluster.local(t.name, idx);
            return { idx, low: await state.trim(group, offset), code: 0 };
          } catch (e) {
            return { idx, low: -1n, code: errorCode(e) };
          }
        }),
      ),
    })),
  );
  return new KafkaEncoder()
    .writeInt32(0)
    .writeArray(results, (r, o) =>
      o
        .writeString(r.name)
        .writeArray(r.partitions, (p, x) => x.writeInt32(p.idx).writeInt64(p.low).writeInt16(p.code)),
    )
    .toUint8Array();
}

export function describeConfigs(cluster: Cluster, v: number, body: Uint8Array) {
  const request = configs.decodeDescribeConfigsRequest(v, body);
  const results = request.resources.map(({ resourceName, resourceType, configurationKeys }) => {
    const topic = cluster.controller.topics.get(resourceName);
    const broker = resourceType === 4;
    const code = broker
      ? 0
      : resourceType !== 2
        ? codes.invalidRequest
        : topic
          ? 0
          : codes.unknownTopicOrPartition;
    const values = broker
      ? {
          'broker.id': String(cluster.id),
          'num.partitions': String(cluster.cfg.defaultPartitions),
          'default.replication.factor': String(cluster.cfg.defaultReplicationFactor),
          'auto.create.topics.enable': String(cluster.cfg.autoCreateTopics),
          'message.max.bytes': String(cluster.cfg.maxMessageBytes),
        }
      : { ...defaults(cluster.cfg), ...topic?.configs };
    const items = Object.entries(values).filter(
      ([k]) => !configurationKeys || configurationKeys.includes(k),
    );
    return {
      resourceName,
      resourceType,
      errorCode: code,
      errorMessage: null,
      configs: code
        ? []
        : items.map(([name, value]) => ({
            name,
            value,
            readOnly: broker,
            configSource: broker ? 4 : Object.hasOwn(topic!.configs, name) ? 1 : 5,
            isSensitive: false,
            synonyms: [],
            configType: 2,
            documentation: null,
          })),
    };
  });
  return configs.encodeDescribeConfigsResponse(v, { throttleTimeMs: 0, results });
}

export async function alterConfigs(cluster: Cluster, key: number, v: number, body: Uint8Array) {
  const replace = key === 33;
  const request = replace
    ? configs.decodeAlterConfigsRequest(v, body)
    : configs.decodeIncrementalAlterConfigsRequest(v, body);
  const responses = await Promise.all(
    request.resources.map(async (r) => {
      const { resourceName, resourceType } = r;
      const result = await perform(cluster, () => {
        if (resourceType !== 2) fail(codes.invalidRequest, 'Select a topic resource');
        const values: Record<string, string | null> = Object.create(null);
        for (const c of r.configs) {
          const op = 'operation' in c ? c.operation : 0;
          if (Object.hasOwn(values, c.name) || (op !== 0 && op !== 1) || (op === 0 && c.value === null))
            fail(codes.invalidConfig, 'Expected one SET or DELETE per key');
          values[c.name] = op === 1 ? null : c.value;
        }
        return {
          kind: 'configure',
          name: resourceName,
          values,
          replace,
          validate: request.validateOnly,
        };
      });
      return { resourceName, resourceType, ...result };
    }),
  );
  const encode = replace
    ? configs.encodeAlterConfigsResponse
    : configs.encodeIncrementalAlterConfigsResponse;
  return encode(v, { throttleTimeMs: 0, responses });
}
