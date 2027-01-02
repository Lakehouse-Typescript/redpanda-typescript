import * as codes from 'kafka-platform/protocol/error-codes';
import { fail } from './errors.js';
import type { Config } from './options.js';

export function validateConfig(values: Record<string, string>, cfg: Config) {
  for (const [name, value] of Object.entries(values)) {
    if (typeof value !== 'string') fail(codes.invalidConfig, 'Use string config values');
    if (name === 'cleanup.policy' && value === 'delete') continue;
    if (
      (name === 'retention.ms' || name === 'retention.bytes') &&
      /^(-1|\d+)$/.test(value) &&
      Number.isSafeInteger(Number(value))
    )
      continue;
    if (
      name === 'max.message.bytes' &&
      /^\d+$/.test(value) &&
      +value >= 61 &&
      +value <= cfg.maxMessageBytes
    )
      continue;
    fail(codes.invalidConfig, 'Invalid topic config ' + name);
  }
}

export function placement(
  cfg: Config,
  count: number,
  factor: number,
  start: number,
  assigned?: number[][],
  rotation = 0,
) {
  if (!Number.isInteger(count) || count <= start || count > 10000)
    fail(codes.invalidPartitions, 'Choose a larger partition count up to 10000');
  const ids = cfg.members.map((m) => m.nodeId);
  if (!Number.isInteger(factor) || factor < 1 || factor > ids.length)
    fail(codes.invalidReplicationFactor, 'Replication factor must fit the cluster');
  if (
    assigned &&
    (assigned.length !== count - start ||
      assigned.some(
        (a) => a.length !== factor || new Set(a).size !== factor || a.some((id) => !ids.includes(id)),
      ))
  ) {
    fail(codes.invalidReplicaAssignment, 'Invalid replica assignment');
  }
  return (
    assigned ??
    Array.from({ length: count - start }, (_, i) =>
      Array.from({ length: factor }, (_, j) => ids[(rotation + start + i + j) % ids.length]!),
    )
  );
}
