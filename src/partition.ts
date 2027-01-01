import {
  decodeRecordSetWithPosition,
  filterRecordBatchFromOffset,
  type KafkaDecodedRecordBatch,
} from 'kafka-platform/protocol/record-batch';
import * as codes from 'kafka-platform/protocol/error-codes';
import { setImmediate as yieldLoop } from 'node:timers/promises';
import { fail } from './errors.js';
import type { Log, Machine } from './raft/store.js';
import type { Group } from './raft/group.js';

interface Sequence {
  epoch: number;
  first: number;
  count: number;
  offset: string;
  timestamp: string;
  received?: number;
}

interface Receipt extends Sequence {
  producer: string;
}

type Command =
  | {
      kind: 'append';
      end: string;
      received: number;
      bytes?: number;
      maximum?: string;
      maximumOffset?: string;
      receipts: Receipt[];
    }
  | { kind: 'trim'; start: string; retained?: number };

interface Saved {
  start: string;
  end: string;
  producers: [string, Sequence[]][];
  clock?: number;
}

function advance(first: number, count: number) {
  return (first + count) % 0x80000000;
}

function remember(history: Sequence[], item: Sequence) {
  if (history[0]?.epoch !== item.epoch) history = [];
  return [...history.slice(-4), item];
}

function previousBatch(history: Sequence[], batch: KafkaDecodedRecordBatch) {
  const { producerEpoch: epoch, baseSequence: first, recordCount: count } = batch;
  const last = history.at(-1);
  if (last && epoch < last.epoch) fail(codes.invalidProducerEpoch, 'Stale producer epoch');
  if (!last || last.epoch !== epoch) {
    if (first !== 0)
      fail(
        last ? codes.outOfOrderSequenceNumber : codes.unknownProducerId,
        'Expected initial sequence zero',
      );
    return;
  }
  if (first === advance(last.first, last.count)) return;
  const duplicate = history.find((x) => x.first === first && x.count === count);
  if (!duplicate) fail(codes.outOfOrderSequenceNumber, 'Producer sequence gap');
  return BigInt(duplicate.offset);
}

function decode(bytes: Uint8Array) {
  try {
    return decodeRecordSetWithPosition(bytes, {
      maxDecompressedBatchBytes: 32 * 1024 * 1024,
      maxDecompressedMessageBytes: 16 * 1024 * 1024,
    });
  } catch {
    fail(codes.corruptMessage, 'Invalid Kafka record batch or CRC');
  }
}

function* batches(data: Uint8Array) {
  const bytes = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  for (let pos = 0; pos < bytes.length;) {
    if (pos + 12 > bytes.length) fail(codes.corruptMessage, 'Truncated batch header');
    const size = 12 + bytes.readInt32BE(pos + 8);
    if (size < 61 || pos + size > bytes.length) fail(codes.corruptMessage, 'Truncated batch');
    yield bytes.subarray(pos, pos + size);
    pos += size;
  }
}

export class Partition implements Machine {
  start = 0n;
  end = 0n;
  private producers = new Map<string, Sequence[]>();
  private trimmed = false;
  private retained: number | undefined;
  private clock = 0;

  // Replicated broker time keeps expiry identical on replay and on followers.
  private expire(received: number) {
    this.clock = Math.max(this.clock, received);
    for (const [id, history] of this.producers) {
      const last = history.at(-1)!;
      if (last.received === undefined) {
        last.received = this.clock;
        this.producers.delete(id);
        this.producers.set(id, history);
        continue;
      }
      if (last.received > this.clock - 7 * 86400000) break;
      this.producers.delete(id);
    }
  }

  restore(snapshot: string | null) {
    const saved: Saved = snapshot ? JSON.parse(snapshot) : { start: '0', end: '0', producers: [] };
    this.start = BigInt(saved.start);
    this.end = BigInt(saved.end);
    this.producers = new Map(saved.producers);
    this.clock = saved.clock ?? 0;
    this.retained = 0;
    this.trimmed = false;
  }

  apply(command: string) {
    const c: Command = JSON.parse(command);
    if (c.kind === 'trim') {
      if (BigInt(c.start) > this.start) this.start = BigInt(c.start);
      this.trimmed = true;
      this.retained = c.retained;
    } else {
      this.end = BigInt(c.end);
      this.expire(c.received);
      this.retained =
        this.retained === undefined || c.bytes === undefined ? undefined : this.retained + c.bytes;
      for (const item of c.receipts) {
        const history = this.producers.get(item.producer) ?? [];
        this.producers.delete(item.producer);
        this.producers.set(item.producer, remember(history, { ...item, received: this.clock }));
      }
    }
  }

  checkpoint(log: Log) {
    if (!this.trimmed) return;
    this.trimmed = false;
    const firstRetained = log.store
      .sql('SELECT idx FROM entries WHERE gid=? AND high>? AND idx<=? ORDER BY high LIMIT 1')
      .get(log.gid, this.start, log.committed);
    const idx = firstRetained ? Number(firstRetained.idx) - 1 : log.committed;
    if (idx <= log.base) return;
    // Keep live batches in the indexed log. A follower installs the state at the
    // cut, then obtains the retained suffix in bounded AppendEntries requests.
    const prefix = new Partition();
    if (log.base) prefix.restore(log.snapshot().state);
    log.replay(log.base, idx, prefix);
    const saved: Saved = {
      start: String(prefix.end),
      end: String(prefix.end),
      producers: [...prefix.producers],
      clock: prefix.clock,
    };
    return { idx, state: JSON.stringify(saved) };
  }

  async append(group: Group, input: Uint8Array, maxBytes: number) {
    if (input.length > maxBytes) fail(codes.messageTooLarge, 'Record set exceeds max.message.bytes');
    if (!input.length) fail(codes.invalidRecord, 'Empty record set');
    const data = Buffer.from(input);
    return group.run(async () => {
      let end = this.end;
      let pos = 0;
      let payloadBytes = 0;
      let maximum = -1n;
      let maximumOffset = -1n;
      let duplicate: bigint | undefined;
      const tentative = new Map<string, Sequence[]>();
      const receipts: Receipt[] = [];
      for (const raw of batches(data)) {
        const parsed = decode(raw);
        const b = parsed.batches[0]!;
        if (b.isTransactional || b.isControlBatch)
          fail(codes.invalidTransactionState, 'Expected an ordinary produce batch');
        if (
          b.recordCount < 1 ||
          b.recordCount !== b.lastOffsetDelta + 1 ||
          b.usesLogAppendTime ||
          b.deleteHorizonMs !== null
        )
          fail(codes.invalidRecord, 'Invalid producer batch attributes');
        for (let i = 0; i < b.recordCount; i++) {
          const r = parsed.records[i];
          if (r?.offset !== b.baseOffset + BigInt(i))
            fail(codes.invalidRecord, 'Noncontiguous record offsets');
          if (r.timestamp > maximum) {
            maximum = r.timestamp;
            maximumOffset = end + BigInt(i);
          }
          payloadBytes += (r.key?.length ?? 0) + (r.value?.length ?? 0) + 1;
          for (const h of r.headers)
            payloadBytes += Buffer.byteLength(h.key) + (h.value?.length ?? 0) + 1;
          if (payloadBytes > 32 * 1024 * 1024)
            fail(codes.messageTooLarge, 'Decompressed record set exceeds 32 MiB');
        }
        if (b.producerId >= 0n) {
          const producer = String(b.producerId);
          const history = tentative.get(producer) ?? this.producers.get(producer) ?? [];
          const old = previousBatch(history, b);
          if (old !== undefined) {
            if (pos === 0) duplicate = old;
            if (duplicate === undefined || duplicate + (end - this.end) !== old)
              fail(codes.outOfOrderSequenceNumber, 'Partial retry');
          } else {
            const receipt = {
              producer,
              epoch: b.producerEpoch,
              first: b.baseSequence,
              count: b.recordCount,
              offset: String(end),
              timestamp: String(b.maxTimestamp),
            };
            receipts.push(receipt);
            tentative.set(producer, remember(history, receipt));
          }
          if (duplicate !== undefined && old === undefined)
            fail(codes.outOfOrderSequenceNumber, 'Mixed new and repeated sequences');
        } else if (duplicate !== undefined) fail(codes.invalidRecord, 'Mixed producers');
        // Offset and leader epoch precede the CRC-covered part of a magic-2 batch.
        data.writeBigInt64BE(end, pos);
        data.writeInt32BE(group.term, pos + 12);
        pos += 12 + data.readInt32BE(pos + 8);
        end += BigInt(b.recordCount);
      }
      if (duplicate !== undefined) {
        await group.read();
        return duplicate;
      }
      const base = this.end;
      const cmd: Command = {
        kind: 'append',
        end: String(end),
        received: Date.now(),
        bytes: data.length,
        maximum: String(maximum),
        maximumOffset: String(maximumOffset),
        receipts,
      };
      await group.propose(cmd, data, cmd.end);
      return base;
    });
  }

  trim(group: Group, offset: bigint) {
    return group.run(async () => {
      const start = offset === -1n ? this.end : offset;
      if (start < 0n || start > this.end) fail(codes.offsetOutOfRange, 'Offset is outside the log');
      if (start > this.start) {
        const log = group.log;
        const removed = Number(
          log.store
            .sql(
              'SELECT sum(length(data)) AS n FROM entries WHERE gid=? AND idx<=? AND high>? AND high<=?',
            )
            .get(log.gid, log.committed, this.start, start)!.n,
        );
        const retained = this.retained === undefined ? undefined : this.retained - removed;
        await group.propose({ kind: 'trim', start: String(start), retained });
      }
      return this.start;
    });
  }

  retentionCut(log: Log, ms: number, bytes: number) {
    if (ms < 0 && bytes < 0) return this.start;
    const cutoff = Date.now() - ms;
    let size =
      bytes < 0
        ? 0
        : (this.retained ??= Number(
            log.store
              .sql('SELECT sum(length(data)) AS n FROM entries WHERE gid=? AND idx<=? AND high>?')
              .get(log.gid, log.committed, this.start)!.n,
          ));
    if (ms < 0 && size <= bytes) return this.start;
    let cut = this.start;
    for (const row of log.store
      .sql(
        'SELECT command,length(data) AS n FROM entries WHERE gid=? AND idx<=? AND high>? ORDER BY high',
      )
      .iterate(log.gid, log.committed, this.start)) {
      const cmd = JSON.parse(String(row.command));
      if ((ms < 0 || cmd.received > cutoff) && (bytes < 0 || size <= bytes)) break;
      cut = BigInt(cmd.end);
      size -= Number(row.n);
    }
    return cut;
  }

  private *scan(log: Log, offset: bigint) {
    const rows = log.store
      .sql('SELECT data FROM entries WHERE gid=? AND high>? AND idx<=? ORDER BY high')
      .iterate(log.gid, offset, log.committed);
    for (const row of rows) {
      for (const b of batches(row.data as Uint8Array)) {
        const base = b.readBigInt64BE();
        if (base + BigInt(b.readInt32BE(23)) < offset) continue;
        const batch = base < this.start ? filterRecordBatchFromOffset(b, this.start) : b;
        if (batch) yield batch;
      }
    }
  }

  fetch(log: Log, offset: bigint, maxBytes: number, first: boolean) {
    if (offset < this.start || offset > this.end)
      fail(codes.offsetOutOfRange, 'Offset is outside the log');
    const chunks: Uint8Array[] = [];
    let size = 0;
    for (const batch of this.scan(log, offset)) {
      if (size + batch.length > maxBytes && (!first || size > 0)) break;
      chunks.push(batch);
      size += batch.length;
      if (size >= maxBytes) break;
    }
    return Buffer.concat(chunks, size);
  }

  activeProducers() {
    return Array.from(this.producers, ([id, history]) => {
      const last = history.at(-1)!;
      return {
        producerId: BigInt(id),
        producerEpoch: last.epoch,
        lastSequence: advance(last.first, last.count - 1),
        lastTimestamp: BigInt(last.timestamp ?? '-1'),
        coordinatorEpoch: -1,
        currentTxnStartOffset: -1n,
      };
    });
  }

  epochEnd(log: Log, requested: number) {
    if (requested < 0 || requested > log.term) return { leaderEpoch: -1, endOffset: -1n };
    if (requested === log.term) return { leaderEpoch: log.term, endOffset: this.end };
    const row = log.store
      .sql(
        'SELECT term,CAST(high AS TEXT) AS high FROM entries WHERE gid=? AND idx<=? AND term<=? AND high IS NOT NULL ORDER BY idx DESC LIMIT 1',
      )
      .get(log.gid, log.committed, requested);
    if (!row || BigInt(String(row.high)) < this.start)
      return { leaderEpoch: requested, endOffset: this.start };
    return { leaderEpoch: Number(row.term), endOffset: BigInt(String(row.high)) };
  }

  async find(log: Log, time: bigint, current = () => true) {
    if (time === -1n) return { offset: this.end, timestamp: -1n };
    if (time === -2n) return { offset: this.start, timestamp: -1n };
    if (time < -3n) fail(codes.invalidRequest, 'Unsupported timestamp');
    let best = { offset: -1n, timestamp: -1n };
    const start = this.start,
      through = log.committed;
    let after = log.base;
    let deadline = performance.now() + 8;
    // Page metadata separately so skipped record sets never load their blobs.
    for (;;) {
      const rows = log.store
        .sql(
          'SELECT idx,command FROM entries WHERE gid=? AND idx>? AND idx<=? AND high>? ORDER BY idx LIMIT 128',
        )
        .all(log.gid, after, through, start);
      if (!rows.length) break;
      for (const row of rows) {
        after = Number(row.idx);
        const { maximum, maximumOffset } = JSON.parse(String(row.command));
        if (time === -3n && maximumOffset !== undefined && BigInt(maximumOffset) >= start) {
          if (BigInt(maximum) > best.timestamp)
            best = { offset: BigInt(maximumOffset), timestamp: BigInt(maximum) };
        } else if (
          maximum === undefined ||
          (time === -3n ? BigInt(maximum) > best.timestamp : BigInt(maximum) >= time)
        ) {
          const data = log.store
            .sql('SELECT data FROM entries WHERE gid=? AND idx=?')
            .get(log.gid, after)!.data as Uint8Array;
          for (const batch of batches(data)) {
            for (const { offset, timestamp } of decode(batch).records) {
              if (offset < start) continue;
              if (time === -3n) {
                if (timestamp > best.timestamp) best = { offset, timestamp };
              } else if (timestamp >= time) return { offset, timestamp };
            }
          }
        }
        if (performance.now() >= deadline) {
          await yieldLoop();
          if (!current() || this.start !== start || log.committed < through)
            fail(codes.requestTimedOut, 'Log changed during timestamp lookup');
          deadline = performance.now() + 8;
        }
      }
    }
    return best;
  }
}
