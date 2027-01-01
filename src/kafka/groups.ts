import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import * as protocol from 'kafka-platform/protocol/consumer';
import * as admin from 'kafka-platform/protocol/group-admin';
import * as codes from 'kafka-platform/protocol/error-codes';
import type { Cluster } from '../cluster.js';
import { RedpandaError } from '../errors.js';
import { Signal } from '../network.js';

interface Member {
  id: string;
  instance: string | null;
  client: string;
  address: string;
  protocols: protocol.KafkaJoinGroupRequest['protocols'];
  timeout: number;
  rebalance: number;
  expires: number;
  assignment?: Uint8Array;
}

interface Session {
  members: Map<string, Member>;
  instances: Map<string, string>;
  generation: number;
  protocol: string;
  phase: 'PreparingRebalance' | 'CompletingRebalance' | 'Stable';
  joined: Set<string>;
  deadline: number;
  signal: Signal;
}

const now = () => performance.now();

function memberError(g: Session | undefined, id: string, instance?: string | null) {
  if (instance != null) {
    const owner = g?.instances.get(instance);
    if (!owner) return codes.unknownMemberId;
    if (owner !== id) return codes.fencedInstanceId;
  }
  return g?.members.has(id) ? 0 : codes.unknownMemberId;
}

function selectProtocol(g: Session) {
  const support = new Map<string, number>();
  for (const member of g.members.values())
    for (const { name } of member.protocols) support.set(name, (support.get(name) ?? 0) + 1);
  // Each member votes for its first mutually supported protocol. Break ties in leader order.
  const votes = new Map<string, number>();
  for (const member of g.members.values()) {
    const choice = member.protocols.find((p) => support.get(p.name) === g.members.size)!.name;
    votes.set(choice, (votes.get(choice) ?? 0) + 1);
  }
  let winner = '';
  for (const [name, count] of votes) if (count > (votes.get(winner) ?? 0)) winner = name;
  return winner;
}

export function coordinator(cluster: Cluster, v: number, body: Uint8Array) {
  const request = protocol.decodeFindCoordinatorRequest(v, body);
  const leader = cluster.cfg.members.find((m) => m.nodeId === cluster.control.leader);
  const errorCode =
    request.keyType !== 0 ? codes.unsupportedVersion : leader ? 0 : codes.coordinatorNotAvailable;
  const node = leader ?? { nodeId: -1, host: '', port: -1 };
  if (v >= 4)
    return protocol.encodeFindCoordinatorResponse(v, {
      apiVersion: v as 4 | 5 | 6,
      throttleTimeMs: 0,
      coordinators: request.keys.map((key) => ({ ...node, key, errorCode, errorMessage: null })),
    });
  if (v === 0)
    return protocol.encodeFindCoordinatorResponse(v, { apiVersion: 0, errorCode, coordinator: node });
  return protocol.encodeFindCoordinatorResponse(v, {
    apiVersion: v as 1 | 2 | 3,
    errorCode,
    coordinator: node,
    throttleTimeMs: 0,
    errorMessage: null,
  });
}

export class Groups {
  private sessions = new Map<string, Session>();
  private ids = new Map<string, { group: string; expires: number }>();
  private term = -1;
  private timer: NodeJS.Timeout;
  constructor(readonly cluster: Cluster) {
    this.timer = setInterval(() => this.expire(), 200);
    this.timer.unref();
  }

  private clear() {
    this.ids.clear();
    for (const g of this.sessions.values()) g.signal.close();
    this.sessions.clear();
  }

  close() {
    clearInterval(this.timer);
    this.clear();
  }

  private expire() {
    const t = now();
    if (!this.cluster.control.ready || this.term !== this.cluster.control.term) {
      this.clear();
      this.term = this.cluster.control.term;
      return;
    }
    for (const [id, p] of this.ids) if (t >= p.expires) this.ids.delete(id);
    for (const [group, g] of this.sessions) {
      for (const m of g.members.values())
        if (
          t >= m.expires ||
          (g.phase === 'PreparingRebalance' && t >= g.deadline && !g.joined.has(m.id))
        )
          this.remove(group, g, m.id);
    }
  }

  private prepare(g: Session) {
    if (g.phase !== 'PreparingRebalance') {
      g.phase = 'PreparingRebalance';
      g.joined.clear();
      g.deadline = now() + [...g.members.values()].reduce((ms, m) => Math.max(ms, m.rebalance), 0);
      g.signal.notify();
    }
  }

  private remove(group: string, g: Session, id: string) {
    const member = g.members.get(id);
    if (!member) return;
    g.members.delete(id);
    if (member.instance !== null) g.instances.delete(member.instance);
    g.joined.delete(id);
    if (!g.members.size) {
      this.sessions.delete(group);
      g.signal.close();
    } else {
      this.prepare(g);
      this.complete(g);
    }
  }

  private complete(g: Session) {
    if (g.joined.size !== g.members.size) return;
    g.phase = 'CompletingRebalance';
    g.generation++;
    g.protocol = selectProtocol(g);
    for (const m of g.members.values()) {
      delete m.assignment;
      m.expires = now() + m.timeout;
    }
    g.signal.notify();
  }

  subscribed(group: string, topic: string) {
    const g = this.sessions.get(group);
    if (!g) return false;
    for (const member of g.members.values()) {
      const meta = member.protocols.find((p) => p.name === g.protocol)?.metadata;
      if (!meta) return true;
      try {
        if (protocol.decodeConsumerSubscription(meta).topics.includes(topic)) return true;
      } catch {
        return true;
      }
    }
    return false;
  }

  check(group: string, id: string, generation: number, instance?: string | null, commit = false) {
    if (!this.cluster.control.ready) return codes.notCoordinator;
    if (this.term !== this.cluster.control.term) this.expire();
    const g = this.sessions.get(group);
    if (!group) return codes.invalidGroupId;
    if (commit && generation === -1 && !id && !g && instance == null) return 0;
    const code = memberError(g, id, instance);
    if (code || !g) return code || codes.unknownMemberId;
    const m = g.members.get(id)!;
    if (m.expires <= now()) {
      this.remove(group, g, id);
      return codes.unknownMemberId;
    }
    if (generation !== g.generation) return codes.illegalGeneration;
    // The old generation may finish commits while partitions are being revoked.
    if (commit && g.phase === 'CompletingRebalance') return codes.rebalanceInProgress;
    if (g.phase !== 'PreparingRebalance') m.expires = now() + m.timeout;
    else if (!g.joined.has(id)) m.expires = Math.min(g.deadline, now() + m.timeout);
    if (!commit && g.phase === 'PreparingRebalance') return codes.rebalanceInProgress;
    return 0;
  }

  async join(v: number, body: Uint8Array, client: string, address: string) {
    this.expire();
    const req = protocol.decodeJoinGroupRequest(v, body);
    const { groupId, sessionTimeoutMs: timeout, protocols } = req;
    const error = (errorCode: number, memberId = '') =>
      protocol.encodeJoinGroupResponse(v, {
        errorCode,
        generationId: -1,
        leader: '',
        memberId,
        protocolName: null,
        members: [],
      });
    if (!this.cluster.control.ready) return error(codes.notCoordinator);
    if (!groupId) return error(codes.invalidGroupId);
    if (timeout < 100 || timeout > 1800000) return error(codes.invalidSessionTimeout);
    if (
      req.protocolType !== 'consumer' ||
      !protocols.length ||
      protocols.some((p) => !p.name) ||
      new Set(protocols.map((p) => p.name)).size !== protocols.length
    )
      return error(codes.inconsistentGroupProtocol);
    let g = this.sessions.get(groupId);
    const instance = req.groupInstanceId ?? null;
    const id = req.memberId || client + '-' + randomUUID();
    if (!req.memberId && v >= 4 && instance === null) {
      this.ids.set(id, { group: groupId, expires: now() + timeout });
      return error(codes.memberIdRequired, id);
    }
    if (req.memberId && !(instance === null && this.ids.get(id)?.group === groupId)) {
      const code = memberError(g, id, instance);
      if (code) return error(code);
      if (g?.members.get(id)?.instance !== instance) return error(codes.fencedInstanceId);
    }
    this.ids.delete(id);
    if (!g) {
      g = {
        members: new Map(),
        instances: new Map(),
        generation: 0,
        protocol: '',
        joined: new Set(),
        deadline: 0,
        phase: 'PreparingRebalance',
        signal: new Signal(),
      };
      this.sessions.set(groupId, g);
    }
    const others = [...g.members.values()].filter(
      (m) => m.id !== id && (instance === null || m.instance !== instance),
    );
    if (!protocols.some((p) => others.every((m) => m.protocols.some((q) => q.name === p.name))))
      return error(codes.inconsistentGroupProtocol);
    const member: Member = {
      id,
      instance,
      client,
      address,
      protocols,
      timeout,
      rebalance: Math.max(100, Math.min(1800000, req.rebalanceTimeoutMs ?? timeout)),
      expires: now() + timeout,
    };
    const previous = instance === null ? undefined : g.instances.get(instance);
    const oldLeader = g.members.keys().next().value;
    let reuse = false;
    if (previous && previous !== id) {
      const old = g.members.get(previous)!;
      // Replacing a static member preserves its place in the leader election order.
      g.members = new Map(
        [...g.members].map(([key, m]) => (key === previous ? [id, member] : [key, m])),
      );
      g.joined.delete(previous);
      if (g.phase === 'Stable' && selectProtocol(g) === g.protocol) {
        reuse = true;
        member.assignment = old.assignment!;
        member.expires = now() + timeout;
      }
    } else g.members.set(id, member);
    if (instance !== null) g.instances.set(instance, id);
    if (!reuse) {
      this.prepare(g);
      g.joined.add(id);
      member.expires = Infinity;
      this.complete(g);
    }
    while (g.phase === 'PreparingRebalance' && !g.signal.closed) {
      await g.signal.wait(Math.ceil(g.deadline - now()));
      this.expire();
    }
    if (!this.cluster.control.ready || g.signal.closed) return error(codes.notCoordinator);
    const code = memberError(g, id, instance);
    if (code) return error(code);
    if (g.phase === 'PreparingRebalance') return error(codes.rebalanceInProgress, id);
    const leader = reuse && v < 9 ? oldLeader! : g.members.keys().next().value!;
    const members =
      leader === id
        ? [...g.members.values()].map((m) => ({
            memberId: m.id,
            groupInstanceId: m.instance,
            metadata: m.protocols.find((p) => p.name === g.protocol)!.metadata,
          }))
        : [];
    return protocol.encodeJoinGroupResponse(v, {
      errorCode: 0,
      generationId: g.generation,
      protocolType: 'consumer',
      protocolName: g.protocol,
      leader,
      skipAssignment: reuse && leader === id,
      memberId: id,
      members,
    });
  }

  async sync(v: number, body: Uint8Array) {
    const req = protocol.decodeSyncGroupRequest(v, body);
    const { groupId, memberId, generationId, groupInstanceId } = req;
    const g = this.sessions.get(groupId);
    const response = (errorCode: number, assignment: Uint8Array = new Uint8Array()) =>
      protocol.encodeSyncGroupResponse(v, {
        errorCode,
        assignment,
        protocolType: errorCode ? null : 'consumer',
        protocolName: errorCode ? null : g!.protocol,
        throttleTimeMs: 0,
      });
    const check = () => this.check(groupId, memberId, generationId, groupInstanceId);
    const code = check();
    if (code || !g) return response(code || codes.unknownMemberId);
    if (
      (req.protocolType != null && req.protocolType !== 'consumer') ||
      (req.protocolName != null && req.protocolName !== g.protocol)
    )
      return response(codes.inconsistentGroupProtocol);
    if (g.phase === 'CompletingRebalance' && g.members.keys().next().value === memberId) {
      const byId = new Map(req.assignments.map((a) => [a.memberId, a.assignment]));
      for (const m of g.members.values()) m.assignment = byId.get(m.id) ?? new Uint8Array();
      g.phase = 'Stable';
      g.signal.notify();
    }
    const member = g.members.get(memberId)!;
    if (!member.assignment) await g.signal.wait(member.timeout);
    const result = check();
    if (result || !member.assignment) return response(result || codes.rebalanceInProgress);
    return response(0, member.assignment);
  }

  heartbeat(v: number, body: Uint8Array) {
    const r = protocol.decodeHeartbeatRequest(v, body);
    const code = this.check(r.groupId, r.memberId, r.generationId, r.groupInstanceId);
    return protocol.encodeHeartbeatResponse(v, { throttleTimeMs: 0, errorCode: code });
  }

  leave(v: number, body: Uint8Array) {
    const r = protocol.decodeLeaveGroupRequest(v, body);
    this.expire();
    if (!this.cluster.control.ready)
      return protocol.encodeLeaveGroupResponse(v, { errorCode: codes.notCoordinator, members: [] });
    const g = this.sessions.get(r.groupId);
    const members = r.members.map(({ memberId, groupInstanceId }) => {
      const id = memberId || (groupInstanceId != null && g?.instances.get(groupInstanceId)) || '';
      const code = memberError(g, id, groupInstanceId);
      if (!code && g) this.remove(r.groupId, g, id);
      return { memberId, groupInstanceId: groupInstanceId ?? null, errorCode: code };
    });
    const code = v < 3 ? members[0]!.errorCode : 0;
    return protocol.encodeLeaveGroupResponse(v, { errorCode: code, members });
  }

  list(v: number, body: Uint8Array) {
    const { statesFilter, typesFilter } = admin.decodeListGroupsRequest(v, body);
    const ids = new Set([...this.sessions.keys(), ...this.cluster.controller.offsets.keys()]);
    const groups = [...ids]
      .map((groupId) => ({
        groupId,
        protocolType: this.sessions.has(groupId) ? 'consumer' : '',
        state: this.sessions.get(groupId)?.phase ?? 'Empty',
        type: 'Classic',
      }))
      .filter(
        (g) =>
          (!statesFilter.length || statesFilter.includes(g.state)) &&
          (!typesFilter.length || typesFilter.includes(g.type)),
      );
    return admin.encodeListGroupsResponse(v, 0, this.cluster.control.ready ? groups : []);
  }

  describe(v: number, body: Uint8Array) {
    const { groupIds } = admin.decodeDescribeGroupsRequest(v, body);
    const groups = groupIds.map((groupId) => {
      const g = this.sessions.get(groupId);
      const stored = this.cluster.controller.offsets.has(groupId);
      return {
        groupId,
        groupState: g?.phase ?? (stored ? 'Empty' : 'Dead'),
        protocolType: g ? 'consumer' : '',
        protocolData: g?.protocol ?? '',
        errorCode: this.cluster.control.ready ? 0 : codes.notCoordinator,
        members: [...(g?.members.values() ?? [])].map((m) => ({
          memberId: m.id,
          clientId: m.client,
          clientHost: m.address,
          groupInstanceId: m.instance,
          memberMetadata: m.protocols.find((x) => x.name === g?.protocol)?.metadata ?? new Uint8Array(),
          memberAssignment: m.assignment ?? new Uint8Array(),
        })),
      };
    });
    return admin.encodeDescribeGroupsResponse(v, groups);
  }

  async delete(v: number, body: Uint8Array) {
    const { groupIds } = admin.decodeDeleteGroupsRequest(v, body);
    const results = await Promise.all(
      groupIds.map(async (groupId) => {
        let code: number;
        try {
          code = await this.cluster.control.run(async () => {
            if (this.sessions.has(groupId)) return codes.nonEmptyGroup;
            if (!this.cluster.controller.offsets.has(groupId)) return codes.groupIdNotFound;
            await this.cluster.control.propose({ kind: 'forget', group: groupId });
            return 0;
          });
        } catch (e) {
          if (!(e instanceof RedpandaError)) throw e;
          code = codes.notCoordinator;
        }
        return { groupId, errorCode: code };
      }),
    );
    return admin.encodeDeleteGroupsResponse(v, results);
  }
}
