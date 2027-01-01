import assert from 'node:assert/strict';
import test from 'node:test';
import * as p from 'kafka-platform/protocol/consumer';
import * as codes from 'kafka-platform/protocol/error-codes';
import {
  decodeDescribeGroupsResponse,
  encodeDescribeGroupsRequest,
} from 'kafka-platform/protocol/group-admin';
import {
  decodeOffsetCommitResponse,
  encodeOffsetCommitRequest,
  decodeOffsetFetchResponse,
  encodeOffsetFetchRequest,
} from 'kafka-platform/protocol/offset';
import { eventually } from '../examples/local-cluster.mjs';
import { request, start } from './helpers.mjs';

const groupId = 'workers';
const topic = 'jobs';
const assignment = p.encodeConsumerAssignmentV0([{ topic, partitions: [0] }]);

async function fixture(t, timeout = 10000) {
  const addr = await start(t);
  await addr.server.createTopic(topic);
  const join = async (groupInstanceId, memberId = '', preferences = ['range'], version = 9) => {
    const body = p.encodeJoinGroupRequest(version, {
      groupId,
      groupInstanceId,
      memberId,
      protocolType: 'consumer',
      sessionTimeoutMs: timeout,
      rebalanceTimeoutMs: timeout,
      protocols: preferences.map((name) => ({
        name,
        metadata: p.encodeConsumerSubscriptionV0([topic]),
      })),
    });
    const response = p.decodeJoinGroupResponse(version, await request(addr, 11, version, body));
    return { ...response, groupId, groupInstanceId };
  };
  const sync = async (member, protocolType = 'consumer') => {
    const body = p.encodeSyncGroupRequest(5, {
      ...member,
      protocolType,
      assignments: member.members.map(({ memberId }) => ({ memberId, assignment })),
    });
    return p.decodeSyncGroupResponse(5, await request(addr, 14, 5, body));
  };
  const heartbeat = async (member) =>
    p.decodeHeartbeatResponse(4, await request(addr, 12, 4, p.encodeHeartbeatRequest(4, member)));
  const leave = async (member) => {
    const body = p.encodeLeaveGroupRequest(5, { groupId, members: [member] });
    return p.decodeLeaveGroupResponse(5, await request(addr, 13, 5, body)).members[0];
  };
  const commit = async (member, committedOffset) => {
    const body = encodeOffsetCommitRequest(9, {
      ...member,
      topics: [{ name: topic, partitions: [{ partitionIndex: 0, committedOffset }] }],
    });
    return decodeOffsetCommitResponse(9, await request(addr, 8, 9, body)).topics[0].partitions[0];
  };
  const committed = async () => {
    const body = encodeOffsetFetchRequest(7, { groupId, topics: [{ name: topic, partitions: [0] }] });
    return decodeOffsetFetchResponse(7, await request(addr, 9, 7, body)).topics[0].partitions[0]
      .committedOffset;
  };
  const describe = async () => {
    const body = encodeDescribeGroupsRequest(5, { groupIds: [groupId] });
    return decodeDescribeGroupsResponse(5, await request(addr, 15, 5, body)).groups[0];
  };
  return { join, sync, heartbeat, leave, commit, committed, describe };
}

test('a static restart keeps the assignment and fences the previous owner across group APIs', async (t) => {
  const { join, sync, heartbeat, leave, commit, committed } = await fixture(t);
  const first = await join('worker');
  assert.equal(first.errorCode, 0);
  assert.equal((await sync(first, 'other')).errorCode, codes.inconsistentGroupProtocol);
  assert.equal((await commit(first, 9n)).errorCode, codes.rebalanceInProgress);
  assert.equal(await committed(), -1n);
  assert.deepEqual((await sync(first)).assignment, assignment);
  assert.equal((await commit(first, 1n)).errorCode, 0);
  const next = await join('worker');
  assert.notEqual(next.memberId, first.memberId);
  assert.equal(next.generationId, first.generationId);
  assert.equal(next.skipAssignment, true);
  assert.equal(next.leader, next.memberId);
  assert.deepEqual((await sync({ ...next, members: [] })).assignment, assignment);
  assert.equal((await join('worker', first.memberId)).errorCode, codes.fencedInstanceId);
  assert.equal((await heartbeat(first)).errorCode, codes.fencedInstanceId);
  assert.equal((await sync(first)).errorCode, codes.fencedInstanceId);
  assert.equal((await commit(first, 2n)).errorCode, codes.fencedInstanceId);
  assert.equal((await leave(first)).errorCode, codes.fencedInstanceId);
  assert.equal((await join('unassigned', next.memberId)).errorCode, codes.unknownMemberId);
  assert.equal((await heartbeat(next)).errorCode, 0);
  assert.equal(await committed(), 1n);
  const legacy = await join('worker', '', ['range'], 8);
  assert.equal(legacy.generationId, next.generationId);
  assert.equal(legacy.leader, next.memberId);
  assert.deepEqual(legacy.members, []);
  assert.deepEqual((await sync(legacy)).assignment, assignment);
  assert.equal((await leave({ memberId: '', groupInstanceId: 'worker' })).errorCode, 0);
  assert.equal((await heartbeat(legacy)).errorCode, codes.unknownMemberId);
});

test('members vote among shared protocols and can finish offset commits during revocation', async (t) => {
  const { join, sync, heartbeat, commit, committed, describe } = await fixture(t);
  const prefs = ['range', 'roundrobin'];
  const first = await join('a', '', prefs);
  assert.equal((await sync(first)).errorCode, 0);
  const others = Promise.all(
    ['b', 'c'].map((instance) => join(instance, '', ['custom', 'roundrobin', 'range'])),
  );
  await eventually(async () => (await describe()).members.length === 3);
  assert.equal((await heartbeat(first)).errorCode, codes.rebalanceInProgress);
  assert.equal((await commit(first, 4n)).errorCode, 0);
  const leader = await join('a', first.memberId, prefs);
  assert.equal(leader.protocolName, 'roundrobin');
  assert.equal(leader.members.length, 3);
  assert.equal((await commit(first, 3n)).errorCode, codes.illegalGeneration);
  assert.equal((await commit(leader, 5n)).errorCode, codes.rebalanceInProgress);
  assert.equal(await committed(), 4n);
  assert.equal((await sync(leader)).errorCode, 0);
  for (const member of await others) {
    assert.equal(member.protocolName, leader.protocolName);
    assert.deepEqual((await sync(member)).assignment, assignment);
  }
  assert.equal((await commit(leader, 6n)).errorCode, 0);
  assert.equal(await committed(), 6n);
});

test('heartbeats cannot extend a rebalance past the group deadline', async (t) => {
  const { join, sync, heartbeat } = await fixture(t, 600);
  const a = await join('a');
  assert.equal((await sync(a)).errorCode, 0);
  const b = join('b');
  for (let i = 0; i < 4; i++) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal((await heartbeat(a)).errorCode, codes.rebalanceInProgress);
  }
  const next = await b;
  assert.equal(next.errorCode, 0);
  assert.equal(next.members.length, 1);
  assert.equal((await sync(next)).errorCode, 0);
  assert.equal((await heartbeat(a)).errorCode, codes.unknownMemberId);
});
