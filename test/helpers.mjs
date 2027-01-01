import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { connect } from 'node:net';
import { once } from 'node:events';
import { createRedpandaServer } from 'redpanda-typescript';
import {
  KafkaFrameDecoder,
  decodeResponseBody,
  encodeRequestFrame,
  requestHeaderVersionForApi,
  responseHeaderVersionForApi,
} from 'kafka-platform/protocol/frame';

export async function folder(t) {
  const dir = await mkdtemp(join(tmpdir(), 'redpanda-test-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

export async function start(t, options = {}) {
  const server = createRedpandaServer(options);
  t.after(() => server.close());
  const address = await server.start();
  return { server, ...address };
}

export async function request({ host, port }, apiKey, apiVersion, body, fragment = false) {
  const socket = connect({ host, port });
  const correlationId = 1234;
  try {
    await once(socket, 'connect');
    const frame = encodeRequestFrame(
      {
        apiKey,
        apiVersion,
        clientId: 'probe',
        correlationId,
        headerVersion: requestHeaderVersionForApi(apiKey, apiVersion),
      },
      body,
    );
    if (fragment) {
      socket.write(frame.slice(0, 3));
      await new Promise((resolve) => setImmediate(resolve));
      socket.write(frame.slice(3, 10));
    }
    socket.write(frame.slice(fragment ? 10 : 0));
    const decoder = new KafkaFrameDecoder();
    for await (const data of socket) {
      const [response] = decoder.push(data);
      if (response)
        return decodeResponseBody(
          response,
          correlationId,
          responseHeaderVersionForApi(apiKey, apiVersion),
        );
    }
    throw new Error('Connection closed without a response for ' + apiKey + ' v' + apiVersion);
  } finally {
    socket.destroy();
  }
}
