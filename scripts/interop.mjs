import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createRedpandaServer } from 'redpanda-typescript';

const broker = createRedpandaServer({ adminPort: false });
try {
  const { brokers } = await broker.start();
  const java = process.argv[2] === 'java';
  if (java && !process.env.KAFKA_CLASSPATH)
    throw new Error('Supply KAFKA_CLASSPATH with Kafka clients and SLF4J');
  const cmd = java ? 'java' : (process.env.PYTHON ?? 'python3');
  const args = java
    ? ['--class-path', process.env.KAFKA_CLASSPATH, 'scripts/Interop.java']
    : ['scripts/interop.py'];
  const child = spawn(cmd, [...args, brokers[0]], { stdio: 'inherit', timeout: 50000 });
  const [code, signal] = await once(child, 'close');
  if (code !== 0) throw new Error(cmd + ' exited with ' + (signal ?? code));
} finally {
  await broker.close();
}
