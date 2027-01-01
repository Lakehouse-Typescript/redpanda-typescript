import { execFile, spawn } from 'node:child_process';
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import { KafkaClient } from 'kafka-platform/client';

const exec = promisify(execFile);
const cwd = await mkdtemp(join(tmpdir(), 'redpanda-package-'));
try {
  const packed = await exec('npm', ['pack', '--json', '--pack-destination', cwd]);
  const [{ filename, files, version }] = JSON.parse(packed.stdout);
  const names = files.map((f) => f.path);
  for (const required of [
    'dist/cli.js',
    'dist/index.js',
    'dist/index.d.ts',
    'README.md',
    'GUIDE.md',
    'LICENSE',
    'examples/orders.mjs',
  ])
    assert.ok(names.includes(required), required);
  assert.ok(names.every((path) => !/(node_modules|\.sqlite|\.log|^test\/|^src\/)/.test(path)));
  await writeFile(
    join(cwd, 'package.json'),
    JSON.stringify({ name: 'broker-smoke', private: true, type: 'module' }),
  );
  await exec(
    'npm',
    ['install', '--prefer-offline', '--no-fund', '--no-audit', '--ignore-scripts', './' + filename],
    { cwd, timeout: 60000 },
  );
  const options = {
    compilerOptions: {
      target: 'ES2023',
      module: 'NodeNext',
      strict: true,
      skipLibCheck: false,
      types: ['node'],
      typeRoots: [resolve('node_modules/@types')],
    },
    include: ['consumer.ts'],
  };
  await writeFile(join(cwd, 'tsconfig.json'), JSON.stringify(options));
  await writeFile(
    join(cwd, 'consumer.ts'),
    `
    import {createRedpandaServer,type RedpandaOptions,type Message,type BrokerAddress} from 'redpanda-typescript';
    import type {FetchResult,FetchedRecord,ProduceResult} from 'redpanda-typescript';
    const options:RedpandaOptions={port:0,adminPort:false};
    const messages:Message[]=[{value:'package'}];
    const server=createRedpandaServer(options);
    try {
      const address:BrokerAddress=await server.start();
      if(address.port<=0) throw new Error('Expected a TCP port');
      await server.createTopic('demo');
      const {id:topicId}=await server.describeTopic('demo');
      const sent:ProduceResult=await server.produce({topic:'demo',topicId,messages});
      const result:FetchResult=await server.fetch({topic:'demo',topicId,offset:sent.baseOffset});
      const first:FetchedRecord=result.records[0];
      if(first.offset!==0n) throw new Error('Expected offset zero');
    } finally {await server.close();}
  `,
  );
  await exec(resolve('node_modules/.bin/tsc'), ['-p', cwd], { cwd });
  await exec(process.execPath, ['consumer.js'], { cwd, timeout: 10000 });
  const cli = join(cwd, 'node_modules/.bin/redpanda-typescript');
  assert.equal((await exec(cli, ['--version'], { cwd })).stdout.trim(), version);
  assert.match((await exec(cli, ['--help'], { cwd })).stdout, /--data-dir/);
  const child = spawn(
    cli,
    ['start', '--data-dir', 'store', '--port', '0', '--admin-port', '0', '--proxy-port', '0'],
    { cwd, stdio: ['ignore', 'pipe', 'inherit'] },
  );
  const exit = once(child, 'exit');
  const timeout = setTimeout(() => child.kill('SIGKILL'), 15000);
  try {
    const lines = createInterface({ input: child.stdout });
    const { value } = await lines[Symbol.asyncIterator]().next();
    const { adminUrl, brokers, proxyUrl } = JSON.parse(value);
    const client = new KafkaClient({ brokers });
    try {
      await client.send({ topic: 'orders', messages: [{ value: '"paid"' }] });
      const response = await fetch(proxyUrl + '/topics/orders/partitions/0/records?offset=0', {
        headers: { accept: 'application/vnd.kafka.json.v2+json' },
      });
      assert.equal((await response.json())[0].value, 'paid');
      assert.equal(
        (await (await fetch(adminUrl + '/v1/cluster/health_overview')).json()).is_healthy,
        true,
      );
    } finally {
      await client.disconnectAsync();
    }
  } finally {
    child.kill('SIGTERM');
    const [code] = await exit;
    clearTimeout(timeout);
    assert.equal(code, 0);
  }
  console.log(
    'Verified ' + filename + ' in a clean TypeScript project, including CLI startup and shutdown.',
  );
} finally {
  await rm(cwd, { recursive: true, force: true });
}
