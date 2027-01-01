import { randomUUID } from 'node:crypto';
import { Agent, createServer, request, type IncomingMessage } from 'node:http';
import type { Config } from '../options.js';
import { listen, connections } from '../network.js';
import type { Action, Topic } from '../controller.js';
import type { Reply, Rpc } from './group.js';

export interface Hint {
  gid: string;
  term: number;
  inSync: number[];
}
export type ControllerRequest =
  { kind: 'action'; action: Action } | { kind: 'describeTopic'; name: string };
export type Message =
  { kind: 'raft'; gid: string; rpc: Rpc } | { kind: 'status'; leaders: Hint[] } | ControllerRequest;
export type Response = Reply | { code: number; message?: string; value?: string; topic?: Topic };

async function readJson(input: IncomingMessage) {
  const buffers: Buffer[] = [];
  let length = 0;
  for await (const chunk of input) {
    length += chunk.length;
    if (length > 32 * 1024 * 1024) throw new RangeError('RPC too large');
    buffers.push(chunk);
  }
  return JSON.parse(Buffer.concat(buffers, length).toString());
}

type Pending = { msg: Message; resolve: (result: Response | undefined) => void };
type Chunk = { id: string; index: number; last: boolean; data: string };
const chunkBytes = 256 * 1024;

export class Transport {
  private queued = new Map<number, Pending[]>();
  private uploads = new Map<string, { parts: Buffer[]; timer: NodeJS.Timeout }>();
  private bulk = new Agent({ keepAlive: true, maxSockets: 4 });
  private server = createServer({ requestTimeout: 10000 });
  private shutdown = connections(this.server);
  private agent = new Agent({ keepAlive: true, maxSockets: 32, timeout: 3000 });
  private closed = false;
  private identity: string;
  constructor(private cfg: Config) {
    this.server.headersTimeout = 5000;
    this.identity = JSON.stringify([cfg.clusterId, cfg.members]);
  }
  async start(handle: (from: number, m: Message) => Promise<Response>) {
    if (!this.cfg.fixed) return;
    this.server.on('request', async (req, res) => {
      if (
        req.method !== 'POST' ||
        req.url !== '/rpc' ||
        (this.cfg.rpcToken && req.headers.authorization !== 'Bearer ' + this.cfg.rpcToken)
      ) {
        res.writeHead(403).end();
        return;
      }
      try {
        const { from, identity, msg, batch, chunk } = await readJson(req);
        if (
          this.closed ||
          identity !== this.identity ||
          from === this.cfg.nodeId ||
          !this.cfg.members.some((m) => m.nodeId === from)
        ) {
          res.writeHead(409).end();
          return;
        }
        const reply = batch
          ? await Promise.all(batch.map((item: Message) => handle(from, item)))
          : chunk
            ? await this.accept(from, chunk, handle)
            : await handle(from, msg);
        res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(reply));
      } catch {
        res.writeHead(400).end();
      }
    });
    await listen(this.server, this.cfg.host, this.cfg.rpcPort);
  }

  private async accept(
    from: number,
    chunk: Chunk,
    handle: (from: number, m: Message) => Promise<Response>,
  ) {
    const key = from + ':' + chunk.id;
    let upload = this.uploads.get(key);
    if (!upload && chunk.index === 0) {
      const timer = setTimeout(() => this.uploads.delete(key), 15000);
      timer.unref();
      upload = { parts: [], timer };
      this.uploads.set(key, upload);
    }
    if (!upload || chunk.index > upload.parts.length) throw new Error('Missing replication chunk');
    upload.timer.refresh();
    if (chunk.index === upload.parts.length) upload.parts.push(Buffer.from(chunk.data, 'base64'));
    if (!chunk.last) return { next: upload.parts.length };
    this.uploads.delete(key);
    clearTimeout(upload.timer);
    return handle(from, JSON.parse(Buffer.concat(upload.parts).toString()));
  }

  private async transfer(to: number, body: Buffer, progress?: () => boolean) {
    const id = randomUUID();
    for (let index = 0; index * chunkBytes < body.length; index++) {
      const end = (index + 1) * chunkBytes;
      const chunk = {
        id,
        index,
        last: end >= body.length,
        data: body.subarray(index * chunkBytes, end).toString('base64'),
      };
      let reply;
      for (let attempt = 0; attempt < 3 && !reply; attempt++)
        reply = await this.post<Response & { next?: number }>(to, { chunk }, 4000, this.bulk);
      if (!reply || chunk.last) return reply;
      if (reply.next !== index + 1 || progress?.() === false) return;
    }
    return undefined;
  }

  call(to: number, msg: Message, progress?: () => boolean): Promise<Response | undefined> {
    if (msg.kind !== 'raft') return this.post(to, { msg }, msg.kind === 'status' ? 750 : 6000);
    if (msg.rpc.kind === 'install' || (msg.rpc.kind === 'append' && msg.rpc.entries.length)) {
      const body = Buffer.from(JSON.stringify(msg));
      if (body.length > chunkBytes) return this.transfer(to, body, progress);
      return this.post(to, { msg }, 4000, this.bulk);
    }
    return new Promise((resolve) => {
      let queue = this.queued.get(to);
      if (!queue) {
        queue = [];
        this.queued.set(to, queue);
        queueMicrotask(() => this.flush(to));
      }
      queue.push({ msg, resolve });
    });
  }

  private flush(to: number) {
    const queue = this.queued.get(to)!;
    this.queued.delete(to);
    for (let i = 0; i < queue.length; i += 512) {
      const page = queue.slice(i, i + 512);
      void this.post<Response[]>(to, { batch: page.map((p) => p.msg) }, 750).then((replies) => {
        page.forEach((p, j) => p.resolve(replies?.[j]));
      });
    }
  }

  private post<T>(to: number, payload: object, ms: number, agent = this.agent): Promise<T | undefined> {
    const peer = this.cfg.members.find((m) => m.nodeId === to);
    if (!peer || this.closed) return Promise.resolve(undefined);
    const body = JSON.stringify({ from: this.cfg.nodeId, identity: this.identity, ...payload });
    return new Promise((resolve) => {
      const req = request(
        {
          host: peer.host,
          port: peer.rpcPort,
          path: '/rpc',
          method: 'POST',
          agent,
          headers: {
            'content-type': 'application/json',
            'content-length': Buffer.byteLength(body),
            ...(this.cfg.rpcToken ? { authorization: 'Bearer ' + this.cfg.rpcToken } : {}),
          },
        },
        (res) => {
          if (res.statusCode !== 200) {
            res.resume();
            resolve(undefined);
            return;
          }
          readJson(res).then(resolve, () => resolve(undefined));
        },
      );
      const timeout = setTimeout(() => {
        req.destroy();
        resolve(undefined);
      }, ms);
      req.on('error', () => resolve(undefined));
      req.on('close', () => clearTimeout(timeout));
      req.end(body);
    });
  }

  async close() {
    this.closed = true;
    this.agent.destroy();
    this.bulk.destroy();
    for (const upload of this.uploads.values()) clearTimeout(upload.timer);
    this.uploads.clear();
    await this.shutdown();
  }
}
