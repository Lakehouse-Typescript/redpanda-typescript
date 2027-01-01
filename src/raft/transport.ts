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

export class Transport {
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
        const { from, identity, msg } = await readJson(req);
        if (
          this.closed ||
          identity !== this.identity ||
          from === this.cfg.nodeId ||
          !this.cfg.members.some((m) => m.nodeId === from)
        ) {
          res.writeHead(409).end();
          return;
        }
        const reply = await handle(from, msg);
        res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(reply));
      } catch {
        res.writeHead(400).end();
      }
    });
    await listen(this.server, this.cfg.host, this.cfg.rpcPort);
  }

  call(to: number, msg: Message): Promise<Response | undefined> {
    const peer = this.cfg.members.find((m) => m.nodeId === to);
    if (!peer || this.closed) return Promise.resolve(undefined);
    const body = JSON.stringify({ from: this.cfg.nodeId, identity: this.identity, msg });
    return new Promise((resolve) => {
      const req = request(
        {
          host: peer.host,
          port: peer.rpcPort,
          path: '/rpc',
          method: 'POST',
          agent: this.agent,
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
      const timeout = setTimeout(
        () => req.destroy(),
        msg.kind === 'action' || msg.kind === 'describeTopic' ? 6000 : 750,
      );
      req.on('error', () => resolve(undefined));
      req.on('close', () => clearTimeout(timeout));
      req.end(body);
    });
  }

  async close() {
    this.closed = true;
    this.agent.destroy();
    await this.shutdown();
  }
}
