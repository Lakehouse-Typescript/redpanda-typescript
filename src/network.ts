import { once } from 'node:events';
import type { Server, Socket } from 'node:net';

export async function listen(server: Server, host: string, port: number) {
  const opening = once(server, 'listening');
  server.listen(port, host);
  await opening;
  const addr = server.address();
  if (!addr || typeof addr === 'string') throw new Error('Expected TCP address');
  return addr.port;
}

export function connections(server: Server) {
  const sockets = new Set<Socket>();
  server.on('connection', (socket) => {
    sockets.add(socket);
    socket.on('close', () => sockets.delete(socket));
  });
  return async () => {
    const done = new Promise<void>((resolve) => server.close(() => resolve()));
    for (const s of sockets) s.destroy();
    await done;
  };
}

export class Signal {
  private waits = new Set<() => void>();
  private ended = false;
  version = 0;
  get closed() {
    return this.ended;
  }
  wait(ms: number, signal?: AbortSignal) {
    if (this.ended || ms <= 0 || signal?.aborted) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const finish = () => {
        clearTimeout(timer);
        this.waits.delete(finish);
        signal?.removeEventListener('abort', finish);
        resolve();
      };
      const timer = setTimeout(finish, ms);
      this.waits.add(finish);
      signal?.addEventListener('abort', finish, { once: true });
    });
  }
  notify() {
    this.version++;
    for (const finish of this.waits) finish();
  }
  close() {
    this.ended = true;
    this.notify();
  }
}
