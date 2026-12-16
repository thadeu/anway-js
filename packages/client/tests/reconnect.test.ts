import { createServer, type Server, type Socket } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';

import { afterEach, describe, expect, it } from 'vitest';

import Anway, { ConnectionError, Job, ServerError } from '../src/index';
import { cleanup, freePort, openClient, processed, record, startServer, TestServer, waitFor } from './support/server';

const fakes: Server[] = [];

afterEach(async () => {
  fakes.splice(0).forEach(server => server.close());

  await cleanup();
});

const quiet = { warn: () => {} };

/** A server that replies to the handshake, and runs each command with the reply function of its connection. */
async function fakeServer(reply: (connection: number, line: string, socket: Socket) => void): Promise<string> {
  let connections = 0;

  const server = createServer(socket => {
    const connection = connections++;

    socket.on('error', () => {});
    socket.write('+HI {"v":2}\r\n');

    socket.on('data', chunk => {
      for (const line of chunk.toString().split('\r\n').filter(Boolean)) {
        if (line.startsWith('HELLO')) socket.write('+OK\r\n');
        else reply(connection, line, socket);
      }
    });
  });

  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));

  fakes.push(server);

  return `tcp://127.0.0.1:${(server.address() as { port: number }).port}`;
}

describe('reconnect', () => {
  it('R01 sends a push again on a new connection when a pooled connection was closed', async () => {
    const server = await startServer();
    const recorder = await record(server);
    const client = openClient(recorder.url, { poolSize: 1 });

    await client.push(new Job('one'));

    recorder.drop();

    await client.push(new Job('two'));

    expect((await client.queueSizes()).default).toBe(2);
    expect(recorder.verbs.filter(verb => verb === 'HELLO')).toHaveLength(2);
    expect(client.reconnects).toBe(1);
  });

  it('R02 opens a connection again when it was idle for longer than idleTimeout', async () => {
    const server = await startServer();
    const recorder = await record(server);
    const client = openClient(recorder.url, { poolSize: 1, idleTimeout: 50 });

    await client.push(new Job('one'));
    await sleep(100);
    await client.push(new Job('two'));

    expect(recorder.verbs).toEqual(['HELLO', 'PUSH', 'HELLO', 'PUSH']);
    expect(client.reconnects).toBe(0);
  });

  it('R03 treats a duplicate jid after a lost reply as a success', async () => {
    const url = await fakeServer((connection, line, socket) => {
      if (connection === 0) socket.destroy();
      else socket.write('-ERR job id already exists\r\n');
    });

    const client = openClient(url, { wid: undefined, poolSize: 1 });
    const job = new Job('one');

    expect(await client.push(job)).toBe(job.jid);
  });

  it('R04 never sends a command again after a reply of the server', async () => {
    let pushes = 0;

    const url = await fakeServer((_connection, _line, socket) => {
      pushes++;
      socket.write('-ERR job id already exists\r\n');
    });

    const client = openClient(url, { wid: undefined });

    await expect(client.push(new Job('one'))).rejects.toBeInstanceOf(ServerError);
    expect(pushes).toBe(1);
  });

  it('R05 waits for a server that restarts', async () => {
    const server = await startServer();
    const client = openClient(server.url);

    await client.push(new Job('one'));
    await server.kill();

    const restart = sleep(300).then(() => server.start());

    await client.push(new Job('two'));
    await restart;

    expect(client.reconnects).toBeGreaterThan(0);
  });

  it('R06 rejects with ConnectionError when reconnectTimeout ends', async () => {
    const port = await freePort();
    const client = openClient(`tcp://127.0.0.1:${port}`, { reconnectTimeout: 300 });
    const started = Date.now();

    await expect(client.push(new Job('one'))).rejects.toBeInstanceOf(ConnectionError);
    expect(Date.now() - started).toBeLessThan(2_000);
  });

  it('R07 a worker runs jobs after the server restarts', async () => {
    const server = await startServer();
    const client = openClient(server.url, { reconnectTimeout: 10_000 });
    const done: string[] = [];
    const stop = new AbortController();

    const worker = new Anway.Worker({ url: server.url, concurrency: 2, beatInterval: 100, logger: quiet });

    worker.on('job', job => {
      done.push(job.jid);
    });

    const run = worker.run({ signal: stop.signal, handleSignals: false });
    const first = new Job('job');

    await client.push(first);
    await waitFor(() => done.includes(first.jid));

    await server.restart();

    const second = new Job('job');

    await client.push(second);
    await waitFor(() => done.includes(second.jid), 15_000);

    stop.abort();
    await run;

    expect(await processed(client)).toBeGreaterThan(0);
  });

  it('R08 a worker that starts before the server waits for it', async () => {
    const server = new TestServer();

    server.port = await freePort();

    const done: string[] = [];
    const stop = new AbortController();

    const worker = new Anway.Worker({ url: server.url, beatInterval: 100, reconnectTimeout: 200, logger: quiet });

    worker.on('job', job => {
      done.push(job.jid);
    });

    const run = worker.run({ signal: stop.signal, handleSignals: false });

    await sleep(500);
    await server.start();

    try {
      const job = new Job('job');

      await openClient(server.url).push(job);
      await waitFor(() => done.includes(job.jid), 15_000);

      stop.abort();
      await run;
    } finally {
      await server.cleanup();
    }
  });
});
