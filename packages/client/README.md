<p>
  <a href="https://github.com/thadeu/anway">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/thadeu/anway/main/brand/png/lockup-on-dark.png">
      <img src="https://raw.githubusercontent.com/thadeu/anway/main/brand/png/lockup-on-light.png" alt="Anway" width="320">
    </picture>
  </a>
</p>

# @anway/client

TypeScript client and worker for [Anway](https://github.com/thadeu/anway). Node 24 or later, or Bun 1.2 or later. ESM and CommonJS. No runtime dependencies.

```bash
pnpm add @anway/client
```

The server address comes from `ANWAY_URL`, for example `tcp://:password@localhost:7419`. Use `tcp+tls://` for TLS.

## Push

```ts
import Anway from '@anway/client';

const client = new Anway.Client();

await client.push(new Anway.Job('email.send', ['a@b.com']));
```

`new Anway.Job(event, args, options)` takes the keys of the [options](#options). Args must be JSON types. Dates, class instances, `undefined`, and `NaN` throw a `TypeError`.

```ts
new Anway.Job('report', [42], { queue: 'low', at: new Date(Date.now() + 60_000) });
new Anway.Job('sync', [42], { uniqueFor: 600, uniqueUntil: 'start' });
new Anway.Job('mail.send', ['a@b.com'], { track: true, onDead: { event: 'mail.bounced', queue: 'rails' } });
```

One client works for many concurrent callers.

### Bulk push

`pushBulk` sends up to 1,000 jobs with one `PUSHB` command. The server puts them in with one write.

```ts
const failures = await client.pushBulk(users.map(user => new Anway.Job('email.send', [user.email])));

for (const [jid, reason] of Object.entries(failures)) console.warn(jid, reason);
```

- The reply has the reason for each job that is not in, by jid. It is `{}` when all jobs are in.
- A refused job, such as a duplicate jid or a unique lock, does not stop the other jobs.
- More than 1,000 jobs reject with a `RangeError`, and the client sends nothing. Send a longer list in parts.

### Async push

`pushAsync` hands the job to a pusher in the client and resolves at once, before the server has it. The pusher sends the jobs with `PUSHB`: 100 jobs, or the jobs it has 5 ms after the first one. Use it in a request handler that pushes a job on each call, so that the answer does not wait for the synced write of the server.

```ts
const client = new Anway.Client({ async: { onError: (jobs, reason) => console.error(jobs.length, reason) } });

await client.pushAsync(new Anway.Job('call.created', [{ id: 42 }], { queue: 'events' }));

await client.flush(2_000);
await client.close();
```

- `async` options: `batch` (100, at most 1,000), `linger` (5 ms), `maxPending` (10,000), `retries` (3), `closeTimeout` (5,000 ms) and `onError`.
- When `maxPending` jobs wait, `pushAsync` sends the job with `push` and waits for it. Memory does not grow.
- A failed `PUSHB` is sent again after 100, 200 and 400 ms. A job that the server refuses, and the jobs of a `PUSHB` whose retries end, go to `onError`. Without it, the client logs each job with `console.error`.
- `close()` now returns a promise: it sends the jobs that wait, then closes the connections.
- **What you trade:** a process that ends before `flush` or `close` (a crash, `kill -9`) loses the jobs that wait. Use `push` for jobs that must never be lost.

## Worker

```ts
import Anway from '@anway/client';

const worker = new Anway.Worker({ queues: ['critical', 'default'], concurrency: 10 });

worker.on<[string]>('email.send', async (job, { signal }) => {
  const [address] = job.args;

  await sendEmail(address, { signal });
});

worker.use(async (job, next) => {
  const started = Date.now();
  const result = await next();

  console.log(job.type, Date.now() - started);

  return result;
});

await worker.run();
```

Run the file as a normal process: `node worker.js` or `bun worker.ts`.

`worker.on(event, handler, ...options)` declares the handler of an event. In the handler, `job.type` is the event of the job.

- A worker has one handler for each event. A second `on` for the same event throws an `Error`. For more than one flow on one topic, use more than one event, and subscribe each event to the topic.
- The option sets merge in order. See [options](#options).
- When the declaration has `topics`, `cron`, or `queue`, the worker also fetches from that queue.
- `on` uses only `queue`, `retry`, `reserveFor`, `topics`, and `cron`. The keys for a push, such as `at`, `uniqueFor`, and `custom`, have no effect in `on`.

A thrown error or a rejected promise fails the job, and the server retries it. Delivery is at least once, so handlers must be idempotent.

### Worker options

| Option | Default | Note |
|---|---|---|
| `url` | `ANWAY_URL` | |
| `queues` | `['default']` | The worker fetches them in order. |
| `concurrency` | `10` | The number of job slots. See [concurrency and autoscale](#concurrency-and-autoscale). |
| `hostname` | `os.hostname()` | The name of the worker in the web UI, with `tag`. |
| `tag` | None | A short name for the app or the role of the process, such as `shop`. It is also the tag of the [cron](#cron) entries of the worker. |
| `name` | `ANWAY_WORKER_NAME`, else none | An optional label that the web UI shows in place of `hostname:pid`, such as `Mailer`. It is only a label: `hostname` and `tag` stay the identity of the worker. |
| `autoscale` | Off | `{ max }` or `{ min, max }`. Starts the worker with autoscale on. |
| `maxConcurrency` | None | The most slots that the worker can run, such as the size of its database pool. |
| `shutdownTimeout` | `25000` | Milliseconds for running jobs to finish at a stop. |
| `cancelGrace` | `5000` | Milliseconds for canceled jobs to return. |
| `beatInterval` | `15000` | Milliseconds between heartbeats. |
| `labels` | `[]` | The worker also sends the label `js`. |
| `timeout` | `10000` | Milliseconds for each server call. |
| `tls` | None | `node:tls` options for `tcp+tls://`. |
| `logger` | `console` | An object with `warn`. |

### Concurrency and autoscale

Node and Bun run JavaScript on one thread. A worker does not start threads. It starts **job slots**. A slot is one loop in the event loop: it fetches a job, runs it, and then fetches the next job. `concurrency` is the number of slots, so it is the number of jobs in progress at the same time.

More slots help jobs that wait on I/O, such as HTTP calls or the database. More slots do not help jobs that use the CPU. Synchronous CPU work blocks the event loop, and this also stops the heartbeat. Move heavy CPU work to `worker_threads`, or run more processes.

The web UI shows the slots as threads. The server can change the number of slots while the worker runs: from the web UI, from the HTTP API, or with autoscale.

```ts
const worker = new Anway.Worker({
  concurrency: 5,
  hostname: 'worker.1',
  tag: 'shop',
  autoscale: { min: 5, max: 40 },
  maxConcurrency: 40,
});
```

- The worker sends its slots, queues, `tag`, `autoscale`, and `maxConcurrency` in `HELLO`. It sends its slots in each `BEAT`, also in the first `BEAT` at start. Thus the web UI can scale the worker at once.
- When the server asks for more slots, the worker starts them at once. When it asks for fewer slots, a slot stops after its job. The worker never stops a running job to scale down.
- When the server asks for more slots while a stop is pending, the worker cancels the stop first. Thus the slots never go above the count.
- The worker never runs more slots than `maxConcurrency`. A `concurrency` above `maxConcurrency` throws a `RangeError`.
- The connection pool grows with the slots.
- After a change, the worker sends a `BEAT` with the new count at once. It does not wait for the next interval.
- After `quiet`, the worker does not change its slots.
- `autoscale` without `min` uses `concurrency` as the min. The server lowers a `max` above `maxConcurrency` to it.
- Each slot can hold a database connection. Set `maxConcurrency` to the size of your database pool, or set the autoscale `max` at or below it. If not, jobs can fail with a pool timeout.
- The server saves a change from the web UI or the API for the worker name: `hostname` and `tag`. A container with a random hostname gets a new name at each deploy. Set a stable `hostname`, such as `worker.1`, to keep the setting across deploys.

See [worker threads](https://github.com/thadeu/anway/blob/main/docs/dev/worker-threads.md) for the autoscale rule.

### Shutdown

The worker stops at SIGTERM, SIGINT, the server `terminate` command, or the `signal` given to `run`. To handle signals yourself, use `worker.run({ handleSignals: false })`. Server `quiet` stops fetching, and the worker stays alive.

1. Running jobs get `shutdownTimeout` (25 seconds) to finish.
2. The worker aborts `context.signal`, and jobs get `cancelGrace` (5 seconds) to return.
3. The worker fails jobs that still run, and `run` resolves. A late result from these handlers is ignored.

Handlers must respect `signal`. JavaScript cannot stop a promise, so a handler that ignores it continues to run until the process ends. Set the container stop timeout above 30 seconds.

## Topics

A topic sends one event to many queues. `publish` makes one job for each subscription of the topic, in one transaction. Each copy is a normal job in the queue of its subscriber, with its own retries and dead set.

In this example, one `chat.message` event goes to three queues: `realtime`, `cassandra`, and `push`.

```ts
import Anway from '@anway/client';

const client = new Anway.Client();

const published = await client.publish('chat.message', [{ room: 'general', body: 'hi' }], { id: 'msg-42' });

console.log(published);
// { event: 'msg-42', jobs: 3, duplicate: false }
```

Each app declares its subscriptions in its worker, with the `topics` key of `on`. The worker records one subscription for each topic, with the event as the job type, and the `queue`, `retry`, and `reserveFor` of the declaration. It adds the queue to the queues of the worker. When `run` starts, the worker sends `SUBSCRIBE` for each subscription, before its first fetch.

```ts
const worker = new Anway.Worker();

worker.on('chat.broadcast', async job => await broadcast(job.args[0]), {
  queue: 'realtime',
  topics: ['chat.message'],
});

worker.on('chat.store', async job => await store(job.custom?.event, job.args[0]), {
  queue: 'cassandra',
  retry: 10,
  topics: ['chat.message', 'chat.edit'],
});

worker.on('chat.notify', async job => await notify(job.args[0]), {
  queue: 'push',
  reserveFor: 60,
  topics: ['chat.message'],
});

await worker.run();
```

- The server saves subscriptions on disk. A copy goes to the queue also when the subscriber app is down.
- `publish(topic, args, { id, uniqueFor, custom })`: with an `id`, a second publish of the same topic and id within `uniqueFor` seconds makes no job, and the reply has `duplicate: true`. The default of `uniqueFor` is one day. `0` turns the check off.
- The server adds `topic` and `event` to `custom` of each copy. Use `custom.event` as the key to make a handler idempotent.
- An event with no subscription goes to the dead set as one job, and the reply has `jobs: 0`.
- `client.subscribe({ topic, queue, event, retry, reserveFor })` is idempotent. `client.unsubscribe({ topic, queue, event })` does not fail for a missing subscription.

### Bulk publish

`publishBulk` sends up to 1,000 events with one `PUBLISHB` command. The server saves all copies in one write, so an import, an outbox relay, or a replay is much faster than one `publish` for each event. Use `publish` for one event, such as in a request.

```ts
const results = await client.publishBulk(
  orders.map(order => ({ topic: 'order.paid', args: [order.id], id: `order-${order.id}` })),
);

for (const result of results) {
  if (result.error) console.warn(`event ${result.event}: ${result.error}`);
}
```

- Each event has `topic` and `args`, and the options of `publish`: `id`, `uniqueFor`, and `custom`.
- The results keep the order of the events. A refused event, such as a bad topic, has `error`, and does not stop the others.
- More than 1,000 events reject with a `RangeError`, and nothing goes to the server. A bulk can make at most 10,000 jobs over all subscriptions.

See [topics](https://github.com/thadeu/anway/blob/main/docs/dev/topics.md) for the server rules.

## Cron

Since v0.6.0, an app declares its cron entries in its own code, as Solid Queue recurring tasks do. The server saves them for the tag of the app, and keeps them after a restart. It runs them with the cron entries of its own config. Schedules use UTC.

Declare the entries in the worker, with the `cron` key of `on` and a `tag`:

```ts
const worker = new Anway.Worker({ tag: 'shop' });

worker.on('credits.refill', refill, { queue: 'billing', retry: 3, cron: '0 0 * * *' });
worker.on('report.daily', report, { cron: ['0 6 * * *', '0 18 * * *'] });

await worker.run();
```

- `cron` takes a string or an array of strings. Each schedule makes one entry. Its job has the event as its type, and the `queue`, `retry`, and `reserveFor` of the declaration.
- When `run` starts, the worker sends all its entries in one `SCHEDULE` with its `tag`, before its first fetch.
- The server replaces all entries of the tag. So an entry that you remove from the code goes away at the next start.
- A worker with cron entries and no `tag` does not start: `run` rejects with an `Error`. A default tag could join the entries of two apps on one server.
- A worker with no entries sends no `SCHEDULE`. So to remove the last entry of a tag, call `client.unschedule('shop')` once.
- All processes with one tag must declare the same entries, because the last `SCHEDULE` wins.
- The worker also fetches from the queue of each cron job.
- A bad schedule rejects `run` with a `ServerError`, and the entries on the server do not change.

Change the entries of a tag from any app, for example from a deploy script:

```ts
const client = new Anway.Client();

await client.schedule('shop', [
  { schedule: '0 0 * * *', job: { event: 'credits.refill', queue: 'billing', retry: 3 } },
  { schedule: '0 6 * * *', job: { event: 'report.daily', args: [7] } },
]);
```

- `job` has the keys of a cron entry in the server config: `event`, `queue`, `args`, `retry`, `reserveFor` in seconds, and `custom`. `event` goes out as `type`, and `type` is the same key.
- `schedule(tag, entries)` replaces all entries of the tag. No entries removes the tag.
- A bad schedule, or an entry with no event, rejects with a `ServerError`, and nothing changes. Args must be JSON types.
- `client.unschedule(tag)` removes all entries of the tag. A missing tag is not an error.
- `GET /api/v1/schedules` on the server shows each entry with `source` `client` and its tag.

See [cron from the app](https://github.com/thadeu/anway/blob/main/docs/dev/configuration.md#cron-from-the-app) for the server rules.

## Options

`new Anway.Job` and `worker.on` take the same keys in every Anway client. This is the [input contract](https://github.com/thadeu/anway/blob/main/docs/dev/clients.md#input-contract). The client changes the keys to the fields of the protocol.

| Key | Wire field | Note |
|---|---|---|
| `queue` | `queue` | The default is `default`. |
| `retry` | `retry` | The server default is 25. `0` discards at the first failure. `-1` goes to the dead set at once. |
| `reserveFor` | `reserve_for` | Seconds. |
| `backtrace` | `backtrace` | Lines. |
| `at` | `at` | A `Date` to run later. For a push only. |
| `uniqueFor` | `custom.unique_for` | Seconds. |
| `uniqueUntil` | `custom.unique_until` | `'success'` or `'start'`. |
| `expiresIn` | `custom.expires_in` | Seconds. |
| `expiresAt` | `custom.expires_at` | A `Date`. It goes out in ISO 8601. |
| `track` | `custom.track` | `true` sends `1`. |
| `onDead` | `custom.on_dead` | `{ event, queue }`. The `event` goes out as `jobtype`. |
| `custom` | `custom` | The keys of the app. The keys above win over a key with the same name here. |
| `topics` | One `SUBSCRIBE` for each topic | For `worker.on` only. A push ignores it. |
| `cron` | One entry of a `SCHEDULE` for each schedule | A string or an array. For `worker.on` only. A push ignores it. See [cron](#cron). |

`worker.on` takes more than one option set. The sets merge in order:

- A single value, such as `queue` or `retry`: the last set that has it wins.
- `topics` and `cron`: the values of all sets add up, in order, with no duplicates.
- `custom`: the objects merge, and a later key wins.

```ts
const realtime: Anway.Options = { queue: 'realtime', retry: 3 };

worker.on('chat.broadcast', broadcast, realtime, { topics: ['chat.message'] });
```

## Client

`Anway.Client` has the operations of [anway-go](https://github.com/thadeu/anway-go), in camelCase.

| Group | Operations |
|---|---|
| Jobs | `push`, `pushBulk`, `fetch`, `ack`, `fail`, `beat`, `heartbeat` |
| Topics | `publish`, `publishBulk`, `subscribe`, `unsubscribe` |
| Cron | `schedule`, `unschedule` |
| Queues | `pauseQueues`, `resumeQueues`, `removeQueues`, `queueSizes`, `info` |
| Admin | `mutate` |
| Batches | `batchNew`, `batchOpen`, `batchCommit`, `batchStatus` |
| Tracking | `trackGet`, `trackSet` |

`mutate(command, target, { event, jids, regexp })` selects jobs by event, jid, or a regular expression.

`heartbeat(currentState, { concurrency })` sends `BEAT` with the slot count of a worker. It returns `{ state, concurrency }`, and a field is `null` when the reply does not have it. `beat(currentState)` returns only the state. `growPool(size)` lets the client hold `size` connections at once.

The error kinds are `NotUniqueError`, `ClosedError`, `ServerError`, and `ConnectionError`. All extend `AnwayError`.

### Connection loss

A connection never stays broken. When a command fails with a `ConnectionError` (the server or a proxy closed the socket, a reset, a timeout), the client closes that connection, opens a new one, and sends the command again. A command on a reused connection goes again at once, up to 3 times. After that, the client tries again with exponential backoff and jitter, until `reconnectTimeout` ends. A short server restart or a network blip does not fail the call.

A reply of the server, such as `ServerError` or `NotUniqueError`, is never sent again. A certificate that the client does not trust rejects at once.

A job has a jid that the client makes, so a push can go again. When the reply of the first send was lost, the server can already have the job: `push` then resolves, and `pushBulk` leaves out the "already exists" reasons. A `NotUniqueError` after a reconnect stays an error, because the client cannot tell the lock of its own first send from the lock of another job.

| Option | Default | |
|---|---|---|
| `idleTimeout` | `30_000` | Milliseconds. A pooled connection unused for longer is opened again before use, so a socket that a proxy or a NAT closed is rare. |
| `reconnectTimeout` | `30_000` | Milliseconds that a call opens new connections before it rejects with `ConnectionError`. |
| `keepAlive` | `15_000` | Milliseconds of no data before the first TCP keepalive probe. Keepalive is always on. |

`Anway.Worker` takes the same options. A worker never stops on a connection loss: it starts even when the server is not up yet, its slots and its heartbeat try again forever, each new connection sends `HELLO` with the identity of the worker, and after a reconnect the worker sends its subscriptions and cron entries again. `client.reconnects` counts the calls that succeeded on a new connection after a connection loss.

Named imports also work: `import { Client, Job, Worker } from '@anway/client'`.

## License

MIT
