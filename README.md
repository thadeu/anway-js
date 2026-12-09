<p>
  <a href="https://github.com/thadeu/anway">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/thadeu/anway/main/brand/png/lockup-on-dark.png">
      <img src="https://raw.githubusercontent.com/thadeu/anway/main/brand/png/lockup-on-light.png" alt="Anway" width="320">
    </picture>
  </a>
</p>

# anway-js

TypeScript client and worker for [Anway](https://github.com/thadeu/anway), the language-agnostic background job server by Clowk. Push jobs from any Node or Bun app, and run them in a worker in the same language, or in Ruby or Go.

- **Node 24+ and Bun 1.2+.** ESM and CommonJS, with types.
- **No runtime dependencies.**
- **One contract for all clients.** The same options as [anway-ruby](https://github.com/thadeu/anway-ruby) and [anway-go](https://github.com/thadeu/anway-go), so a job pushed in TypeScript runs in a Ruby worker, and the reverse.
- **Faktory compatible.** It speaks the public Faktory work protocol.

| Package | Purpose |
|---|---|
| [`@anway/client`](packages/client) | Client and worker for Node and Bun. Full docs in its [README](packages/client/README.md). |

## Install

```bash
pnpm add @anway/client
```

Start a server (see [Docker](https://github.com/thadeu/anway/blob/main/docs/dev/docker.md)):

```bash
docker run -p 7419:7419 -e ANWAY_PASSWORD=change-me -v anway-data:/data ghcr.io/thadeu/anway
```

Then set `ANWAY_URL=tcp://:change-me@localhost:7419` in your app. Use `tcp+tls://` for TLS.

## Push a job

```ts
import Anway from '@anway/client';

const client = new Anway.Client();

await client.push(new Anway.Job('email.send', ['a@b.com']));

await client.push(new Anway.Job('report.build', [42], {
  queue: 'low',
  at: new Date(Date.now() + 60_000),
  uniqueFor: 600,
}));
```

`pushBulk` sends up to 1,000 jobs in one command and one server write.

## Run a worker

```ts
import Anway from '@anway/client';

const worker = new Anway.Worker({ queues: ['critical', 'default'], concurrency: 10 });

worker.on<[string]>('email.send', async (job, { signal }) => {
  const [address] = job.args;

  await sendEmail(address, { signal });
});

await worker.run();
```

A handler that throws fails the job, and the server retries it. Delivery is at least once, so make your handlers idempotent.

## Topics

One event, many queues. Each subscriber gets its own copy, with its own retries.

```ts
await client.publish('chat.message', [{ room: 'general', body: 'hi' }], { id: 'msg-42' });

worker.on('chat.broadcast', async job => await broadcast(job.args[0]), {
  queue: 'realtime',
  topics: ['chat.message'],
});
```

## Cron from the app

Declare recurring jobs next to their handler. The worker sends them to the server when it starts.

```ts
const worker = new Anway.Worker({ tag: 'shop' });

worker.on('credits.refill', refill, { queue: 'billing', cron: '0 0 * * *' });
```

## More

| Topic | Where |
|---|---|
| All options, middleware, shutdown, autoscale, errors | [packages/client/README.md](packages/client/README.md) |
| Server, configuration, HTTP API, web console | [anway docs](https://github.com/thadeu/anway/tree/main/docs/dev) |
| Website and guides | [anway.clowk.in](https://anway.clowk.in) |

## Versions

The server and all clients share one version number. `@anway/client` 0.8.0 is tested against server 0.8.0.

## Development

```bash
pnpm install
pnpm lint
SERVER_BIN=/path/to/anway pnpm test
SERVER_BIN=/path/to/anway pnpm test:bun
SERVER_BIN=/path/to/anway pnpm test:package
```

The tests start a real server from `SERVER_BIN`. Get one from the [releases](https://github.com/thadeu/anway/releases), or build it with `go build -o bin/server ./cmd/server` in the server repo.

## License

MIT
