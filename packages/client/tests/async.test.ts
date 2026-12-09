import { afterEach, describe, expect, it } from 'vitest';

import { ClosedError, ConnectionError, Job } from '../src/index';
import { Pusher, type Sender } from '../src/pusher';
import { cleanup, openClient, startServer } from './support/server';

afterEach(cleanup);

/** Stands in for a client: it keeps each PUSHB and PUSH, and can hold the answers or fail. */
class Scripted implements Sender {
  bulks: string[][] = [];
  pushes: string[] = [];
  errors: Error[] = [];
  failures: Record<string, string> = {};
  private gate: Promise<void> | null = null;
  private open: () => void = () => {};

  hold(): void {
    this.gate = new Promise(resolve => (this.open = resolve));
  }

  release(): void {
    this.open();
    this.gate = null;
  }

  async pushBulk(jobs: Job[]): Promise<Record<string, string>> {
    if (this.gate) await this.gate;

    const error = this.errors.shift();

    if (error) throw error;

    this.bulks.push(jobs.map(job => job.jid));

    return this.failures;
  }

  async push(job: Job): Promise<string> {
    if (this.gate) await this.gate;

    this.pushes.push(job.jid);

    return job.jid;
  }
}

describe('async push', () => {
  it('A01 resolves before the server has the job, and the job arrives after linger', async () => {
    const client = openClient((await startServer()).url);
    const job = new Job('x', [1]);

    expect(await client.pushAsync(job)).toBe(job.jid);
    expect(await client.flush(2_000)).toBe(true);
    expect((await client.queueSizes()).default).toBe(1);
  });

  it('A02 sends 250 jobs in 3 PUSHB, in the order of the calls', async () => {
    const to = new Scripted();
    const pusher = new Pusher(to, { batch: 100, linger: 500 });
    const jobs = Array.from({ length: 250 }, (_, n) => new Job('x', [n]));

    for (const job of jobs) await pusher.push(job);

    expect(await pusher.flush(5_000)).toBe(true);
    expect(to.bulks.map(bulk => bulk.length)).toEqual([100, 100, 50]);
    expect(to.bulks.flat()).toEqual(jobs.map(job => job.jid));
  });

  it('A02 puts 250 jobs on a real server', async () => {
    const client = openClient((await startServer()).url);

    for (let n = 0; n < 250; n++) await client.pushAsync(new Job('x', [n]));

    expect(await client.flush(5_000)).toBe(true);
    expect((await client.queueSizes()).default).toBe(250);
  });

  it('A03 waits for its own PUSH when maxPending jobs wait, and drops no job', async () => {
    const to = new Scripted();
    const pusher = new Pusher(to, { maxPending: 2, linger: 0 });

    to.hold();

    await pusher.push(new Job('x', [0]));
    await pusher.push(new Job('x', [1]));

    const third = new Job('x', [2]);
    let returned = false;
    const pushing = pusher.push(third).then(jid => ((returned = true), jid));

    await new Promise(resolve => setTimeout(resolve, 100));

    expect(returned).toBe(false);

    to.release();

    expect(await pushing).toBe(third.jid);
    expect(await pusher.flush(2_000)).toBe(true);
    expect(to.pushes).toEqual([third.jid]);
    expect(to.bulks.flat()).toHaveLength(2);
  });

  it('A04 sends a failed PUSHB again, and the jobs arrive once', async () => {
    const to = new Scripted();
    const pusher = new Pusher(to, { linger: 0 });
    const job = new Job('x');

    to.errors = [new ConnectionError('reset')];

    await pusher.push(job);

    expect(await pusher.flush(2_000)).toBe(true);
    expect(to.bulks).toEqual([[job.jid]]);
  });

  it('A04 gives the jobs to onError when the retries end', async () => {
    const to = new Scripted();
    const reported: Array<[string[], string]> = [];
    const pusher = new Pusher(to, {
      linger: 0,
      retries: 2,
      onError: (jobs, reason) => reported.push([jobs.map(job => job.jid), reason]),
    });
    const job = new Job('x');

    to.errors = [new ConnectionError('down'), new ConnectionError('down'), new ConnectionError('down')];

    await pusher.push(job);

    expect(await pusher.flush(3_000)).toBe(true);
    expect(to.bulks).toEqual([]);
    expect(reported).toEqual([[[job.jid], 'down']]);
  });

  it('A05 gives a refused job to onError, and the others go in', async () => {
    const server = await startServer();
    const client = openClient(server.url);
    const existing = new Job('x');
    const reported: string[] = [];

    await client.push(existing);

    const refusing = openClient(server.url, { async: { onError: jobs => reported.push(...jobs.map(job => job.jid)) } });

    await refusing.pushAsync(new Job('x', [1]));
    await refusing.pushAsync(existing);
    await refusing.pushAsync(new Job('x', [2]));

    expect(await refusing.flush(2_000)).toBe(true);
    expect(reported).toEqual([existing.jid]);
    expect((await client.queueSizes()).default).toBe(3);
  });

  it('A06 sends the waiting jobs at close, and a push after close rejects with ClosedError', async () => {
    const server = await startServer();
    const client = openClient(server.url);
    const pushing = openClient(server.url, { async: { linger: 10_000 } });

    for (let n = 0; n < 5; n++) await pushing.pushAsync(new Job('x', [n]));

    await pushing.close();

    expect((await client.queueSizes()).default).toBe(5);
    await expect(pushing.pushAsync(new Job('x'))).rejects.toBeInstanceOf(ClosedError);
  });

  it('refuses a batch larger than PUSHB takes', () => {
    expect(() => new Pusher(new Scripted(), { batch: 1_001 })).toThrow(RangeError);
  });
});
