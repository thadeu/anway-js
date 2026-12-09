import { ClosedError, ServerError } from './errors';
import type { Job } from './job';

/** The options of pushAsync. See "Async push" in docs/dev/clients.md of the server. */
export interface AsyncOptions {
  /** The most jobs of one PUSHB. Default 100, at most 1,000. */
  batch?: number;
  /** Milliseconds that the pusher waits for more jobs after the first one. Default 5. */
  linger?: number;
  /** The most jobs that wait. Past it, pushAsync sends the job with push and waits. Default 10,000. */
  maxPending?: number;
  /** How many times a failed PUSHB is sent again, after 100, 200, 400 ms. Default 3. */
  retries?: number;
  /** Milliseconds that close waits for the jobs. Default 5,000. */
  closeTimeout?: number;
  /** Gets the jobs that the server refused, and the jobs of a PUSHB whose retries ended. The default logs each job. */
  onError?: (jobs: Job[], reason: string) => void;
}

/** What the pusher needs from a client. */
export interface Sender {
  push(job: Job): Promise<string>;
  pushBulk(jobs: Job[]): Promise<Record<string, string>>;
}

const RETRY_BACKOFF = 100;

/** The reason of the server for a jid that it already has. */
const DUPLICATE = 'already exists';

const sleep = (ms: number) => new Promise(resolve => setTimeout(resolve, ms));

/** Sends the jobs of pushAsync with PUSHB, one batch at a time. */
export class Pusher {
  private readonly options: Required<Omit<AsyncOptions, 'onError'>> & Pick<AsyncOptions, 'onError'>;
  private readonly waiting: Job[] = [];
  private pending = 0;
  private timer: ReturnType<typeof setTimeout> | null = null;
  private sending: Promise<void> | null = null;
  private drained: Array<() => void> = [];
  private closed = false;

  constructor(
    private readonly to: Sender,
    options: AsyncOptions = {}
  ) {
    const batch = options.batch ?? 100;

    if (!Number.isInteger(batch) || batch < 1 || batch > 1_000) {
      throw new RangeError(`batch must be 1 to 1000, not ${batch}`);
    }

    this.options = {
      batch,
      linger: options.linger ?? 5,
      maxPending: options.maxPending ?? 10_000,
      retries: options.retries ?? 3,
      closeTimeout: options.closeTimeout ?? 5_000,
      onError: options.onError,
    };
  }

  /** Puts the job in the pusher and returns its jid. */
  async push(job: Job): Promise<string> {
    if (this.closed) throw new ClosedError();

    if (this.pending >= this.options.maxPending) return this.to.push(job);

    this.pending++;
    this.waiting.push(job);

    this.schedule();

    return job.jid;
  }

  /** Resolves true when the server has all jobs, or false when the timeout ends first. */
  flush(timeout = this.options.closeTimeout): Promise<boolean> {
    if (this.pending === 0) return Promise.resolve(true);

    this.sendNow();

    return new Promise(resolve => {
      const timer = setTimeout(() => resolve(false), timeout);

      this.drained.push(() => {
        clearTimeout(timer);
        resolve(true);
      });
    });
  }

  /** Sends the jobs that wait, then refuses new ones. Resolves false when jobs still wait at the timeout. */
  async close(timeout = this.options.closeTimeout): Promise<boolean> {
    this.closed = true;

    return this.flush(timeout);
  }

  private schedule(): void {
    if (this.sending) return;

    if (this.waiting.length >= this.options.batch) {
      this.sendNow();

      return;
    }

    this.timer ??= setTimeout(() => this.sendNow(), this.options.linger);
  }

  private sendNow(): void {
    if (this.timer) clearTimeout(this.timer);

    this.timer = null;

    if (this.sending || this.waiting.length === 0) return;

    const batch = this.waiting.splice(0, this.options.batch);

    this.sending = this.send(batch).finally(() => {
      this.sending = null;
      this.sent(batch.length);

      if (this.waiting.length > 0) this.schedule();
    });
  }

  private async send(batch: Job[]): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      try {
        const failures = await this.to.pushBulk(batch);

        this.refused(batch, failures, attempt > 0);

        return;
      } catch (error) {
        const reason = error instanceof Error ? error.message : String(error);

        if (error instanceof ServerError || attempt >= this.options.retries) {
          this.report(batch, reason);

          return;
        }

        await sleep(RETRY_BACKOFF * 2 ** attempt);
      }
    }
  }

  /** After a retry, a jid that the server already has is a job of the first send, so it is not an error. */
  private refused(batch: Job[], failures: Record<string, string>, retried: boolean): void {
    for (const [jid, reason] of Object.entries(failures)) {
      if (retried && reason.includes(DUPLICATE)) continue;

      this.report(
        batch.filter(job => job.jid === jid),
        reason
      );
    }
  }

  private report(jobs: Job[], reason: string): void {
    if (jobs.length === 0) return;

    try {
      if (this.options.onError) {
        this.options.onError(jobs, reason);

        return;
      }

      for (const job of jobs) console.error(`[anway] async push failed: ${reason} job=${JSON.stringify(job)}`);
    } catch (error) {
      console.error('[anway] async push onError failed', error);
    }
  }

  private sent(count: number): void {
    this.pending = Math.max(this.pending - count, 0);

    if (this.pending > 0) return;

    const waiters = this.drained;

    this.drained = [];

    for (const resolve of waiters) resolve();
  }
}
