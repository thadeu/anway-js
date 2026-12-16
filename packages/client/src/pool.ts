import { setTimeout as sleep } from 'node:timers/promises';

import { Connection } from './connection';
import { ClosedError, ConnectionError, NotUniqueError, ServerError } from './errors';

type Waiter = {
  resolve: (slot: Connection | null) => void;
  reject: (error: Error) => void;
};

/** How the pool keeps its connections alive. All values are milliseconds. */
export interface Recovery {
  /** A connection unused for longer is closed and opened again before use. */
  idleTimeout: number;
  /** How long a call opens new connections after a connection loss, before it rejects. */
  reconnectTimeout: number;
}

/** Commands sent again at once on a new connection, when a reused connection was dead. */
const STALE_RETRIES = 3;
const BACKOFF_BASE = 100;
const BACKOFF_MAX = 2_000;

/** Exponential backoff with jitter: half of the step, plus a random part of the other half. */
function backoff(failures: number): number {
  const step = Math.min(BACKOFF_BASE * 2 ** failures, BACKOFF_MAX);

  return step / 2 + Math.random() * (step / 2);
}

/**
 * Connections open at first use, and the newest idle connection goes first.
 * A command that fails with a ConnectionError goes again on a new connection.
 * A reply of the server, such as ServerError or NotUniqueError, never does.
 */
export class Pool {
  private readonly slots: (Connection | null)[];
  private readonly waiters: Waiter[] = [];
  private isClosed = false;
  private recovered = 0;

  constructor(
    private size: number,
    private readonly open: () => Promise<Connection>,
    private readonly timeout: number,
    private readonly recovery: Recovery
  ) {
    this.slots = new Array<Connection | null>(size).fill(null);
  }

  /** The calls that succeeded on a new connection after a connection loss. */
  get reconnects(): number {
    return this.recovered;
  }

  /** Lets the pool hold size connections at once. A smaller size does nothing. */
  grow(size: number): void {
    if (this.isClosed || size <= this.size) return;

    for (let added = this.size; added < size; added++) {
      const waiter = this.waiters.shift();

      if (waiter) waiter.resolve(null);
      else this.slots.push(null);
    }

    this.size = size;
  }

  /**
   * Runs work on a live connection. retried is true when the command went
   * out before, on a connection that broke, so the server can already have it.
   */
  async use<Result>(work: (connection: Connection, retried: boolean) => Promise<Result>): Promise<Result> {
    let connection = await this.checkout();
    let healthy = false;

    const deadline = Date.now() + this.recovery.reconnectTimeout;

    let attempts = 0;
    let stale = 0;
    let failures = 0;

    try {
      while (true) {
        const reused = this.usable(connection);

        try {
          if (!reused) {
            connection?.destroy();
            connection = null;
            connection = await this.open();
          }

          const result = await work(connection as Connection, attempts > 0);

          healthy = true;

          if (attempts > 0) this.recovered++;

          return result;
        } catch (error) {
          if (!(error instanceof ConnectionError)) {
            healthy = error instanceof ServerError || error instanceof NotUniqueError;

            throw error;
          }

          connection?.destroy();
          connection = null;
          attempts++;

          if (!error.retryable) throw error;

          if (this.isClosed) throw new ClosedError();

          if (reused && stale < STALE_RETRIES) {
            stale++;

            continue;
          }

          const pause = backoff(failures++);

          if (Date.now() + pause > deadline) throw error;

          await sleep(pause);
        }
      }
    } finally {
      this.checkin(connection, healthy);
    }
  }

  close(): void {
    this.isClosed = true;

    for (const connection of this.slots) connection?.destroy();

    this.slots.length = 0;

    for (const waiter of this.waiters.splice(0)) waiter.reject(new ClosedError());
  }

  /** An open connection that was used within the idle limit. */
  private usable(connection: Connection | null): connection is Connection {
    return connection !== null && !connection.closed && connection.idle < this.recovery.idleTimeout;
  }

  private checkout(): Promise<Connection | null> {
    if (this.isClosed) return Promise.reject(new ClosedError());

    if (this.slots.length > 0) {
      const connected = this.slots.findLastIndex(slot => slot !== null);
      const index = connected === -1 ? this.slots.length - 1 : connected;
      const [slot] = this.slots.splice(index, 1);

      return Promise.resolve(slot ?? null);
    }

    return new Promise((resolve, reject) => {
      const waiter: Waiter = {
        resolve: slot => {
          clearTimeout(timer);
          resolve(slot);
        },
        reject: error => {
          clearTimeout(timer);
          reject(error);
        },
      };

      const timer = setTimeout(() => {
        this.waiters.splice(this.waiters.indexOf(waiter), 1);
        reject(new ConnectionError('no free connection'));
      }, this.timeout);

      this.waiters.push(waiter);
    });
  }

  private checkin(connection: Connection | null, healthy: boolean): void {
    if (!healthy) connection?.destroy();

    const slot = healthy ? connection : null;

    if (this.isClosed) {
      slot?.destroy();

      return;
    }

    const waiter = this.waiters.shift();

    if (waiter) waiter.resolve(slot);
    else this.slots.push(slot);
  }
}
