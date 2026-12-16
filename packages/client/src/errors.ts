export class AnwayError extends Error {
  constructor(message: string) {
    super(message);

    this.name = new.target.name;
  }
}

export class NotUniqueError extends AnwayError {
  constructor() {
    super('job not unique');
  }
}

export class ClosedError extends AnwayError {
  constructor() {
    super('client is closed');
  }
}

/**
 * The socket broke, or no reply came in time. retryable is false when a new
 * connection fails the same way at once, such as a certificate that the
 * client does not trust.
 */
export class ConnectionError extends AnwayError {
  constructor(
    message: string,
    readonly retryable = true
  ) {
    super(message);
  }
}

export class UnknownJobError extends AnwayError {}

export class ServerError extends AnwayError {
  readonly code: string;

  constructor(code: string, message: string) {
    super(`${code} ${message}`);

    this.code = code;
  }
}
