import * as codes from 'kafka-platform/protocol/error-codes';

export class RedpandaError extends Error {
  override readonly name = 'RedpandaError';
  constructor(
    readonly code: number,
    message: string,
  ) {
    super(message);
  }
}

export function fail(code: number, message: string): never {
  throw new RedpandaError(code, message);
}

export function errorCode(error: unknown) {
  if (error instanceof RedpandaError) return error.code;
  throw error;
}

export function leadershipLost() {
  return new RedpandaError(codes.notLeaderOrFollower, 'Partition leadership changed');
}
