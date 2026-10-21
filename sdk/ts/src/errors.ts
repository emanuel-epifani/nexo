import { Cursor, decodeErrorDetail as decodeErrorDetailWire, NexoErrorCode } from './wire/wire_codec';

/**
 * Stable SDK error codes — kept identical to the former wire protocol values
 * so `error.code` checks keep working. NO_SESSION is new: session-scoped RPCs
 * fail with it when the Session stream is not open.
 */
export enum ErrorCode {
  INTERNAL = 0x00,
  INVALID_ARGUMENT = 0x01,
  RESOURCE_NOT_FOUND = 0x02,
  RESOURCE_CONFIG_CONFLICT = 0x03,
  NOT_AUTHORIZED = 0x04,
  FENCED = 0x05,
  NOT_MEMBER = 0x06,
  SLOW_CONSUMER = 0x07,
  STORAGE_ERROR = 0x08,
  PROTOCOL_ERROR = 0x09,
  NO_SESSION = 0x0a,
}

export function nexoCodeToErrorCode(code: NexoErrorCode): ErrorCode {
  switch (code) {
    case NexoErrorCode.INTERNAL: return ErrorCode.INTERNAL;
    case NexoErrorCode.INVALID_ARGUMENT: return ErrorCode.INVALID_ARGUMENT;
    case NexoErrorCode.RESOURCE_NOT_FOUND: return ErrorCode.RESOURCE_NOT_FOUND;
    case NexoErrorCode.RESOURCE_CONFIG_CONFLICT: return ErrorCode.RESOURCE_CONFIG_CONFLICT;
    case NexoErrorCode.NOT_AUTHORIZED: return ErrorCode.NOT_AUTHORIZED;
    case NexoErrorCode.FENCED: return ErrorCode.FENCED;
    case NexoErrorCode.NOT_MEMBER: return ErrorCode.NOT_MEMBER;
    case NexoErrorCode.SLOW_CONSUMER: return ErrorCode.SLOW_CONSUMER;
    case NexoErrorCode.STORAGE_ERROR: return ErrorCode.STORAGE_ERROR;
    case NexoErrorCode.NO_SESSION: return ErrorCode.NO_SESSION;
    default: return ErrorCode.PROTOCOL_ERROR;
  }
}

export interface ConfigurationDifference {
  path: string;
  requested: unknown;
  actual: unknown;
}

export interface ResourceConfigurationConflictDetails {
  resourceKind: 'queue' | 'stream';
  resourceName: string;
  requested: Record<string, unknown>;
  actual: Record<string, unknown>;
  differences: ConfigurationDifference[];
}

export class NexoError<TDetails = unknown> extends Error {
  constructor(
    message: string,
    public readonly code?: ErrorCode | number,
    public readonly details?: TDetails,
  ) {
    super(message);
    this.name = 'NexoError';
  }
}

export class InternalError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.INTERNAL, details);
    this.name = 'InternalError';
  }
}

export class InvalidArgumentError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.INVALID_ARGUMENT, details);
    this.name = 'InvalidArgumentError';
  }
}

export class ResourceNotFoundError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.RESOURCE_NOT_FOUND, details);
    this.name = 'ResourceNotFoundError';
  }
}

export class ResourceConfigurationConflictError extends NexoError<ResourceConfigurationConflictDetails> {
  constructor(message: string, details?: ResourceConfigurationConflictDetails) {
    super(message, ErrorCode.RESOURCE_CONFIG_CONFLICT, details);
    this.name = 'ResourceConfigurationConflictError';
  }
}

export class NotAuthorizedError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.NOT_AUTHORIZED, details);
    this.name = 'NotAuthorizedError';
  }
}

export class FencedError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.FENCED, details);
    this.name = 'FencedError';
  }
}

export class NotMemberError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.NOT_MEMBER, details);
    this.name = 'NotMemberError';
  }
}

export class SlowConsumerError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.SLOW_CONSUMER, details);
    this.name = 'SlowConsumerError';
  }
}

export class StorageError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.STORAGE_ERROR, details);
    this.name = 'StorageError';
  }
}

export class ProtocolError extends NexoError {
  constructor(message: string, details?: unknown) {
    super(message, ErrorCode.PROTOCOL_ERROR, details);
    this.name = 'ProtocolError';
  }
}

export function errorFromCode(code: number, message: string, details?: unknown): NexoError {
  switch (code) {
    case ErrorCode.INTERNAL:
      return new InternalError(message, details);
    case ErrorCode.INVALID_ARGUMENT:
      return new InvalidArgumentError(message, details);
    case ErrorCode.RESOURCE_NOT_FOUND:
      return new ResourceNotFoundError(message, details);
    case ErrorCode.RESOURCE_CONFIG_CONFLICT:
      return new ResourceConfigurationConflictError(message, details as ResourceConfigurationConflictDetails | undefined);
    case ErrorCode.NOT_AUTHORIZED:
      return new NotAuthorizedError(message, details);
    case ErrorCode.FENCED:
      return new FencedError(message, details);
    case ErrorCode.NOT_MEMBER:
      return new NotMemberError(message, details);
    case ErrorCode.SLOW_CONSUMER:
      return new SlowConsumerError(message, details);
    case ErrorCode.STORAGE_ERROR:
      return new StorageError(message, details);
    case ErrorCode.PROTOCOL_ERROR:
      return new ProtocolError(message, details);
    default:
      return new NexoError(message, code, details);
  }
}

/**
 * Translate a failed RPC's ErrorDetail into the SDK's public error
 * hierarchy: the code selects the error class, `message` the text, and
 * `details` (JSON) carries error-specific context.
 */
export function decodeErrorDetail(c: Cursor): Error {
  const detail = decodeErrorDetailWire(c);
  const details = detail.details.length > 0
    ? JSON.parse(Buffer.from(detail.details).toString('utf8'))
    : undefined;
  return errorFromCode(nexoCodeToErrorCode(detail.code), detail.message, details);
}

export class ConnectionClosedError extends NexoError {
  constructor() {
    super('Connection closed');
    this.name = 'ConnectionClosedError';
  }
}

export class RequestTimeoutError extends NexoError {
  constructor(timeoutMs: number) {
    super(`Request timeout after ${timeoutMs}ms`);
    this.name = 'RequestTimeoutError';
  }
}

export class RequestCancelledError extends NexoError {
  constructor() {
    super('Request cancelled');
    this.name = 'RequestCancelledError';
  }
}

export class NotConnectedError extends NexoError {
  constructor() {
    super('Client not connected');
    this.name = 'NotConnectedError';
  }
}
