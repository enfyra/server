import type { Request, Response } from 'express';
import type { DynamicCodeBlock } from './dynamic-script-execution.types';
import type { UploadedFileInfo } from './file-management.types';
import type { UploadedFileFields } from './multipart-upload.types';
import type { CryptoHelper } from '../helpers/crypto.helper';
import type { FetchHelper } from '../helpers/fetch.helper';
import type { SharedHelperRunner } from './shared-helper.types';
import type { DynamicDeliveryRecorder } from './dynamic-delivery.types';
import type {
  DynamicPatCreateInput,
  DynamicPatCreateResult,
  DynamicPatVerificationResult,
} from './dynamic-pat.types';

export interface RateLimitResult {
  allowed: boolean;
  remaining: number;
  resetAt: number;
  retryAfter: number;
  limit: number;
  window: number;
}

export interface RateLimitOptions {
  maxRequests: number;
  perSeconds: number;
}

export interface RateLimitHelper {
  check: (key: string, options: RateLimitOptions) => Promise<RateLimitResult>;
  byIp: (options: RateLimitOptions) => Promise<RateLimitResult>;
  byUser: (options: RateLimitOptions) => Promise<RateLimitResult>;
  byRoute: (options: RateLimitOptions) => Promise<RateLimitResult>;
  byIpGlobal: (options: RateLimitOptions) => Promise<RateLimitResult>;
  byUserGlobal: (options: RateLimitOptions) => Promise<RateLimitResult>;
  reset: (key: string) => Promise<void>;
  status: (key: string, options: RateLimitOptions) => Promise<RateLimitResult>;
}

export interface DynamicTransaction {
  run: <T>(callback: () => Promise<T>) => Promise<T>;
}

export type EnvSnapshot = Record<string, string | undefined>;

export type DynamicRequestContext = Partial<Pick<
  Request,
  'method' | 'url' | 'query' | 'params' | 'hostname' | 'protocol' | 'path' | 'originalUrl'
>> & {
  headers?: Request['headers'] | { get(name: string): string | null };
  ip?: string | null;
  rawBody?: string;
  user?: unknown;
};

export type StreamChunkKind = 'chunk' | 'end' | 'error';

export interface StreamTransformControl {
  stop(): void;
}

export type StreamBytesInput =
  | string
  | Uint8Array
  | ArrayBuffer
  | ArrayBufferView;

export interface DynamicResponseStreamOptions {
  statusCode?: number;
  mimetype?: string;
  filename?: string;
  headers?: Record<
    string,
    string | number | readonly string[] | undefined | null
  >;
  preamble?: StreamBytesInput;
  timeoutMs?: number;
  idleTimeoutMs?: number;
  observer?: (
    text: string,
    kind: StreamChunkKind,
  ) => void | Promise<void>;
  transform?: (
    text: string,
    kind: StreamChunkKind,
    control?: StreamTransformControl,
  ) => string | null | undefined | Promise<string | null | undefined>;
  onSourceError?: (
    error: unknown,
  ) => StreamBytesInput | null | undefined | Promise<StreamBytesInput | null | undefined>;
}

export interface DynamicStreamConsumeOptions {
  timeoutMs?: number;
  idleTimeoutMs?: number;
  maxBytes?: number;
}

export interface DynamicStreamPreflightOptions {
  timeoutMs?: number;
  idleTimeoutMs?: number;
  maxFirstChunkBytes?: number;
}

export interface DynamicStreamTapOptions extends DynamicStreamConsumeOptions {
  onChunk?: (
    bytes: Uint8Array,
    totalBytes: number,
  ) => void | Promise<void>;
}

export type DynamicReadable = AsyncIterable<
  string | Uint8Array | ArrayBuffer | ArrayBufferView
>;

export interface DynamicPreflightStreamResult {
  stream: DynamicReadable;
  firstChunk: Uint8Array;
  cancel: () => Promise<void>;
}

export interface DynamicStreams {
  preflight: (
    stream: DynamicReadable,
    options?: DynamicStreamPreflightOptions,
  ) => Promise<DynamicPreflightStreamResult>;
  readBytes: (
    stream: DynamicReadable,
    options?: DynamicStreamConsumeOptions,
  ) => Promise<Uint8Array>;
  readText: (
    stream: DynamicReadable,
    options?: DynamicStreamConsumeOptions,
  ) => Promise<string>;
  guard: (
    stream: DynamicReadable,
    options?: DynamicStreamConsumeOptions,
  ) => DynamicReadable;
  tap: (
    stream: DynamicReadable,
    options?: DynamicStreamTapOptions,
  ) => DynamicReadable;
  cancel: (stream: DynamicReadable) => Promise<void>;
}

export type DynamicNonStreamResponseOptions = Omit<
  DynamicResponseStreamOptions,
  'mimetype' | 'filename' | 'preamble' | 'observer' | 'transform' | 'onSourceError' | 'timeoutMs' | 'idleTimeoutMs'
>;

export interface DynamicThrow {
  http: (statusCode: number, message?: string) => never;
  json: (
    body: Record<string, unknown> & {
      success?: never;
      statusCode?: never;
      error?: Record<string, unknown> & {
        statusCode?: never;
      };
    },
    options?: DynamicNonStreamResponseOptions,
  ) => never;
}

export interface DynamicResponse {
  stream?: (
    stream: NodeJS.ReadableStream | ReadableStream | DynamicReadable,
    options?: DynamicResponseStreamOptions,
  ) => Promise<void>;
  json?: (
    value: unknown,
    options?: DynamicNonStreamResponseOptions,
  ) => Promise<void>;
  bytes?: (
    value: StreamBytesInput,
    options?: Omit<
      DynamicResponseStreamOptions,
      'preamble' | 'observer' | 'transform' | 'onSourceError' | 'timeoutMs' | 'idleTimeoutMs'
    >,
  ) => Promise<void>;
}

export interface TDynamicContext {
  $body?: any;
  $data?: any;
  $throw?: DynamicThrow;
  $error?: any;
  $statusCode?: number;
  $logs?: (...args: any[]) => void;
  $helpers: {
    $delivery?: DynamicDeliveryRecorder;
    run?: SharedHelperRunner['run'];
    $jwt?: (payload: string | Buffer | object, exp: string) => string;
    jwt?: (payload: string | Buffer | object, exp: string) => string;
    $bcrypt?: {
      hash?: (plain: string) => Promise<string>;
      compare?: (p: string, h: string) => Promise<boolean>;
    };
    autoSlug?: (text: string) => string;
    $rateLimit?: RateLimitHelper;
    $fetch?: FetchHelper;
    $sleep?: (ms: number) => Promise<void>;
    $crypto?: CryptoHelper;
    $pat?: {
      create?: (input: DynamicPatCreateInput) => Promise<DynamicPatCreateResult>;
      verify?: (token: string) => Promise<DynamicPatVerificationResult>;
    };
  };
  $storage?: {
    $upload?: (options: {
      file?: UploadedFileInfo;
      originalname?: string;
      filename?: string;
      mimetype?: string;
      buffer?: Buffer;
      size?: number;
      encoding?: string;
      folder?: number | { id: number };
      storageConfig?: number;
      title?: string;
      description?: string;
    }) => Promise<any>;
    $update?: (
      fileId: string | number,
      options: {
        file?: UploadedFileInfo;
        buffer?: Buffer;
        originalname?: string;
        filename?: string;
        mimetype?: string;
        size?: number;
        folder?: number | { id: number };
        storageConfig?: number;
        title?: string;
        description?: string;
      },
    ) => Promise<any>;
    $delete?: (fileId: string | number) => Promise<any>;
    $registerFile?: (options: {
      filename?: string;
      originalname?: string;
      mimetype: string;
      location: string;
      size?: number;
      filesize?: number;
      type?: string;
      folder?: number | string | { id: number | string };
      storageConfig: number | string | { id: number | string };
      title?: string;
      description?: string;
      verifyExists?: boolean;
    }) => Promise<any>;
  };
  $cache: {
    acquire?: (key: string, value: any, ttlMs: number) => Promise<boolean>;
    release?: (key: string, value: any) => Promise<boolean>;
    get?: (key: string) => Promise<any>;
    set?: (key: string, value: any, ttlMs: number) => Promise<void>;
    exists?: (key: string, value: any) => Promise<boolean>;
    deleteKey?: (key: string) => Promise<void>;
    setNoExpire?: (key: string, value: any) => Promise<void>;
  };
  $transaction: DynamicTransaction;
  $streams: DynamicStreams;
  $params?: any;
  $query?: any;
  $args?: unknown;
  $env?: EnvSnapshot;
  $user?: any;
  $authSource?: 'pat' | 'jwt' | undefined;
  $codeAudit?: {
    action?: 'revert';
    restoredFrom?: string | null;
  };
  $repos: Record<string, any>;
  $req?: DynamicRequestContext;
  $res?: DynamicResponse;
  $share: {
    $logs: any[];
  };
  $api?: {
    request?: {
      method?: string;
      url?: string;
      timestamp?: string;
      correlationId?: string;
      executionId?: string;
      deliveryDiagnostics?: boolean;
      userAgent?: string;
      ip?: string;
    };
    response?: {
      statusCode?: number;
      responseTime?: number;
      timestamp?: string;
    };
    error?: {
      message?: string;
      stack?: string;
      name?: string;
      timestamp?: string;
      statusCode?: number;
      details?: any;
    };
  };
  $uploadedFile?: UploadedFileInfo;
  $uploadFile?: UploadedFileFields;
  $debug?: any;
  $socket?: {
    join?: (room: string) => void;
    leave?: (room: string) => void;
    reply?: (event: string, data: any) => void;
    emitToUser?: (userId: any, event: string, data: any) => void;
    emitToRoom?: (path: string, room: string, event: string, data: any) => void;
    emitToCurrentRoom?: (room: string, event: string, data: any) => void;
    broadcastToRoom?: (room: string, event: string, data: any) => void;
    emitToGateway?: (path: string, event: string, data: any) => void;
    broadcast?: (event: string, data: any) => void;
    roomSize?: (room: string) => Promise<number>;
    disconnect?: () => void;
  };
  $flow?: Record<string, any>;
  $trigger?: (
    flowIdOrName: string | number,
    payload?: any,
  ) => Promise<{ jobId: string; flowId: number | string }>;
}

export type CanonicalCrudOperation = 'find' | 'create' | 'update' | 'delete';
export type CanonicalPostHookMode = 'none' | 'default_response';

export interface RequestWithRouteData extends Request {
  rawBody?: string;
  routeData?: {
    path?: string;
    context: TDynamicContext;
    params: any;
    handler: string;
    canonicalCrudOp?: CanonicalCrudOperation | null;
    canonicalPostHookMode?: CanonicalPostHookMode | null;
    routeMethodConfig?: any;
    handlerRecord?: any;
    routePermissions?: any[];
    preHooks: any[];
    postHooks: any[];
    __preHooksExecuted?: boolean;
    __postHooksExecuted?: boolean;
    __codeBlocks?: DynamicCodeBlock[];
    isPublic: boolean;
    mainTable?: any;
    route?: any;
    res?: Response;
  };
  user?: any;
  file?: any; // Multer file object
}
