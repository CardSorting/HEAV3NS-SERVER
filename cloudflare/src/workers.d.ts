// [LAYER: INFRASTRUCTURE]
// Ambient Cloudflare Workers, D1, R2, KV, Queues, Durable Objects & Containers types.

interface D1PreparedStatement {
  bind(...values: unknown[]): D1PreparedStatement;
  first<T = Record<string, unknown>>(colName?: string): Promise<T | null>;
  all<T = Record<string, unknown>>(): Promise<{ results: T[] }>;
  run(): Promise<{ success: boolean; meta?: Record<string, unknown> }>;
}

interface D1Database {
  prepare(query: string): D1PreparedStatement;
  batch<T = unknown>(statements: D1PreparedStatement[]): Promise<T[]>;
}

interface R2Object {
  key: string;
  etag: string;
  size: number;
  httpMetadata?: { contentType?: string; cacheControl?: string };
  customMetadata?: Record<string, string>;
}

interface R2ObjectBody extends R2Object {
  arrayBuffer(): Promise<ArrayBuffer>;
  text(): Promise<string>;
  body: ReadableStream<Uint8Array>;
}

interface R2Bucket {
  head(key: string): Promise<R2Object | null>;
  get(
    key: string,
    options?: { range?: { offset?: number; length?: number; suffix?: number } }
  ): Promise<R2ObjectBody | null>;
  put(
    key: string,
    value: ReadableStream<Uint8Array> | ArrayBuffer | ArrayBufferView | string,
    options?: {
      httpMetadata?: { contentType?: string; cacheControl?: string };
      customMetadata?: Record<string, string>;
    }
  ): Promise<unknown>;
  delete(keys: string | string[]): Promise<void>;
}

interface KVNamespace {
  get(key: string, type?: "text" | "json"): Promise<unknown>;
  put(key: string, value: string, options?: { expirationTtl?: number }): Promise<void>;
  delete(key: string): Promise<void>;
}

interface Queue<Body = unknown> {
  send(message: Body): Promise<void>;
  sendBatch(messages: Array<{ body: Body }>): Promise<void>;
}

interface MessageBatch<Body = unknown> {
  messages: Array<{
    id: string;
    body: Body;
    attempts: number;
    ack(): void;
    retry(): void;
  }>;
}

interface SqlStorageCursor<T = Record<string, unknown>> {
  toArray(): T[];
  one(): T;
}

interface SqlStorage {
  exec<T = Record<string, unknown>>(query: string, ...bindings: unknown[]): SqlStorageCursor<T>;
}

interface DurableObjectStorage {
  sql: SqlStorage;
  get<T = unknown>(key: string): Promise<T | undefined>;
  put<T = unknown>(key: string, value: T): Promise<void>;
  delete(key: string): Promise<boolean>;
  deleteAll(): Promise<void>;
  list<T = unknown>(): Promise<Map<string, T>>;
  setAlarm(scheduledTime: number | Date): Promise<void>;
  deleteAlarm(): Promise<void>;
  transactionSync?<T>(fn: () => T): T;
}

interface ContainerTcpPort {
  fetch(request: Request | string, init?: RequestInit): Promise<Response>;
}

interface DurableObjectContainer {
  running: boolean;
  start(options?: { enableInternet?: boolean; env?: Record<string, string> }): void | Promise<void>;
  setInactivityTimeout?(durationMs: number | bigint): Promise<void>;
  getTcpPort(port: number): ContainerTcpPort;
}

interface DurableObjectState {
  storage: DurableObjectStorage;
  container?: DurableObjectContainer;
  waitUntil(promise: Promise<unknown>): void;
  blockConcurrencyWhile?<T>(fn: () => Promise<T>): Promise<T>;
  acceptWebSocket(ws: WebSocket, tags?: string[]): void;
  getWebSockets(tag?: string): WebSocket[];
}

interface DurableObjectStub {
  fetch(input: RequestInfo | URL, init?: RequestInit): Promise<Response>;
}

interface DurableObjectNamespace {
  idFromName(name: string): unknown;
  get(id: unknown): DurableObjectStub;
}

interface ExecutionContext {
  waitUntil(promise: Promise<unknown>): void;
}

interface ScheduledController {
  cron: string;
  scheduledTime: number;
}

declare class WebSocketPair {
  0: WebSocket;
  1: WebSocket;
}
