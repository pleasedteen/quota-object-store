import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { Readable } from 'node:stream';
import { Store } from './store.js';
import { HttpError } from './errors.js';
import type { QuotaSnapshot } from './quota.js';

interface JsonBody {
  name?: unknown;
  declaredLength?: unknown;
  offset?: unknown;
  sha256?: unknown;
  version?: unknown;
}

function sendJson(res: ServerResponse, status: number, payload: unknown): void {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

function sendError(res: ServerResponse, err: unknown): void {
  if (err instanceof HttpError) {
    sendJson(res, err.status, { error: err.message, status: err.status });
    return;
  }
  const message = err instanceof Error ? err.message : String(err);
  sendJson(res, 500, { error: `内部错误：${message}`, status: 500 });
}

async function readJsonBody(req: IncomingMessage): Promise<JsonBody> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += (chunk as Buffer).length;
    if (size > 1024 * 1024) {
      throw new HttpError(413, '请求体过大（JSON 接口上限 1MB）');
    }
    chunks.push(chunk as Buffer);
  }
  if (chunks.length === 0) return {};
  try {
    return JSON.parse(Buffer.concat(chunks).toString('utf8')) as JsonBody;
  } catch {
    throw new HttpError(400, '请求体不是合法 JSON');
  }
}

function requireString(value: unknown, field: string): string {
  if (typeof value !== 'string' || value.length === 0) {
    throw new HttpError(400, `字段 ${field} 必须是非空字符串`);
  }
  return value;
}

function requireNonNegInt(value: unknown, field: string): number {
  if (typeof value === 'string') {
    if (!/^\d+$/.test(value)) throw new HttpError(400, `字段 ${field} 必须是非负整数`);
    const n = Number(value);
    if (!Number.isSafeInteger(n)) throw new HttpError(400, `字段 ${field} 超出安全整数范围`);
    return n;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new HttpError(400, `字段 ${field} 必须是非负整数`);
  }
  return value;
}

function parseUploadId(value: string | undefined): string {
  if (!value || !/^u_[A-Za-z0-9_]+$/.test(value)) throw new HttpError(400, 'uploadId 非法');
  return value;
}

/**
 * 从原始请求路径中提取对象名。
 *
 * 不能用 `new URL(...).pathname`：标准 URL 解析会把 `/objects/.`、
 * `/objects/%2E` 归一化为 `/objects/`，把 `/objects/..`、`/objects/%2E%2E`
 * 归一化为 `/`，点段名字会丢失。这里在原始 `req.url`（去掉查询串）上匹配前缀：
 * ```
 * /objects/<encoded> -> 原名
 * /objects/.        -> "."
 * /objects/..       -> ".."
 * /objects/ 或 /objects -> "."   （标准客户端归一化 `/objects/.` 后的形态）
 * /                 -> ".."  （标准客户端归一化 `/objects/..` 后的形态）
 * ```
 * 非 URL 编码的字母数字名（如 `constructor`）与百分号编码（如长中文名）都经
 * 一次 `decodeURIComponent` 还原为原名。
 */
function extractObjectName(rawPath: string, prefix: string): string | null {
  if (rawPath === '/') return '..';
  if (rawPath === prefix) return '.';
  if (rawPath === `${prefix}/`) return '.';
  if (rawPath.startsWith(`${prefix}/`)) {
    try {
      return decodeURIComponent(rawPath.slice(prefix.length + 1));
    } catch {
      throw new HttpError(400, '对象名不是合法的 URL 编码');
    }
  }
  return null;
}

function rawPathOf(req: IncomingMessage): string {
  const raw = req.url ?? '/';
  const q = raw.indexOf('?');
  return q < 0 ? raw : raw.slice(0, q);
}

export interface HttpServerHandle {
  server: Server;
  close: () => Promise<void>;
}

export function createHttpServer(store: Store): HttpServerHandle {
  const server = createServer((req, res) => {
    handle(req, res).catch((err) => {
      if (!res.headersSent) {
        sendError(res, err);
      } else {
        res.destroy(err instanceof Error ? err : undefined);
      }
    });
  });

  async function handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://localhost');
    const rawPath = rawPathOf(req);
    const path = url.pathname;
    const method = req.method ?? 'GET';

    // 健康检查 / 配额视图
    if (method === 'GET' && path === '/health') {
      const q: QuotaSnapshot = store.quotaSnapshot();
      sendJson(res, 200, { ok: true, quota: q });
      return;
    }

    // 发起上传
    if (method === 'POST' && path === '/uploads') {
      const body = await readJsonBody(req);
      const name = requireString(body.name, 'name');
      const declaredLength = requireNonNegInt(body.declaredLength, 'declaredLength');
      const result = await store.createUpload(name, declaredLength);
      sendJson(res, 201, result);
      return;
    }

    // 查询进度
    let m = /^\/uploads\/([^/]+)$/.exec(path);
    if (method === 'GET' && m) {
      const uploadId = parseUploadId(m[1]);
      sendJson(res, 200, store.getUpload(uploadId));
      return;
    }

    // 写入片段（流式）
    m = /^\/uploads\/([^/]+)\/segments$/.exec(path);
    if (method === 'PUT' && m) {
      const uploadId = parseUploadId(m[1]);
      const offset = requireNonNegInt(url.searchParams.get('offset'), 'offset');
      const sha256 = url.searchParams.get('sha256') ?? undefined;
      const contentLength = req.headers['content-length'];
      const expectedLength = contentLength === undefined ? undefined : requireNonNegInt(Number(contentLength), 'Content-Length');
      const result = await store.putSegment(uploadId, offset, req as Readable, expectedLength, sha256 ?? undefined);
      sendJson(res, 200, result);
      return;
    }

    // 发布
    m = /^\/uploads\/([^/]+)\/publish$/.exec(path);
    if (method === 'POST' && m) {
      const uploadId = parseUploadId(m[1]);
      const result = await store.publish(uploadId);
      sendJson(res, 200, result);
      return;
    }

    // 取消
    m = /^\/uploads\/([^/]+)\/cancel$/.exec(path);
    if (method === 'POST' && m) {
      const uploadId = parseUploadId(m[1]);
      const result = await store.cancel(uploadId);
      sendJson(res, 200, result);
      return;
    }

    // 读当前版 / 指定版：GET /objects/<name>
    if (method === 'GET') {
      const name = extractObjectName(rawPath, '/objects');
      if (name !== null) {
        const versionParam = url.searchParams.get('version');
        const version = versionParam === null ? undefined : requireNonNegInt(Number(versionParam), 'version');
        const handle = await store.openRead(name, version);
        res.writeHead(200, {
          'content-type': 'application/octet-stream',
          'content-length': handle.size,
          'x-object-name': encodeURIComponent(handle.name),
          'x-version': String(handle.version),
          'x-content-sha256': handle.sha256,
          etag: `"${handle.sha256}"`,
        });
        handle.stream.on('error', (err) => res.destroy(err));
        handle.stream.pipe(res);
        return;
      }

      // 仅用于测试：慢速读取，按固定间隔逐块推送，使读引用在请求期间稳定保持。
      const slowName = extractObjectName(rawPath, '/test/slow-read');
      if (slowName !== null) {
        const versionParam = url.searchParams.get('version');
        const version = versionParam === null ? undefined : requireNonNegInt(Number(versionParam), 'version');
        const delayMs = Number(url.searchParams.get('delayMs') ?? '20');
        const handle = await store.openRead(slowName, version);
        res.writeHead(200, {
          'content-type': 'application/octet-stream',
          'content-length': handle.size,
          'x-version': String(handle.version),
        });
        const source = handle.stream;
        source.on('data', (chunk) => {
          source.pause();
          res.write(chunk, () => {
            setTimeout(() => source.resume(), delayMs);
          });
        });
        source.on('error', (err) => res.destroy(err));
        source.on('end', () => res.end());
        res.on('close', () => source.destroy());
        return;
      }
    }

    // 版本信息
    if (method === 'GET') {
      const name = extractObjectName(rawPath, '/meta');
      if (name !== null) {
        sendJson(res, 200, store.getObjectInfo(name));
        return;
      }
    }

    // 删除旧版
    if (method === 'DELETE') {
      const name = extractObjectName(rawPath, '/meta');
      if (name !== null) {
        const rawVersion = url.searchParams.get('version');
        if (rawVersion === null) throw new HttpError(400, '删除接口必须提供 version 查询参数');
        const version = requireNonNegInt(rawVersion, 'version');
        const result = await store.deleteVersion(name, version);
        sendJson(res, 200, result);
        return;
      }
    }

    sendJson(res, 404, { error: `没有这个接口：${method} ${path}`, status: 404 });
  }

  return {
    server,
    close: () =>
      new Promise<void>((resolve) => {
        // 先断开 keep-alive 空闲连接，否则 server.close 的回调会一直等待。
        server.closeAllConnections();
        server.close(() => resolve());
      }),
  };
}
