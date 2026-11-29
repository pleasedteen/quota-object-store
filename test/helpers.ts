import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { dirname } from 'node:path';
import { createHash } from 'node:crypto';
import http from 'node:http';

const here = dirname(fileURLToPath(import.meta.url));
const entrypoint = join(here, '..', 'src', 'index.ts');
const tsxBin = join(here, '..', 'node_modules', '.bin', 'tsx');

/** 向整个进程组发信号（detached 子进程自成进程组，组 ID 即其 PID）。 */
function signalGroup(child: ChildProcess, signal: NodeJS.Signals): void {
  if (child.pid === undefined) return;
  try {
    process.kill(-child.pid, signal);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code !== 'ESRCH') child.kill(signal);
  }
}

/** 优雅停止子进程，超时强杀兜底，保证测试不挂起。 */
async function stopChild(child: ChildProcess, gracefulMs = 5000): Promise<void> {
  if (child.exitCode !== null || child.signalCode !== null) return;
  signalGroup(child, 'SIGTERM');
  const exited = new Promise<void>((resolve) => child.once('exit', () => resolve()));
  const timeout = new Promise<'timeout'>((resolve) => {
    const t = setTimeout(() => resolve('timeout'), gracefulMs);
    t.unref();
  });
  if ((await Promise.race([exited.then(() => 'done' as const), timeout])) === 'timeout') {
    signalGroup(child, 'SIGKILL');
    await exited;
  }
}

export interface TestServer {
  url: string;
  dataDir: string;
  stop: () => Promise<void>;
}

/** 启动一个独占数据目录的服务器实例。 */
export async function startServer(quotaBytes: number, port = 0): Promise<TestServer> {
  const dataDir = await mkdtemp(join(tmpdir(), 'los-test-'));
  const child = spawn(tsxBin, [entrypoint, '--port', String(port), '--data-dir', dataDir, '--quota-bytes', String(quotaBytes)], {
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: true,
  });

  let started = false;
  const logs: string[] = [];
  child.stdout.on('data', (d) => logs.push(d.toString()));
  child.stderr.on('data', (d) => logs.push(d.toString()));

  const portLine = await new Promise<string>((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error(`服务器启动超时\n${logs.join('')}`));
    }, 15000);
    child.stdout.on('data', function onData(d: Buffer) {
      const line = d.toString();
      const m = /port=(\d+)/.exec(line);
      if (m) {
        clearTimeout(timer);
        child.stdout.off('data', onData);
        resolve(m[1]);
      }
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`服务器意外退出 code=${code}\n${logs.join('')}`));
    });
  });
  started = true;
  const url = `http://127.0.0.1:${portLine}`;

  return {
    url,
    dataDir,
    async stop(): Promise<void> {
      await stopChild(child);
      if (started) await rm(dataDir, { recursive: true, force: true });
    },
  };
}

/** 强杀（模拟 kill -9）整个进程组，保留数据目录用于恢复验证。 */
export function killHard(child: ChildProcess): void {
  signalGroup(child, 'SIGKILL');
}

interface ManagedChild {
  server: TestServer;
  child: ChildProcess;
}

export async function spawnServerForDir(
  dataDir: string,
  quotaBytes: number,
  port = 0,
  extraEnv: Record<string, string> = {},
): Promise<ManagedChild> {
  const child = spawn(tsxBin, [entrypoint, '--port', String(port), '--data-dir', dataDir, '--quota-bytes', String(quotaBytes)], {
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: true,
    env: { ...process.env, ...extraEnv },
  });
  const logs: string[] = [];
  child.stderr.on('data', (d) => logs.push(d.toString()));

  const portLine = await new Promise<string>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`服务器启动超时\n${logs.join('')}`)), 15000);
    child.stdout.on('data', function onData(d: Buffer) {
      const m = /port=(\d+)/.exec(d.toString());
      if (m) {
        clearTimeout(timer);
        child.stdout.off('data', onData);
        resolve(m[1]);
      }
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`服务器意外退出 code=${code}\n${logs.join('')}`));
    });
  });

  return {
    child,
    server: {
      url: `http://127.0.0.1:${portLine}`,
      dataDir,
      stop: () => stopChild(child),
    },
  };
}

export async function makeDataDir(): Promise<string> {
  return mkdtemp(join(tmpdir(), 'los-crash-'));
}

export async function removeDataDir(dir: string): Promise<void> {
  await rm(dir, { recursive: true, force: true });
}

// ---- HTTP 辅助 ----

export async function api(
  base: string,
  path: string,
  init: { method?: string; body?: unknown; headers?: Record<string, string> } = {},
): Promise<{ status: number; json: any; headers: Headers }> {
  const res = await fetch(base + path, {
    method: init.method ?? 'GET',
    headers: {
      ...(init.body !== undefined ? { 'content-type': 'application/json' } : {}),
      ...init.headers,
    },
    body: init.body !== undefined ? JSON.stringify(init.body) : undefined,
  });
  const text = await res.text();
  return { status: res.status, json: text ? JSON.parse(text) : null, headers: res.headers };
}

/** 流式 PUT 一个片段，返回响应 JSON。 */
export async function putSegment(
  base: string,
  uploadId: string,
  offset: number,
  chunk: Buffer,
  extra: Record<string, string> = {},
): Promise<{ status: number; json: any }> {
  const res = await fetch(`${base}/uploads/${encodeURIComponent(uploadId)}/segments?offset=${offset}`, {
    method: 'PUT',
    headers: {
      'content-type': 'application/octet-stream',
      'content-length': String(chunk.length),
      ...extra,
    },
    body: new Uint8Array(chunk),
    duplex: 'half',
  } as RequestInit);
  const text = await res.text();
  return { status: res.status, json: text ? JSON.parse(text) : null };
}

export async function download(base: string, name: string, version?: number): Promise<{ status: number; body: Buffer; headers: Headers }> {
  const q = version === undefined ? '' : `?version=${version}`;
  const res = await fetch(`${base}/objects/${encodeURIComponent(name)}${q}`);
  const ab = await res.arrayBuffer();
  return { status: res.status, body: Buffer.from(ab), headers: res.headers };
}

export interface RawReadStream {
  status: number;
  headers: http.IncomingHttpHeaders;
  /** 底层响应流（默认暂停，由测试自行控制读取节奏）。 */
  res: http.IncomingMessage;
  /** 读取完整响应体。 */
  readAll: () => Promise<Buffer>;
  /** 读取下一块（保持流暂停，模拟慢速消费以制造背压）。 */
  readChunk: () => Promise<Buffer | null>;
  destroy: () => void;
}

/**
 * 用 Node 原生 http 打开一次读取，响应流保持暂停，
 * 让测试可以在「读取进行中」插入删除操作（fetch/undici 会在后台自动缓冲，无法做到）。
 */
export function openRawReadStream(base: string, name: string, version?: number): Promise<RawReadStream> {
  const q = version === undefined ? '' : `?version=${version}`;
  return openRawStream(base, `/objects/${encodeURIComponent(name)}${q}`);
}

/** 打开测试专用慢速读取端点，服务端按 delayMs 间隔逐块推送，读引用稳定保持。 */
export function openSlowReadStream(base: string, name: string, delayMs: number, version?: number): Promise<RawReadStream> {
  const v = version === undefined ? '' : `&version=${version}`;
  return openRawStream(base, `/test/slow-read/${encodeURIComponent(name)}?delayMs=${delayMs}${v}`);
}

function openRawStream(base: string, requestPath: string): Promise<RawReadStream> {
  const url = new URL(base + requestPath);
  return new Promise((resolve, reject) => {
    const req = http.get(
      { hostname: url.hostname, port: url.port, path: url.pathname + url.search },
      (res) => {
        res.pause();
        // 收到响应头即说明服务端 openRead 已完成、读引用已登记。
        if ((res.statusCode ?? 0) >= 400) {
          reject(new Error(`读取失败 status=${res.statusCode}`));
          res.resume();
          return;
        }
        resolve({
          status: res.statusCode ?? 0,
          headers: res.headers,
          res,
          readAll: async () => {
            const chunks: Buffer[] = [];
            for await (const c of res) chunks.push(c as Buffer);
            return Buffer.concat(chunks);
          },
          readChunk: () =>
            new Promise<Buffer | null>((resolveChunk) => {
              const onData = (chunk: Buffer): void => {
                res.pause();
                res.off('end', onEnd);
                resolveChunk(chunk);
              };
              const onEnd = (): void => {
                res.off('data', onData);
                resolveChunk(null);
              };
              res.once('data', onData);
              res.once('end', onEnd);
              res.resume();
            }),
          destroy: () => {
            res.destroy();
            req.destroy();
          },
        });
      },
    );
    req.on('error', reject);
  });
}

export function sha256(buf: Buffer): string {
  return createHash('sha256').update(buf).digest('hex');
}

/** 生成确定性数据块。 */
export function pattern(size: number, seed: number): Buffer {
  const buf = Buffer.alloc(size);
  for (let i = 0; i < size; i++) buf[i] = (i + seed) & 0xff;
  return buf;
}
