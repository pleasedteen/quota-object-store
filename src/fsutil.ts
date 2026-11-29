import {
  createHash,
  randomBytes,
  type Hash,
} from 'node:crypto';
import {
  mkdir,
  rename,
  open,
  rm,
} from 'node:fs/promises';
import { dirname } from 'node:path';

/** 确保目录存在（递归创建）。 */
export async function ensureDir(path: string): Promise<void> {
  await mkdir(path, { recursive: true });
}

/** 确保父目录存在。 */
export async function ensureParent(path: string): Promise<void> {
  await mkdir(dirname(path), { recursive: true });
}

/**
 * 原子写文件：先写临时文件、fsync、再 rename 到目标路径。
 * 保证读到的文件永远是完整的，不会读到半写状态。
 */
export async function atomicWrite(path: string, data: string): Promise<void> {
  await ensureParent(path);
  const tmp = `${path}.tmp-${process.pid}-${randomBytes(6).toString('hex')}`;
  const handle = await open(tmp, 'w');
  try {
    await handle.writeFile(data, 'utf8');
    await handle.sync();
  } finally {
    await handle.close();
  }
  await rename(tmp, path);
}

/** fsync 一个目录，保证目录内的 rename/unlink 落盘。 */
export async function fsyncDir(path: string): Promise<void> {
  const handle = await open(path, 'r');
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

/** 删除文件，文件不存在不报错。 */
export async function rmQuiet(path: string): Promise<void> {
  await rm(path, { force: true });
}

/** 生成上传用随机标识。 */
export function uploadId(): string {
  return `u_${Date.now().toString(36)}_${randomBytes(8).toString('hex')}`;
}

/** 增量 SHA-256 计算器。 */
export class Sha256 {
  private readonly hash: Hash = createHash('sha256');
  update(chunk: Buffer): void {
    this.hash.update(chunk);
  }
  digest(): string {
    return this.hash.digest('hex');
  }
}
