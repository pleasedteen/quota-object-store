import { createReadStream } from 'node:fs';
import {
  open,
  readdir,
  rename,
  rm,
  stat,
  access,
} from 'node:fs/promises';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import {
  atomicWrite,
  ensureDir,
  fsyncDir,
  rmQuiet,
  Sha256,
  uploadId,
} from './fsutil.js';
import { KeyedMutex, Mutex } from './locking.js';
import {
  badRequest,
  conflict,
  gone,
  notFound,
  quotaExceeded,
} from './errors.js';
import { Quota, QuotaExhausted, type QuotaSnapshot } from './quota.js';
import {
  emptyManifest,
  encodeName,
  type Manifest,
  type SegmentMeta,
  type UploadEntry,
  type VersionEntry,
} from './types.js';

const MANIFEST_FILE = 'manifest.json';
const UPLOADS_DIR = 'uploads';
const OBJECTS_DIR = 'objects';
const DATA_FILE = 'data';

/**
 * 恢复核验时每段的哈希缓冲：固定 64KiB，与单段大小无关。
 * 任何片段都按该缓冲分块流式读取，核验的额外内存不随段大小增长。
 */
const VERIFY_BLOCK = 64 * 1024;

/**
 * 测试钩子：每个哈希块额外延迟（毫秒），用于稳定构造「慢核验」。
 * 经环境变量 LOS_VERIFY_DELAY_MS 注入；生产不设置即恒为 0。
 */
const verifyDelayMs = (() => {
  const n = Number(process.env.LOS_VERIFY_DELAY_MS ?? '0');
  return Number.isFinite(n) && n > 0 ? Math.min(n, 1000) : 0;
})();

function readerKey(name: string, version: number): string {
  return `${encodeName(name)}%23${version}`;
}

/** 一次读取的句柄：流 + 不可变版本元数据。 */
export interface ReadHandle {
  stream: Readable;
  name: string;
  version: number;
  size: number;
  sha256: string;
}

interface ReaderRef {
  key: string;
  size: number;
  refs: number;
}

interface RangeCoverage {
  confirmedLength: number;
  totalWritten: number;
}

function computeCoverage(segments: SegmentMeta[], declaredLength: number): RangeCoverage {
  const sorted = [...segments].sort((a, b) => a.offset - b.offset);
  let totalWritten = 0;
  for (const s of sorted) totalWritten += s.length;

  let confirmedLength = 0;
  for (const s of sorted) {
    if (s.offset <= confirmedLength) {
      confirmedLength = Math.max(confirmedLength, s.offset + s.length);
    } else {
      break;
    }
  }
  return {
    confirmedLength: Math.min(confirmedLength, declaredLength),
    totalWritten,
  };
}

async function hashFile(path: string): Promise<string> {
  const hasher = new Sha256();
  const stream = createReadStream(path);
  for await (const chunk of stream) {
    hasher.update(chunk as Buffer);
  }
  return hasher.digest();
}

/** 在两个已打开文件之间按偏移拷贝 length 字节。 */
async function copyRange(
  src: Awaited<ReturnType<typeof open>>,
  dst: Awaited<ReturnType<typeof open>>,
  dstOffset: number,
  length: number,
): Promise<void> {
  const buf = Buffer.allocUnsafe(64 * 1024);
  let copied = 0;
  while (copied < length) {
    const want = Math.min(buf.length, length - copied);
    const readRes = await src.read(buf, 0, want, null);
    if (readRes.bytesRead === 0) throw new Error('假脱机文件意外结束');
    await dst.write(buf.subarray(0, readRes.bytesRead), 0, readRes.bytesRead, dstOffset + copied);
    copied += readRes.bytesRead;
  }
}

export class Store {
  private manifest: Manifest;
  private readonly manifestLock = new Mutex();
  private readonly uploadLocks = new KeyedMutex();
  private readonly nameLocks = new KeyedMutex();
  private readonly readers = new Map<string, ReaderRef>();
  /** 恢复后仍待后台核验的上传 id。 */
  private readonly verifyPending = new Set<string>();
  /** 单个上传的核验去重（单飞）：同一上传的核验全流程只跑一次。 */
  private readonly verifyInFlight = new Map<string, Promise<void>>();
  /** 核验后需要续完发布流程的上传 id（恢复前处于 publishing）。 */
  private readonly publishingRecoveries = new Set<string>();

  private constructor(
    private readonly root: string,
    private readonly quota: Quota,
  ) {
    this.manifest = emptyManifest();
  }

  private get uploadsRoot(): string {
    return join(this.root, UPLOADS_DIR);
  }

  private get objectsRoot(): string {
    return join(this.root, OBJECTS_DIR);
  }

  private uploadDir(id: string): string {
    return join(this.uploadsRoot, id);
  }

  private uploadDataPath(id: string): string {
    return join(this.uploadDir(id), DATA_FILE);
  }

  private objectDir(name: string): string {
    return join(this.objectsRoot, encodeName(name));
  }

  private versionPath(name: string, file: string): string {
    return join(this.objectDir(name), file);
  }

  /** 打开存储：加载清单、扫描目录、修复崩溃残留、重建配额账。 */
  static async open(root: string, quotaLimit: number): Promise<Store> {
    const store = new Store(root, new Quota(quotaLimit));
    await ensureDir(root);
    await ensureDir(store.uploadsRoot);
    await ensureDir(store.objectsRoot);

    try {
      const fh = await open(join(root, MANIFEST_FILE), 'r');
      try {
        const raw = await fh.readFile('utf8');
        const parsed = JSON.parse(raw) as Manifest;
        if (parsed.version !== 1 || !parsed.uploads || !parsed.objects) {
          throw new Error('manifest 版本或结构不支持');
        }
        store.manifest = parsed;
      } finally {
        await fh.close();
      }
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
      store.manifest = emptyManifest();
    }

    await store.recover();
    // 结构性恢复完成即返回：服务可立即启动，慢核验在后台逐上传进行，
    // 不阻塞已发布版本读取、其他会话续传与新上传准入。
    void store.runVerifySweep();
    return store;
  }

  /**
   * 崩溃恢复（结构性，快速）：扫描磁盘、续完删除回收、把待核验上传标记为 verifying、
   * 重建配额。不做任何 SHA-256 重算——大段慢核验全部留给后台，避免拖住服务启动。
   */
  private async recover(): Promise<void> {
    let manifestChanged = false;

    // ---- 1. 扫描上传目录 ----
    const uploadDirs = await readdir(this.uploadsRoot).catch(() => [] as string[]);
    const seen = new Set<string>();
    for (const id of uploadDirs) {
      seen.add(id);
      const dir = this.uploadDir(id);
      const entry = this.manifest.uploads[id];

      if (!entry) {
        // 孤儿目录（清单无记录）：直接回收。
        await rm(dir, { recursive: true, force: true });
        manifestChanged = true;
        continue;
      }

      if (entry.state === 'canceled') {
        // 已取消上传的残留目录与清单项：启动时统一回收（不占配额账）。
        await rm(dir, { recursive: true, force: true });
        delete this.manifest.uploads[id];
        manifestChanged = true;
        continue;
      }

      if (entry.state === 'published') {
        // 发布末尾崩溃：目录本该已删除。
        await rm(dir, { recursive: true, force: true });
        manifestChanged = true;
        continue;
      }

      // active / publishing / verifying：清掉崩溃时写到一半的假脱机临时文件。
      const files = await readdir(dir).catch(() => [] as string[]);
      for (const f of files) {
        if (f.startsWith('.spool-')) {
          await rmQuiet(join(dir, f));
          manifestChanged = true;
        }
      }

      if (entry.state === 'publishing') {
        // 发布续完必须等片段核验结论（数据可能损坏），先登记、核验后处理。
        this.publishingRecoveries.add(id);
      }
      // 片段 SHA-256 一律延后核验：声明长度先完整保留额度。
      entry.state = 'verifying';
      this.verifyPending.add(id);
      manifestChanged = true;
    }

    // 清单有记录但磁盘目录已缺失的上传：同样进入核验，核验时全部片段判失，
    // 结论与「数据文件整体丢失」一致，客户可按进度补传缺失部分。
    for (const [id, entry] of Object.entries(this.manifest.uploads)) {
      if (seen.has(id) || entry.state === 'canceled' || entry.state === 'published') continue;
      if (entry.state === 'publishing') this.publishingRecoveries.add(id);
      entry.state = 'verifying';
      this.verifyPending.add(id);
      manifestChanged = true;
    }
    await fsyncDir(this.uploadsRoot);

    // ---- 2. 扫描对象目录，续完删除回收 ----
    const objectDirs = await readdir(this.objectsRoot).catch(() => [] as string[]);
    for (const key of objectDirs) {
      const obj = this.manifest.objects[key];
      const dir = join(this.objectsRoot, key);
      if (!obj) {
        // 清单无记录的孤儿对象：空间直接回收。
        await rm(dir, { recursive: true, force: true });
        manifestChanged = true;
        continue;
      }

      const kept: VersionEntry[] = [];
      for (const v of obj.versions) {
        const vPath = this.versionPath(obj.name, v.file);
        let exists = true;
        try {
          await access(vPath);
        } catch {
          exists = false;
        }

        if (!exists || v.deleting) {
          // 删除流程在重启后继续：启动期没有在读引用，立即释放空间。
          if (exists) await rmQuiet(vPath);
          if (obj.current === v.version) obj.current = null;
          manifestChanged = true;
          continue;
        }
        // 若该版本属于待核验的 publishing 上传，其去留给核验后的发布续完决定，
        // 这里先保留，避免把崩溃窗口里分配的版本误删。
        const ownedByPendingPublish = [...this.publishingRecoveries].some((pid) => {
          const e = this.manifest.uploads[pid];
          return !!e && e.version === v.version && encodeName(e.name) === key;
        });
        if (!ownedByPendingPublish) kept.push(v);
      }
      obj.versions = kept;

      if (obj.versions.length === 0) {
        await rm(dir, { recursive: true, force: true });
        delete this.manifest.objects[key];
      }
      manifestChanged = true;
    }
    await fsyncDir(this.objectsRoot);

    // ---- 3. 重建配额账 ----
    this.quota.payload = 0;
    this.quota.reserved = 0;
    this.quota.tempCopy = 0;

    for (const entry of Object.values(this.manifest.uploads)) {
      if (entry.state === 'active' || entry.state === 'publishing' || entry.state === 'verifying') {
        if (entry.state === 'verifying') {
          // 待核验上传：恢复前后都按声明长度完整保留额度，
          // 不预先把任何片段计入 payload；核验后再按结论转账或释放。
          this.quota.reserved += entry.declaredLength;
        } else {
          const { totalWritten } = computeCoverage(entry.segments, entry.declaredLength);
          this.quota.payload += totalWritten;
          this.quota.reserved += entry.declaredLength - totalWritten;
        }
      }
    }
    for (const obj of Object.values(this.manifest.objects)) {
      for (const v of obj.versions) {
        if (v.deleting) continue;
        // 待续完发布的版本其载荷已计入对应上传的声明长度预留，不能重复计 payload。
        const ownedByPendingPublish = [...this.publishingRecoveries].some((pid) => {
          const e = this.manifest.uploads[pid];
          return !!e && e.version === v.version && encodeName(e.name) === encodeName(obj.name);
        });
        if (!ownedByPendingPublish) this.quota.payload += v.size;
      }
    }

    if (manifestChanged) await this.persistManifest();
  }

  /**
   * 后台核验扫描：按上传逐个核验。扫描循环本身可能被某个慢核验占住，
   * 但客户请求访问任一上传时会按需启动该上传的核验（单飞去重），
   * 因此旧会话的大段慢核验不会阻塞其他会话的续传。
   */
  private async runVerifySweep(): Promise<void> {
    while (this.verifyPending.size > 0) {
      const id = this.verifyPending.values().next().value as string | undefined;
      if (id === undefined) break;
      try {
        await this.startVerification(id);
      } catch {
        // 瞬时 IO 失败：稍后重试，避免单个上传卡死整个扫描。
        await new Promise((r) => setTimeout(r, 50));
      }
    }
  }

  /** 确保某个上传的核验已完成；核验中则等其结束（单飞，不重复核验）。 */
  private async ensureVerified(uploadId: string): Promise<void> {
    const entry = this.manifest.uploads[uploadId];
    if (!entry || entry.state !== 'verifying') return;
    await this.startVerification(uploadId);
  }

  private startVerification(uploadId: string): Promise<void> {
    const existing = this.verifyInFlight.get(uploadId);
    if (existing) return existing;
    const task = this.verifyUpload(uploadId)
      .catch(() => {
        // 核验过程中出现瞬时错误：重新挂回待办，后续请求或后台扫描会重试。
        this.verifyPending.add(uploadId);
      })
      .finally(() => {
        this.verifyInFlight.delete(uploadId);
      });
    this.verifyInFlight.set(uploadId, task);
    this.verifyPending.delete(uploadId);
    return task;
  }

  /**
   * 核验单个上传的全部片段。
   * 哈希按固定 64KiB 块流式读取数据文件，缓冲大小与单段大小无关。
   * 损坏/截断只撤销受影响片段的确认，其余完好片段（含乱序片段）原样保留；
   * 配额按核验结论调整，进度以核验结果为准。
   */
  private async verifyUpload(uploadId: string): Promise<void> {
    const entry = this.manifest.uploads[uploadId];
    if (!entry || entry.state !== 'verifying') return;

    const dataPath = this.uploadDataPath(uploadId);
    const valid: SegmentMeta[] = [];
    for (const seg of entry.segments) {
      if (await this.segmentIntact(dataPath, seg)) valid.push(seg);
    }
    const coverage = computeCoverage(valid, entry.declaredLength);

    await this.manifestLock.run(async () => {
      const latest = this.manifest.uploads[uploadId];
      if (!latest || latest.state !== 'verifying') return;

      latest.segments = valid;
      latest.confirmedLength = coverage.confirmedLength;

      // 待核验期间整份声明长度都在 reserved。先把整份预留冲掉，再按结论重建：
      // 重新全额预留（总额度占用不变），再把核验完好的字节转入 payload；
      // 损坏/截断字节留在 reserved，待客户补传时再转为载荷。
      this.quota.reverifyDrop(latest.declaredLength);
      this.quota.grant(latest.declaredLength);
      this.quota.advance(coverage.totalWritten);

      if (this.publishingRecoveries.has(uploadId)) {
        this.publishingRecoveries.delete(uploadId);
        await this.recoverPublishing(latest);
      } else {
        latest.state = 'active';
      }
      await this.persistManifest();
    });
  }

  /**
   * 流式核验单个片段：固定块缓冲读取 [offset, offset+length) 并增量哈希，
   * 额外内存恒为 VERIFY_BLOCK，不随片段长度增长。
   */
  private async segmentIntact(dataPath: string, seg: SegmentMeta): Promise<boolean> {
    let fh;
    try {
      fh = await open(dataPath, 'r');
    } catch {
      return false; // 数据文件缺失：片段视为无效。
    }
    try {
      const hasher = new Sha256();
      const buf = Buffer.allocUnsafe(VERIFY_BLOCK);
      let remaining = seg.length;
      let position = seg.offset;
      while (remaining > 0) {
        const want = Math.min(buf.length, remaining);
        const res = await fh.read(buf, 0, want, position);
        if (res.bytesRead === 0) return false; // 截断：文件比声明短。
        hasher.update(buf.subarray(0, res.bytesRead));
        if (verifyDelayMs > 0) await new Promise((r) => setTimeout(r, verifyDelayMs));
        remaining -= res.bytesRead;
        position += res.bytesRead;
      }
      return hasher.digest() === seg.sha256;
    } catch {
      return false;
    } finally {
      await fh.close().catch(() => undefined);
    }
  }

  /** 仅供测试/诊断：等待全部恢复核验（含发布续完）结束。 */
  async waitForRecoveryVerification(): Promise<void> {
    for (;;) {
      const inFlight = [...this.verifyInFlight.values()];
      if (this.verifyPending.size === 0 && inFlight.length === 0) return;
      await Promise.all(inFlight).catch(() => undefined);
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  /**
   * 续完 publishing 状态的上传：核验通过且数据完整则把数据文件就位并转为 published；
   * 核验发现损坏/截断导致不完整时，回滚版本分配并退回 active，等待补传后重新发布。
   * 调用方须持有 manifestLock。
   */
  private async recoverPublishing(entry: UploadEntry): Promise<void> {
    const key = encodeName(entry.name);
    const obj = this.manifest.objects[key];
    const version = entry.version;
    const rollback = async (): Promise<void> => {
      if (obj) {
        obj.versions = obj.versions.filter((v) => v.version !== version);
        if (obj.current === version) obj.current = null;
        if (obj.versions.length === 0) {
          await rm(this.objectDir(entry.name), { recursive: true, force: true });
          delete this.manifest.objects[key];
        }
      }
      entry.state = 'active';
      entry.version = undefined;
    };

    const coverage = computeCoverage(entry.segments, entry.declaredLength);
    if (!obj || version === undefined || coverage.totalWritten !== entry.declaredLength) {
      await rollback();
      return;
    }
    const vEntry = obj.versions.find((v) => v.version === version);
    if (!vEntry) {
      await rollback();
      return;
    }

    const dest = this.versionPath(entry.name, vEntry.file);
    const src = this.uploadDataPath(entry.uploadId);
    let destExists = true;
    try {
      await access(dest);
    } catch {
      destExists = false;
    }

    if (destExists) {
      await rmQuiet(src);
    } else {
      try {
        await ensureDir(this.objectDir(entry.name));
        // 数据目录与对象目录在同一数据根下，同盘 rename 为原子操作。
        await rename(src, dest);
        await fsyncDir(this.objectDir(entry.name));
      } catch {
        // 源与目标都缺失：回滚该版本，上传回到 active（无数据则补传后再发布）。
        await rollback();
        return;
      }
    }

    // 发布续完成功：上传的声明长度此前全部留在 reserved，
    // 数据已就位为不可变版本，整体转入 payload（与正常发布后配额形态一致）。
    this.quota.reverifyDrop(entry.declaredLength);
    this.quota.payload += entry.declaredLength;

    entry.state = 'published';
    await rm(this.uploadDir(entry.uploadId), { recursive: true, force: true });
  }

  private async persistManifest(): Promise<void> {
    await atomicWrite(join(this.root, MANIFEST_FILE), JSON.stringify(this.manifest, null, 2));
    await fsyncDir(this.root);
  }

  private requireEntry(uploadId: string): UploadEntry {
    const entry = this.manifest.uploads[uploadId];
    if (!entry) throw notFound(`上传不存在：${uploadId}`);
    return entry;
  }

  quotaSnapshot(): QuotaSnapshot {
    return this.quota.snapshot();
  }

  /** 发起上传：按声明长度预留额度，创建独立上传目录（同名可并行）。 */
  async createUpload(name: string, declaredLength: number): Promise<{
    uploadId: string;
    name: string;
    declaredLength: number;
  }> {
    if (typeof name !== 'string' || name.length === 0 || name.includes('\0')) {
      throw badRequest('对象名非法');
    }
    if (name.length > 255) throw badRequest('对象名过长（上限 255）');
    if (!Number.isSafeInteger(declaredLength) || declaredLength < 0) {
      throw badRequest('declaredLength 必须是非负安全整数');
    }

    return this.manifestLock.run(async () => {
      try {
        this.quota.grant(declaredLength);
      } catch (err) {
        if (err instanceof QuotaExhausted) throw quotaExceeded(err.message);
        throw err;
      }

      const id = uploadId();
      const dir = this.uploadDir(id);
      try {
        await ensureDir(dir);
        const fh = await open(this.uploadDataPath(id), 'wx');
        await fh.close();
        await fsyncDir(this.uploadsRoot);

        this.manifest.uploads[id] = {
          uploadId: id,
          name,
          declaredLength,
          state: 'active',
          createdAt: Date.now(),
          segments: [],
          confirmedLength: 0,
        };
        await this.persistManifest();
        return { uploadId: id, name, declaredLength };
      } catch (err) {
        this.quota.release(declaredLength, 0);
        await rm(dir, { recursive: true, force: true });
        throw err;
      }
    });
  }

  /**
   * 查询已确认进度。
   * 恢复后的待核验上传先等自身核验结束，返回的进度/状态以核验结果为准；
   * 只等该上传自身，不被其他上传的慢核验阻塞。
   */
  async getUpload(uploadId: string): Promise<{
    uploadId: string;
    name: string;
    declaredLength: number;
    confirmedLength: number;
    totalWritten: number;
    state: string;
    segments: SegmentMeta[];
    version?: number;
  }> {
    const entry = this.requireEntry(uploadId);
    await this.ensureVerified(uploadId);
    const { totalWritten } = computeCoverage(entry.segments, entry.declaredLength);
    return {
      uploadId: entry.uploadId,
      name: entry.name,
      declaredLength: entry.declaredLength,
      confirmedLength: entry.confirmedLength,
      totalWritten,
      state: entry.state,
      segments: entry.segments.map((s) => ({ ...s })),
      version: entry.version,
    };
  }

  /**
   * 写入一个片段（流式）。
   * 重发同一 offset：内容一致则返回原确认；内容出入报 409。
   */
  async putSegment(
    uploadId: string,
    offset: number,
    body: Readable,
    expectedLength?: number,
    clientSha256?: string,
  ): Promise<{ uploadId: string; offset: number; length: number; sha256: string; confirmedLength: number }> {
    if (!Number.isSafeInteger(offset) || offset < 0) throw badRequest('offset 必须是非负整数');
    if (expectedLength !== undefined && (!Number.isSafeInteger(expectedLength) || expectedLength < 0)) {
      throw badRequest('Content-Length 非法');
    }

    const entry = this.requireEntry(uploadId);
    // 待核验上传：续写以核验结果为准，先等自身核验（不被其他上传阻塞）。
    await this.ensureVerified(uploadId);
    return this.uploadLocks.get(uploadId).run(async () => {
      if (entry.state === 'published') throw conflict('上传已发布，不能再写入');
      if (entry.state === 'canceled') throw conflict('上传已取消');
      if (entry.state === 'publishing') throw conflict('上传正在发布中');
      if (entry.state === 'verifying') throw conflict('上传正在恢复核验中');

      const dir = this.uploadDir(entry.uploadId);
      const spoolPath = join(dir, `.spool-${offset}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`);

      let spoolFh;
      try {
        spoolFh = await open(spoolPath, 'wx');
      } catch (err) {
        throw badRequest(`无法创建临时片段文件：${(err as Error).message}`);
      }

      const hasher = new Sha256();
      let received = 0;
      let tooLong = false;
      try {
        for await (const chunk of body as AsyncIterable<Buffer>) {
          const buf = chunk as Buffer;
          received += buf.length;
          if (expectedLength !== undefined && received > expectedLength) {
            tooLong = true;
          }
          if (offset + received > entry.declaredLength) {
            throw conflict(`片段超出声明长度（declaredLength=${entry.declaredLength}）`);
          }
          hasher.update(buf);
          await spoolFh.write(buf);
        }
        await spoolFh.sync();
      } catch (err) {
        await spoolFh.close().catch(() => undefined);
        await rmQuiet(spoolPath);
        throw err;
      }
      await spoolFh.close();

      try {
        if (tooLong || (expectedLength !== undefined && received !== expectedLength)) {
          throw badRequest(`请求体长度与 Content-Length 不符（收到 ${received}）`);
        }
        const sha256 = hasher.digest();
        if (clientSha256 && clientSha256 !== sha256) {
          throw badRequest('客户端声明的 sha256 与实际内容不符');
        }

        // 重发同一 offset：幂等返回原确认，或内容冲突报错。
        const existing = entry.segments.find((s) => s.offset === offset);
        if (existing) {
          if (existing.length !== received || existing.sha256 !== sha256) {
            throw conflict(
              `offset=${offset} 已有不同内容的片段（原 length=${existing.length} sha=${existing.sha256.slice(0, 12)}…）`,
            );
          }
          return {
            uploadId: entry.uploadId,
            offset,
            length: existing.length,
            sha256: existing.sha256,
            confirmedLength: entry.confirmedLength,
          };
        }

        // 与既有片段重叠也拒绝（声明区间冲突）。
        for (const s of entry.segments) {
          if (offset < s.offset + s.length && offset + received > s.offset) {
            throw conflict(`片段区间 [${offset}, ${offset + received}) 与已确认片段重叠`);
          }
        }
        if (offset + received > entry.declaredLength) {
          throw conflict('片段超出声明长度');
        }

        // 落盘到数据文件的指定偏移。
        const dataFh = await open(this.uploadDataPath(entry.uploadId), 'r+');
        try {
          const srcFh = await open(spoolPath, 'r');
          try {
            await copyRange(srcFh, dataFh, offset, received);
          } finally {
            await srcFh.close();
          }
          await dataFh.sync();
        } finally {
          await dataFh.close();
        }

        const newSegment: SegmentMeta = { offset, length: received, sha256 };
        entry.segments = [...entry.segments, newSegment].sort((a, b) => a.offset - b.offset);
        const afterCoverage = computeCoverage(entry.segments, entry.declaredLength);
        entry.confirmedLength = afterCoverage.confirmedLength;

        // 新写入字节从预留转入载荷（片段互不重叠，长度即新增载荷）。
        this.quota.advance(received);
        await this.persistManifest();
        await fsyncDir(dir);

        return {
          uploadId: entry.uploadId,
          offset,
          length: received,
          sha256,
          confirmedLength: entry.confirmedLength,
        };
      } finally {
        await rmQuiet(spoolPath);
      }
    });
  }

  /**
   * 发布完整上传：原子切换当前版并返回版本号。
   * 重发已生效的发布请求，返回原版本号。
   */
  async publish(uploadId: string): Promise<{ uploadId: string; version: number; republished: boolean }> {
    const entry = this.requireEntry(uploadId);
    // 待核验上传：发布以核验结果为准，先等自身核验结束。
    await this.ensureVerified(uploadId);
    return this.nameLocks.get(entry.name).run(() =>
      this.manifestLock.run(async () => {
        if (entry.state === 'published' && entry.version !== undefined) {
          return { uploadId: entry.uploadId, version: entry.version, republished: true };
        }
        if (entry.state === 'canceled') throw conflict('上传已取消，不能发布');
        if (entry.state === 'publishing') throw conflict('上传正在发布中');
        if (entry.state === 'verifying') throw conflict('上传正在恢复核验中');

        const coverage = computeCoverage(entry.segments, entry.declaredLength);
        if (coverage.totalWritten !== entry.declaredLength || entry.confirmedLength !== entry.declaredLength) {
          throw conflict(
            `上传不完整，不能发布：已写 ${coverage.totalWritten}/${entry.declaredLength}，连续确认 ${entry.confirmedLength}`,
          );
        }

        const key = encodeName(entry.name);
        let obj = this.manifest.objects[key];
        if (!obj) {
          obj = { name: entry.name, nextVersion: 1, current: null, versions: [] };
          this.manifest.objects[key] = obj;
        }

        const version = obj.nextVersion++;
        const file = `v${version}`;
        const sha256 = await hashFile(this.uploadDataPath(entry.uploadId));
        const vEntry: VersionEntry = {
          version,
          name: entry.name,
          file,
          size: entry.declaredLength,
          sha256,
          publishedAt: Date.now(),
        };

        // 第一阶段：清单先记录 publishing 与版本分配（崩溃可确定性恢复）。
        entry.state = 'publishing';
        entry.version = version;
        obj.versions.push(vEntry);
        obj.current = version;
        await this.persistManifest();

        // 第二阶段：数据文件原地改名进入对象目录（不产生额外载荷副本，额度用满也能发布）。
        const dest = this.versionPath(entry.name, file);
        await ensureDir(this.objectDir(entry.name));
        await rename(this.uploadDataPath(entry.uploadId), dest);
        await fsyncDir(this.objectDir(entry.name));

        entry.state = 'published';
        await this.persistManifest();

        await rm(this.uploadDir(entry.uploadId), { recursive: true, force: true });
        await fsyncDir(this.uploadsRoot);

        return { uploadId: entry.uploadId, version, republished: false };
      }),
    );
  }

  /** 取消未完成上传：回收载荷与剩余预留（幂等）。 */
  async cancel(uploadId: string): Promise<{ uploadId: string; canceled: boolean }> {
    const entry = this.requireEntry(uploadId);
    // 待核验上传：取消也以核验结论为准，先等自身核验，再按正常流程回收。
    await this.ensureVerified(uploadId);
    return this.uploadLocks.get(uploadId).run(() =>
      this.manifestLock.run(async () => {
        if (entry.state === 'canceled') {
          return { uploadId: entry.uploadId, canceled: true };
        }
        if (entry.state === 'published') throw conflict('上传已发布，不能取消');

        const { totalWritten } = computeCoverage(entry.segments, entry.declaredLength);
        entry.state = 'canceled';
        entry.segments = [];
        entry.confirmedLength = 0;
        await this.persistManifest();

        this.quota.release(entry.declaredLength, totalWritten);
        await rm(this.uploadDir(entry.uploadId), { recursive: true, force: true });
        await fsyncDir(this.uploadsRoot);

        // 保留 canceled 条目以保证重复取消的幂等语义；其不占磁盘也不占配额，
        // 进程重启时由恢复流程统一清理。
        return { uploadId: entry.uploadId, canceled: true };
      }),
    );
  }

  /**
   * 打开一次读取。version 缺省读当前版；每次读取从头到尾对应同一完整不可变版本。
   * 读取只依赖已发布的不可变版本文件，恢复核验在后台进行，不影响任何读取。
   */
  async openRead(name: string, version?: number): Promise<ReadHandle> {
    const key = encodeName(name);
    const obj = this.manifest.objects[key];
    if (!obj) throw notFound(`对象不存在：${name}`);

    const target = version ?? obj.current;
    if (target === null || target === undefined) throw notFound(`对象尚无可用版本：${name}`);
    const vEntry = obj.versions.find((v) => v.version === target);
    if (!vEntry) throw notFound(`版本不存在：${name}@${target}`);
    if (vEntry.deleting) throw gone(`版本已删除：${name}@${target}`);

    const refKey = readerKey(name, vEntry.version);
    let ref = this.readers.get(refKey);
    if (!ref) {
      ref = { key: refKey, size: vEntry.size, refs: 0 };
      this.readers.set(refKey, ref);
    }
    ref.refs++;

    const path = this.versionPath(name, vEntry.file);
    const stream = createReadStream(path);
    let released = false;
    const release = (): void => {
      // close 与 error 可能先后触发，保证读引用只回收一次。
      if (released) return;
      released = true;
      // 在同一把全局锁内移除读引用并决定是否回收，避免与删除请求竞争。
      void this.manifestLock.run(async () => {
        ref.refs--;
        if (ref.refs <= 0) this.readers.delete(refKey);
        await this.finalizeDeletionIfNeeded(name, vEntry.version);
      });
    };
    stream.once('close', release);
    stream.once('error', release);

    return {
      stream,
      name,
      version: vEntry.version,
      size: vEntry.size,
      sha256: vEntry.sha256,
    };
  }

  /** 读引用归零后，若版本已标记删除则真正释放磁盘空间并更新配额。调用方须持有 manifestLock。 */
  private async finalizeDeletionIfNeeded(name: string, version: number): Promise<void> {
    const obj = this.manifest.objects[encodeName(name)];
    if (!obj) return;
    const idx = obj.versions.findIndex((v) => v.version === version);
    if (idx < 0) return;
    const vEntry = obj.versions[idx];
    if (!vEntry.deleting) return;
    const refKey = readerKey(name, version);
    if (this.readers.has(refKey)) return;

    await rmQuiet(this.versionPath(name, vEntry.file));
    await fsyncDir(this.objectDir(name));
    this.quota.removePayload(vEntry.size);
    obj.versions.splice(idx, 1);
    if (obj.current === version) obj.current = null;

    if (obj.versions.length === 0) {
      await rm(this.objectDir(name), { recursive: true, force: true });
      delete this.manifest.objects[encodeName(name)];
    }
    await this.persistManifest();
  }

  /**
   * 删除旧版：标记后新请求立即读不到；已开始的读取读完后空间才复用。
   * 锁顺序固定为 nameLock -> manifestLock，与读取结束的回收回调一致，避免死锁。
   */
  async deleteVersion(
    name: string,
    version: number,
  ): Promise<{ name: string; version: number; state: 'released' | 'pending' }> {
    return this.nameLocks.get(name).run(() =>
      this.manifestLock.run(async () => {
        const obj = this.manifest.objects[encodeName(name)];
        if (!obj) throw notFound(`对象不存在：${name}`);
        const vEntry = obj.versions.find((v) => v.version === version);
        if (!vEntry) throw notFound(`版本不存在：${name}@${version}`);

        if (vEntry.deleting) {
          return { name, version, state: 'pending' };
        }

        vEntry.deleting = true;
        if (obj.current === version) obj.current = null;
        await this.persistManifest();

        const refKey = readerKey(name, version);
        if (!this.readers.has(refKey)) {
          await this.finalizeDeletionIfNeeded(name, version);
          return { name, version, state: 'released' };
        }
        return { name, version, state: 'pending' };
      }),
    );
  }

  /** 对象信息：版本列表与当前版。 */
  getObjectInfo(name: string): { name: string; current: number | null; versions: Array<{ version: number; size: number; deleting: boolean }> } {
    const obj = this.manifest.objects[encodeName(name)];
    if (!obj) throw notFound(`对象不存在：${name}`);
    return {
      name,
      current: obj.current,
      versions: obj.versions.map((v) => ({
        version: v.version,
        size: v.size,
        deleting: v.deleting === true,
      })),
    };
  }

  /** 仅供测试/诊断：磁盘占用核对。 */
  async diskUsage(): Promise<{ uploadBytes: number; objectBytes: number }> {
    let uploadBytes = 0;
    let objectBytes = 0;
    for (const id of await readdir(this.uploadsRoot).catch(() => [] as string[])) {
      const s = await stat(this.uploadDataPath(id)).catch(() => null);
      if (s) uploadBytes += s.size;
    }
    for (const key of await readdir(this.objectsRoot).catch(() => [] as string[])) {
      const dir = join(this.objectsRoot, key);
      for (const f of await readdir(dir)) {
        const s = await stat(join(dir, f));
        objectBytes += s.size;
      }
    }
    return { uploadBytes, objectBytes };
  }
}
