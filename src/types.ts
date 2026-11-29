import { createHash } from 'node:crypto';

/** 上传生命周期状态。 */
export type UploadState = 'active' | 'publishing' | 'published' | 'canceled';

/** 一个已确认片段。offset/length 永不重叠，按 offset 排序。 */
export interface SegmentMeta {
  offset: number;
  length: number;
  sha256: string;
}

/** 一次上传（同名并行上传各自拥有独立 uploadId 与独立目录）。 */
export interface UploadEntry {
  uploadId: string;
  name: string;
  declaredLength: number;
  state: UploadState;
  createdAt: number;
  segments: SegmentMeta[];
  /** 已确认覆盖到的连续字节数（0..offset 的前缀长度）。 */
  confirmedLength: number;
  /** 发布成功后分配的版本号。 */
  version?: number;
}

/** 一个已发布版本。 */
export interface VersionEntry {
  version: number;
  name: string;
  /** objects 目录下的载荷文件名（版本号命名，不可变）。 */
  file: string;
  size: number;
  sha256: string;
  publishedAt: number;
  /** 删除标记：置位后新请求不可读，空间待在读引用归零后释放。 */
  deleting?: boolean;
}

/** 按对象名维护的版本链。 */
export interface ObjectEntry {
  name: string;
  /** 单调递增的下一个版本号。 */
  nextVersion: number;
  /** 当前发布版本号；尚无发布版本时为 null。 */
  current: number | null;
  versions: VersionEntry[];
  /**
   * 持久化的磁盘目录名。旧清单没有该字段时按旧布局 `encodeName(name)` 推算，
   * 因此旧目录可直接升级，无需搬运文件。
   */
  dir?: string;
}

/** 磁盘清单（manifest.json），唯一权威元数据。 */
export interface Manifest {
  version: 1;
  /** 上传标识 -> 上传条目。 */
  uploads: Record<string, UploadEntry>;
  /** 对象名编码 -> 对象条目。 */
  objects: Record<string, ObjectEntry>;
}

/** 创建不含原型链的字典：允许 `__proto__` / `constructor` 等任意名字安全存取。 */
function nullDict<T>(): Record<string, T> {
  return Object.create(null) as Record<string, T>;
}

export function emptyManifest(): Manifest {
  return { version: 1, uploads: nullDict<UploadEntry>(), objects: nullDict<ObjectEntry>() };
}

/**
 * JSON.parse 得到的是普通对象，原型仍是 Object.prototype：直接把它当字典，
 * 读取 `__proto__` / `constructor` 会命中继承成员，写入 `__proto__` 会改写原型。
 * 这里逐键转成无原型字典的自有属性，保证任意对象名都按普通键处理。
 */
export function normalizeManifest(parsed: Manifest): Manifest {
  const uploads = nullDict<UploadEntry>();
  const objects = nullDict<ObjectEntry>();
  for (const id of Object.keys(parsed.uploads)) {
    defineOwn(uploads, id, parsed.uploads[id]);
  }
  for (const key of Object.keys(parsed.objects)) {
    defineOwn(objects, key, parsed.objects[key]);
  }
  return { version: 1, uploads, objects };
}

/** 以自有属性写入，键为 `__proto__` 时也不触碰原型链。 */
export function defineOwn<T>(dict: Record<string, T>, key: string, value: T): void {
  Object.defineProperty(dict, key, {
    value,
    enumerable: true,
    writable: true,
    configurable: true,
  });
}

/** 读取字典自有键（含 `__proto__` 等特殊键）。 */
export function ownValue<T>(dict: Record<string, T>, key: string): T | undefined {
  return Object.hasOwn(dict, key) ? dict[key] : undefined;
}

/** 删除字典自有键。 */
export function deleteOwn<T>(dict: Record<string, T>, key: string): void {
  if (Object.hasOwn(dict, key)) delete dict[key];
}

/** 对象名 -> 清单键。`encodeURIComponent` 对字符串单射，不会发生键碰撞。 */
export function encodeName(name: string): string {
  return encodeURIComponent(name);
}

/** 单个文件名组件的最大字节数（ext4 / xfs 等常见 POSIX 文件系统为 255）。 */
const MAX_COMPONENT_BYTES = 255;

/** 用于替换旧布局目录名的定长前缀；`#` 不会出现在 `encodeURIComponent` 结果中。 */
const HASHED_PREFIX = 'h_';

function sha256Hex(text: string): string {
  return createHash('sha256').update(text, 'utf8').digest('hex');
}

/**
 * 对象名 -> 磁盘目录名。
 *
 * 常规名字沿用旧布局 `encodeURIComponent(name)`：旧目录升级时无需搬运，
 * 原先的按名/按版本链接也继续指向同一文件。
 *
 * 例外两种名字不能直接用旧布局：
 *  - 单独的 `.` / `..`：编码后仍是相对路径组件，会落到父目录；
 *  - 编码后超过 255 字节的长名字（例如长中文名）：超出文件系统单组件上限。
 * 它们改用 `h_<sha256(name)>`——定长、稳定、与旧布局（无 `h_` 前缀）不冲突，
 * 清单始终保存原始 name，因此名称往返不受影响。
 */
export function objectDirKey(name: string): string {
  const legacy = encodeName(name);
  const safe =
    legacy.length <= MAX_COMPONENT_BYTES && legacy !== '.' && legacy !== '..' && !legacy.includes('/');
  return safe ? legacy : HASHED_PREFIX + sha256Hex(name);
}
