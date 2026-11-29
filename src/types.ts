/**
 * 上传生命周期状态。
 * verifying 仅出现在崩溃恢复后：片段 SHA-256 正在后台核验，
 * 该上传的查询/续写/发布/取消都会等自身核验结束，其他上传与已发布版本不受影响。
 */
export type UploadState = 'active' | 'verifying' | 'publishing' | 'published' | 'canceled';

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
}

/** 磁盘清单（manifest.json），唯一权威元数据。 */
export interface Manifest {
  version: 1;
  /** 上传标识 -> 上传条目。 */
  uploads: Record<string, UploadEntry>;
  /** 编码后的对象名 -> 对象条目。 */
  objects: Record<string, ObjectEntry>;
}

export function emptyManifest(): Manifest {
  return { version: 1, uploads: {}, objects: {} };
}

/** 对象名 -> 磁盘安全文件名。 */
export function encodeName(name: string): string {
  return encodeURIComponent(name);
}
