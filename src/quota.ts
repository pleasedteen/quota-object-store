/**
 * 配额账（单位：字节）。
 *
 * 三类占用全部计入：
 *  1. payload  —— 已确认写入的载荷（上传临时数据文件 + 已发布版本）
 *  2. reserved —— 获准上传但尚未写入的预留（declaredLength - 已确认长度）
 *  3. tempCopy —— 发布产生的临时载荷副本（当前实现采用原地 rename，
 *                 该值通常为 0，但保留此科目以覆盖回收流程与崩溃恢复）
 *
 * 不变量：payload + reserved + tempCopy <= limit。
 * 额度用满只阻止「新发起上传」；已获准上传的发布不再申请新空间，因此总能成功。
 */
export class Quota {
  payload = 0;
  reserved = 0;
  tempCopy = 0;

  constructor(readonly limit: number) {}

  get used(): number {
    return this.payload + this.reserved + this.tempCopy;
  }

  get available(): number {
    return this.limit - this.used;
  }

  snapshot(): QuotaSnapshot {
    return {
      limit: this.limit,
      payload: this.payload,
      reserved: this.reserved,
      tempCopy: this.tempCopy,
      used: this.used,
      available: this.available,
    };
  }

  /** 发起上传：整份声明长度立即占用（预留 + 载荷的合计就是 declaredLength）。 */
  grant(declaredLength: number): void {
    if (declaredLength < 0) throw new Error('declaredLength 不能为负');
    if (this.used + declaredLength > this.limit) {
      throw new QuotaExhausted(
        `配额不足：需要 ${declaredLength}，可用 ${this.available}（总额度 ${this.limit}）`,
      );
    }
    this.reserved += declaredLength;
  }

  /**
   * 新确认了 delta 字节：从预留转入载荷，总占用不变。
   * 注意：合并片段时 confirmedLength 可能整体回算，这里直接按差值记账。
   */
  advance(delta: number): void {
    if (delta < 0) throw new Error('advance 差值不能为负');
    if (delta > this.reserved) throw new Error('预留不足，配额账不一致');
    this.reserved -= delta;
    this.payload += delta;
  }

  /** 发布：预留清零（声明的全部字节此前已逐段转为载荷，理论上 reserved 已为 0）。 */
  publish(declaredLength: number): void {
    if (declaredLength > this.reserved) throw new Error('发布时预留不足，配额账不一致');
    this.reserved -= declaredLength;
  }

  /** 取消 / 回收上传：释放其占用的载荷与剩余预留，合计等于声明长度。 */
  release(declaredLength: number, confirmedLength: number): void {
    const remaining = declaredLength - confirmedLength;
    if (remaining < 0 || confirmedLength < 0) throw new Error('回收参数非法');
    if (confirmedLength > this.payload || remaining > this.reserved) {
      throw new Error('回收超出配额账，配额账不一致');
    }
    this.payload -= confirmedLength;
    this.reserved -= remaining;
  }

  addTempCopy(bytes: number): void {
    if (this.used + bytes > this.limit) {
      throw new QuotaExhausted(
        `配额不足：临时副本需要 ${bytes}，可用 ${this.available}`,
      );
    }
    this.tempCopy += bytes;
  }

  dropTempCopy(bytes: number): void {
    if (bytes > this.tempCopy) throw new Error('临时副本账不足');
    this.tempCopy -= bytes;
  }

  /**
   * 恢复核验发现损坏/截断片段后：这些字节此前按声明长度保留在 reserved 中，
   * 核验确认它们不是有效载荷，故从预留中扣除；待客户补传时再重新转为载荷。
   */
  reverifyDrop(bytes: number): void {
    if (bytes < 0) throw new Error('reverifyDrop 差值不能为负');
    if (bytes > this.reserved) throw new Error('预留不足，配额账不一致');
    this.reserved -= bytes;
  }

  /** 版本删除且磁盘空间真正释放后，回收其载荷。 */
  removePayload(bytes: number): void {
    if (bytes > this.payload) throw new Error('载荷账不足');
    this.payload -= bytes;
  }
}

export class QuotaExhausted extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'QuotaExhausted';
  }
}

export interface QuotaSnapshot {
  limit: number;
  payload: number;
  reserved: number;
  tempCopy: number;
  used: number;
  available: number;
}
