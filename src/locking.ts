/** 进程内互斥锁：所有异步任务排队执行，保证元数据串行更新。 */
export class Mutex {
  private chain: Promise<unknown> = Promise.resolve();

  async run<T>(task: () => Promise<T>): Promise<T> {
    const previous = this.chain;
    let release!: () => void;
    this.chain = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await task();
    } finally {
      release();
    }
  }
}

/** 按 key 分桶的互斥锁：不同 key 不互斥，同一 key 串行。 */
export class KeyedMutex {
  private readonly locks = new Map<string, Mutex>();

  get(key: string): Mutex {
    let lock = this.locks.get(key);
    if (!lock) {
      lock = new Mutex();
      this.locks.set(key, lock);
    }
    return lock;
  }
}
