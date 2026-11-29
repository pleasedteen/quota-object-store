import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import {
  api,
  download,
  killHard,
  makeDataDir,
  pattern,
  putSegment,
  removeDataDir,
  sha256,
  spawnServerForDir,
} from './helpers.js';

const QUOTA = 8 * 1024 * 1024;
const SLOW_ENV = { LOS_VERIFY_DELAY_MS: '20' };

function readManifest(dataDir: string): Promise<any> {
  return readFile(join(dataDir, 'manifest.json'), 'utf8').then((t) => JSON.parse(t));
}

test('大段慢核验：恢复期间已发布版本可读、其他会话可续传，新上传按实际剩余额度准入', async () => {
  const dataDir = await makeDataDir();
  try {
    const { child, server } = await spawnServerForDir(dataDir, QUOTA);
    const base = server.url;

    // 已发布版本：恢复期间必须始终可读，不被任何核验阻塞。
    const pubInit = await api(base, '/uploads', {
      method: 'POST',
      body: { name: 'reverify/published.tif', declaredLength: 4000 },
    });
    await putSegment(base, pubInit.json.uploadId, 0, pattern(4000, 7));
    await api(base, `/uploads/${pubInit.json.uploadId}/publish`, { method: 'POST' });

    // 待恢复的大段上传：单段 2MiB，慢核验下需要多个 64KiB 块才能核完。
    const bigLen = 2 * 1024 * 1024;
    const bigInit = await api(base, '/uploads', {
      method: 'POST',
      body: { name: 'reverify/big.tif', declaredLength: bigLen },
    });
    const bigId = bigInit.json.uploadId;
    await putSegment(base, bigId, 0, pattern(bigLen, 11));

    // 另一个未完成上传：恢复后要能独立续传，不等大段核验。
    const otherInit = await api(base, '/uploads', {
      method: 'POST',
      body: { name: 'reverify/other.tif', declaredLength: 5000 },
    });
    const otherId = otherInit.json.uploadId;
    await putSegment(base, otherId, 0, pattern(2000, 3));

    killHard(child);
    await new Promise((r) => child.once('exit', r));

    // 带慢核验钩子重启：服务在结构性恢复后立即监听。
    const restarted = await spawnServerForDir(dataDir, QUOTA, 0, SLOW_ENV);
    try {
      const r2 = restarted.server.url;

      // 清单已把待恢复上传置为 verifying，且声明长度完整保留在预留里。
      const manifest = await readManifest(dataDir);
      assert.equal(manifest.uploads[bigId].state, 'verifying');
      assert.equal(manifest.uploads[otherId].state, 'verifying');
      const healthPending = (await api(r2, '/health')).json.quota;
      // 待核验上传按声明长度完整保留：big 整份 2MiB + other 整份 5000 都在预留。
      assert.equal(healthPending.reserved, bigLen + 5000);
      assert.equal(healthPending.payload, 4000);
      assert.equal(healthPending.used, 4000 + bigLen + 5000);

      // 1) 已发布版本在核验进行中即可完整读取。
      const got = await download(r2, 'reverify/published.tif');
      assert.equal(got.status, 200);
      assert.deepEqual(got.body, pattern(4000, 7));
      assert.equal(got.headers.get('x-content-sha256'), sha256(pattern(4000, 7)));

      // 2) 其他会话立即续传：按需触发该上传自身核验，不等大段的慢核验。
      const t0 = Date.now();
      const cont = await putSegment(r2, otherId, 2000, pattern(3000, 4));
      assert.equal(cont.status, 200);
      assert.equal(cont.json.confirmedLength, 5000);
      assert.ok(Date.now() - t0 < 3000, '其他会话续传不应被大段慢核验阻塞');

      // 3) 新上传按实际剩余额度准入：恰好占满剩余额度可获准，再多 1 字节即 507。
      const available = (await api(r2, '/health')).json.quota.available;
      assert.ok(available > 0);
      const fits = await api(r2, '/uploads', {
        method: 'POST',
        body: { name: 'reverify/fits', declaredLength: available },
      });
      assert.equal(fits.status, 201);
      const noRoom = await api(r2, '/uploads', {
        method: 'POST',
        body: { name: 'reverify/no-room', declaredLength: 1 },
      });
      assert.equal(noRoom.status, 507);
      await api(r2, `/uploads/${fits.json.uploadId}/cancel`, { method: 'POST' });

      // 4) 大段上传的查询以核验结果为准（内部等待自身核验结束）。
      const progress = await api(r2, `/uploads/${bigId}`);
      assert.equal(progress.status, 200);
      assert.equal(progress.json.state, 'active');
      assert.equal(progress.json.confirmedLength, bigLen);

      // 大段核验完成后额度按结论重建：2MiB 转 payload，剩余仍是 other 的预留。
      const healthDone = (await api(r2, '/health')).json.quota;
      assert.equal(healthDone.payload, 4000 + bigLen + 5000);
      assert.equal(healthDone.reserved, 0);

      // 大段上传可正常发布。
      const pub = await api(r2, `/uploads/${bigId}/publish`, { method: 'POST' });
      assert.equal(pub.status, 200);
      const bigGot = await download(r2, 'reverify/big.tif');
      assert.equal(bigGot.body.length, bigLen);
      assert.equal(bigGot.headers.get('x-content-sha256'), sha256(pattern(bigLen, 11)));

      // 后台核验全部收尾后再停服务，避免慢核验跨用例残留。
      await api(r2, '/test/wait-recovery');
    } finally {
      await restarted.server.stop();
    }
  } finally {
    await removeDataDir(dataDir);
  }
});

test('截断与损坏：只撤销受影响片段，完好乱序片段保留，补传缺失部分后可发布完整版本', async () => {
  const dataDir = await makeDataDir();
  try {
    const segLen = 1024 * 1024; // 1MiB/段，配合慢核验钩子保证重启后可稳定观察到 verifying
    const total = segLen * 3;
    const { child, server } = await spawnServerForDir(dataDir, QUOTA);
    const base = server.url;

    const init = await api(base, '/uploads', {
      method: 'POST',
      body: { name: 'reverify/damaged.tif', declaredLength: total },
    });
    const id = init.json.uploadId;
    // 乱序写入三段。
    await putSegment(base, id, segLen, pattern(segLen, 2));
    await putSegment(base, id, segLen * 2, pattern(segLen, 3));
    await putSegment(base, id, 0, pattern(segLen, 1));

    const dataPath = join(dataDir, 'uploads', id, 'data');
    killHard(child);
    await new Promise((r) => child.once('exit', r));

    // 破坏中段（offset=segLen）的若干字节；把尾段截断成只剩 1000 字节。
    const corrupt = Buffer.from(pattern(segLen, 2));
    corrupt[10] ^= 0xff;
    corrupt[123] ^= 0x01;
    await writeFile(dataPath, Buffer.concat([
      pattern(segLen, 1),
      corrupt,
      pattern(1000, 3), // 尾段只剩前 1000 字节
    ]));

    const restarted = await spawnServerForDir(dataDir, QUOTA, 0, SLOW_ENV);
    try {
      const r2 = restarted.server.url;

      // 核验期间清单是 verifying，且整份声明长度完整保留在预留里（payload 为 0）。
      const manifest = await readManifest(dataDir);
      assert.equal(manifest.uploads[id].state, 'verifying');
      const pending = (await api(r2, '/health')).json.quota;
      assert.equal(pending.reserved, total);
      assert.equal(pending.payload, 0);
      assert.equal(pending.used, total);

      // 查询以核验结果为准（内部等待自身核验）：中段损坏、尾段截断被撤销；首段完好保留。
      const progress = await api(r2, `/uploads/${id}`);
      assert.equal(progress.status, 200);
      assert.equal(progress.json.state, 'active');
      assert.deepEqual(progress.json.segments.map((s: { offset: number }) => s.offset), [0]);
      assert.equal(progress.json.confirmedLength, segLen);
      assert.equal(progress.json.totalWritten, segLen);

      // 额度按核验结论重建：完好 segLen 转 payload，损坏/截断的 2*segLen 留在预留。
      const done = (await api(r2, '/health')).json.quota;
      assert.equal(done.payload, segLen);
      assert.equal(done.reserved, segLen * 2);
      assert.equal(done.used, total);

      // 损坏与截断片段可重新补传（同 offset 原确认已撤销，按新内容重新确认）。
      const mid = await putSegment(r2, id, segLen, pattern(segLen, 2));
      assert.equal(mid.status, 200);
      const tail = await putSegment(r2, id, segLen * 2, pattern(segLen, 3));
      assert.equal(tail.status, 200);
      assert.equal(tail.json.confirmedLength, total);
      const pub = await api(r2, `/uploads/${id}/publish`, { method: 'POST' });
      assert.equal(pub.status, 200);

      const full = Buffer.concat([pattern(segLen, 1), pattern(segLen, 2), pattern(segLen, 3)]);
      const got = await download(r2, 'reverify/damaged.tif');
      assert.equal(got.body.length, total);
      assert.deepEqual(got.body, full);
      assert.equal(got.headers.get('x-content-sha256'), sha256(full));

      await api(r2, '/test/wait-recovery');
    } finally {
      await restarted.server.stop();
    }
  } finally {
    await removeDataDir(dataDir);
  }
});

test('发布中断后重启：核验发现数据不完整则回滚版本分配，补传后可重新发布', async () => {
  const dataDir = await makeDataDir();
  try {
    const { child, server } = await spawnServerForDir(dataDir, QUOTA);
    const base = server.url;
    const name = 'reverify/publishing.tif';

    const init = await api(base, '/uploads', {
      method: 'POST',
      body: { name, declaredLength: 6000 },
    });
    const id = init.json.uploadId;
    await putSegment(base, id, 0, pattern(3000, 1));
    await putSegment(base, id, 3000, pattern(3000, 2));
    killHard(child);
    await new Promise((r) => child.once('exit', r));

    // 手工构造「发布第一阶段已落清单、第二阶段 rename 前被 kill，且数据已损坏」。
    const manifestPath = join(dataDir, 'manifest.json');
    const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
    const key = encodeURIComponent(name);
    const entry = manifest.uploads[id];
    entry.state = 'publishing';
    entry.version = 1;
    manifest.objects[key] = {
      name,
      nextVersion: 2,
      current: 1,
      versions: [{
        version: 1,
        name,
        file: 'v1',
        size: 6000,
        sha256: sha256(Buffer.concat([pattern(3000, 1), pattern(3000, 2)])),
        publishedAt: Date.now(),
      }],
    };
    await writeFile(manifestPath, JSON.stringify(manifest));

    // 同时破坏第二段数据。
    const dataPath = join(dataDir, 'uploads', id, 'data');
    const broken = Buffer.concat([pattern(3000, 1), pattern(3000, 2)]);
    broken[4000] ^= 0xff;
    await writeFile(dataPath, broken);

    const restarted = await spawnServerForDir(dataDir, QUOTA);
    try {
      const r2 = restarted.server.url;

      // 等待核验与发布续完：结论是数据不完整 -> 回滚到 active，版本分配撤销。
      const progress = await api(r2, `/uploads/${id}`);
      assert.equal(progress.json.state, 'active');
      assert.equal(progress.json.version, undefined);
      assert.deepEqual(progress.json.segments.map((s: { offset: number }) => s.offset), [0]);
      assert.equal(progress.json.confirmedLength, 3000);

      // 版本已回滚：对象读不到，元数据里没有该版本。
      assert.equal((await download(r2, name)).status, 404);
      const info = await api(r2, `/meta/${encodeURIComponent(name)}`);
      assert.equal(info.status, 404);

      // 额度仍按声明长度保留（3000 payload + 3000 reserved），补传后重新发布。
      const q = (await api(r2, '/health')).json.quota;
      assert.equal(q.payload, 3000);
      assert.equal(q.reserved, 3000);

      await putSegment(r2, id, 3000, pattern(3000, 2));
      const pub = await api(r2, `/uploads/${id}/publish`, { method: 'POST' });
      assert.equal(pub.status, 200);
      // 回滚的版本号重新分配，仍得到版本 1。
      assert.equal(pub.json.version, 1);

      const full = Buffer.concat([pattern(3000, 1), pattern(3000, 2)]);
      const got = await download(r2, name);
      assert.deepEqual(got.body, full);
      assert.equal(got.headers.get('x-version'), '1');

      await api(r2, '/test/wait-recovery');
    } finally {
      await restarted.server.stop();
    }
  } finally {
    await removeDataDir(dataDir);
  }
});
