import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readdir, readFile, writeFile } from 'node:fs/promises';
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

const QUOTA = 200_000;

test('强杀后重启：已确认进度与预留恢复，可继续上传并发布', async () => {
  const dataDir = await makeDataDir();
  try {
    const { child, server } = await spawnServerForDir(dataDir, QUOTA);
    const base = server.url;

    const init = await api(base, '/uploads', { method: 'POST', body: { name: 'crash/part.tif', declaredLength: 10_000 } });
    const id = init.json.uploadId;
    await putSegment(base, id, 0, pattern(4000, 1));
    await putSegment(base, id, 4000, pattern(3000, 2));

    // 留一个半写的假脱机文件（模拟写片段中途被 kill）
    const uploadDir = join(dataDir, 'uploads', id);
    await writeFile(join(uploadDir, '.spool-7000-junk'), Buffer.from('partial'));

    const healthBefore = (await api(base, '/health')).json.quota;
    assert.equal(healthBefore.payload, 7000);
    assert.equal(healthBefore.reserved, 3000);

    killHard(child);
    await new Promise((r) => child.once('exit', r));

    // 重启：同一数据目录
    const restarted = await spawnServerForDir(dataDir, QUOTA);
    try {
      const r2 = restarted.server.url;

      const progress = await api(r2, `/uploads/${id}`);
      assert.equal(progress.status, 200);
      assert.equal(progress.json.confirmedLength, 7000);
      assert.equal(progress.json.state, 'active');

      // 假脱机垃圾已被清理
      const files = await readdir(join(dataDir, 'uploads', id));
      assert.ok(!files.some((f) => f.startsWith('.spool-')));

      // 配额账恢复一致
      const health = (await api(r2, '/health')).json.quota;
      assert.equal(health.payload, 7000);
      assert.equal(health.reserved, 3000);
      assert.equal(health.used, 10_000);

      // 重发已确认片段：幂等
      const resend = await putSegment(r2, id, 0, pattern(4000, 1));
      assert.equal(resend.status, 200);
      assert.equal(resend.json.confirmedLength, 7000);

      // 继续写剩余部分并发布
      const rest = await putSegment(r2, id, 7000, pattern(3000, 3));
      assert.equal(rest.status, 200);
      assert.equal(rest.json.confirmedLength, 10_000);

      const pub = await api(r2, `/uploads/${id}/publish`, { method: 'POST' });
      assert.equal(pub.status, 200);
      assert.equal(pub.json.version, 1);

      const got = await download(r2, 'crash/part.tif');
      assert.equal(got.status, 200);
      assert.equal(got.body.length, 10_000);
      assert.equal(got.headers.get('x-content-sha256'), sha256(got.body));
    } finally {
      await restarted.server.stop();
    }
  } finally {
    await removeDataDir(dataDir);
  }
});

test('强杀后重启：孤儿上传目录与未登记对象被回收，配额归还', async () => {
  const dataDir = await makeDataDir();
  try {
    const { child, server } = await spawnServerForDir(dataDir, QUOTA);
    const base = server.url;

    // 正常上传占用 5000
    const init = await api(base, '/uploads', { method: 'POST', body: { name: 'keep', declaredLength: 5000 } });
    await putSegment(base, init.json.uploadId, 0, pattern(5000, 4));
    await api(base, `/uploads/${init.json.uploadId}/publish`, { method: 'POST' });

    // 造一个清单里没有的孤儿上传目录
    const orphanId = 'u_orphan_0000000000000000';
    const orphanDir = join(dataDir, 'uploads', orphanId);
    const { mkdir } = await import('node:fs/promises');
    await mkdir(orphanDir, { recursive: true });
    await writeFile(join(orphanDir, 'data'), pattern(2000, 9));

    killHard(child);
    await new Promise((r) => child.once('exit', r));

    const restarted = await spawnServerForDir(dataDir, QUOTA);
    try {
      const remaining = await readdir(join(dataDir, 'uploads'));
      assert.ok(!remaining.includes(orphanId), '孤儿目录应被清理');

      const health = (await api(restarted.server.url, '/health')).json.quota;
      assert.equal(health.payload, 5000);
      assert.equal(health.reserved, 0);

      // 已发布版本完好
      const got = await download(restarted.server.url, 'keep');
      assert.equal(got.status, 200);
      assert.deepEqual(got.body, pattern(5000, 4));
    } finally {
      await restarted.server.stop();
    }
  } finally {
    await removeDataDir(dataDir);
  }
});

test('强杀后重启：继续未完成的版本回收（deleting 标记 + 磁盘文件）', async () => {
  const dataDir = await makeDataDir();
  try {
    const { child, server } = await spawnServerForDir(dataDir, QUOTA);
    const base = server.url;

    const init = await api(base, '/uploads', { method: 'POST', body: { name: 'to-delete', declaredLength: 6000 } });
    await putSegment(base, init.json.uploadId, 0, pattern(6000, 6));
    await api(base, `/uploads/${init.json.uploadId}/publish`, { method: 'POST' });
    killHard(child);
    await new Promise((r) => child.once('exit', r));

    // 手工把清单改成「删除中、文件仍在磁盘」——模拟删除流程在 unlink 前被 kill
    const manifestPath = join(dataDir, 'manifest.json');
    const manifest = JSON.parse(await readFile(manifestPath, 'utf8'));
    const key = encodeURIComponent('to-delete');
    const v = manifest.objects[key].versions[0];
    v.deleting = true;
    manifest.objects[key].current = null;
    await writeFile(manifestPath, JSON.stringify(manifest));

    const versionFile = join(dataDir, 'objects', key, v.file);
    await assert.doesNotReject(readFile(versionFile));

    const restarted = await spawnServerForDir(dataDir, QUOTA);
    try {
      // 重启后回收完成：文件已删、配额归还、新请求读不到
      await assert.rejects(readFile(versionFile));
      const health = (await api(restarted.server.url, '/health')).json.quota;
      assert.equal(health.payload, 0);
      assert.equal(health.available, QUOTA);

      assert.equal((await download(restarted.server.url, 'to-delete', 1)).status, 404);

      // 空间可重新分配
      const realloc = await api(restarted.server.url, '/uploads', {
        method: 'POST',
        body: { name: 'reborn', declaredLength: QUOTA },
      });
      assert.equal(realloc.status, 201);
    } finally {
      await restarted.server.stop();
    }
  } finally {
    await removeDataDir(dataDir);
  }
});

test('发布完成后强杀：重启版本仍可读，重复重启状态稳定', async () => {
  const dataDir = await makeDataDir();
  try {
    const first = await spawnServerForDir(dataDir, QUOTA);
    const init = await api(first.server.url, '/uploads', {
      method: 'POST',
      body: { name: 'stable', declaredLength: 4096 },
    });
    await putSegment(first.server.url, init.json.uploadId, 0, pattern(4096, 8));
    await api(first.server.url, `/uploads/${init.json.uploadId}/publish`, { method: 'POST' });
    killHard(first.child);
    await new Promise((r) => first.child.once('exit', r));

    for (let i = 0; i < 2; i++) {
      const s = await spawnServerForDir(dataDir, QUOTA);
      try {
        const got = await download(s.server.url, 'stable');
        assert.equal(got.status, 200);
        assert.deepEqual(got.body, pattern(4096, 8));
        const health = (await api(s.server.url, '/health')).json.quota;
        assert.equal(health.payload, 4096);
        assert.equal(health.reserved, 0);
      } finally {
        await s.server.stop();
      }
    }
  } finally {
    await removeDataDir(dataDir);
  }
});
