import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { api, download, pattern, putSegment, sha256, startServer, type TestServer } from './helpers.js';

let server: TestServer;
const base = (): string => server.url;

before(async () => {
  server = await startServer(8 * 1024 * 1024);
});
after(async () => {
  await server.stop();
});

test('同名并行上传各自独立，发布分别得到新版本，旧版持续可读', async () => {
  const name = 'parallel/slide.tif';
  const dataV1 = pattern(3000, 11);
  const dataV2 = pattern(3000, 22);

  const i1 = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: dataV1.length } });
  const i2 = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: dataV2.length } });
  assert.notEqual(i1.json.uploadId, i2.json.uploadId);

  await Promise.all([
    putSegment(base(), i1.json.uploadId, 0, dataV1),
    putSegment(base(), i2.json.uploadId, 0, dataV2),
  ]);

  const p1 = await api(base(), `/uploads/${i1.json.uploadId}/publish`, { method: 'POST' });
  assert.equal(p1.json.version, 1);

  // 当前版是 v1
  let cur = await download(base(), name);
  assert.deepEqual(cur.body, dataV1);
  assert.equal(cur.headers.get('x-version'), '1');

  const p2 = await api(base(), `/uploads/${i2.json.uploadId}/publish`, { method: 'POST' });
  assert.equal(p2.json.version, 2);

  // 当前版切换为 v2，但 v1 仍可按版本号读到
  cur = await download(base(), name);
  assert.deepEqual(cur.body, dataV2);
  assert.equal(cur.headers.get('x-version'), '2');

  const old = await download(base(), name, 1);
  assert.equal(old.status, 200);
  assert.deepEqual(old.body, dataV1);

  const info = await api(base(), `/meta/${encodeURIComponent(name)}`);
  assert.equal(info.json.current, 2);
  assert.deepEqual(info.json.versions.map((v: { version: number }) => v.version), [1, 2]);
});

test('重发已生效的发布请求返回原版本号', async () => {
  const name = 'repub';
  const data = pattern(500, 5);
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: data.length } });
  const id = init.json.uploadId;
  await putSegment(base(), id, 0, data);

  const p1 = await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  const p2 = await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  assert.equal(p1.json.version, 1);
  assert.equal(p2.json.version, 1);
  assert.equal(p2.json.republished, true);
});

test('同一上传并发写不同片段全部落盘，进度正确', async () => {
  const name = 'concurrent-segments';
  const total = 4096;
  const chunkSize = 256;
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: total } });
  const id = init.json.uploadId;

  const tasks: Promise<unknown>[] = [];
  for (let off = 0; off < total; off += chunkSize) {
    tasks.push(putSegment(base(), id, off, pattern(chunkSize, off)));
  }
  const results = await Promise.all(tasks);
  for (const r of results) assert.equal((r as { status: number }).status, 200);

  const progress = await api(base(), `/uploads/${id}`);
  assert.equal(progress.json.confirmedLength, total);

  await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  const got = await download(base(), name);
  assert.equal(got.body.length, total);
  assert.equal(got.headers.get('x-content-sha256'), sha256(got.body));
});

test('同一 offset 并发重发相同内容不重复记账，最终只确认一次', async () => {
  const name = 'dup-segment-race';
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 128 } });
  const id = init.json.uploadId;
  const chunk = pattern(128, 9);

  const [a, b] = await Promise.all([
    putSegment(base(), id, 0, chunk),
    putSegment(base(), id, 0, chunk),
  ]);
  assert.equal(a.status, 200);
  assert.equal(b.status, 200);
  assert.equal(a.json.sha256, b.json.sha256);

  const progress = await api(base(), `/uploads/${id}`);
  assert.equal(progress.json.totalWritten, 128);
  assert.equal(progress.json.segments.length, 1);

  const health = await api(base(), '/health');
  // 配额账自洽：used 不超过额度，且没有重复计入
  assert.ok(health.json.quota.used <= health.json.quota.limit);
});
