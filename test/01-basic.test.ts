import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { api, download, pattern, putSegment, sha256, startServer, type TestServer } from './helpers.js';

let server: TestServer;
const base = (): string => server.url;

before(async () => {
  server = await startServer(4 * 1024 * 1024);
});
after(async () => {
  await server.stop();
});

test('完整生命周期：发起 -> 分段写入 -> 查询进度 -> 发布 -> 按名/按版本读取', async () => {
  const name = 'micro/slide-A.tif';
  const data = Buffer.concat([pattern(1000, 1), pattern(2000, 2), pattern(500, 3)]);

  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: data.length } });
  assert.equal(init.status, 201);
  const uploadId = init.json.uploadId;

  const s1 = await putSegment(base(), uploadId, 0, data.subarray(0, 1000));
  assert.equal(s1.status, 200);
  assert.equal(s1.json.confirmedLength, 1000);

  const s2 = await putSegment(base(), uploadId, 1000, data.subarray(1000, 3000));
  assert.equal(s2.status, 200);
  assert.equal(s2.json.confirmedLength, 3000);

  const s3 = await putSegment(base(), uploadId, 3000, data.subarray(3000));
  assert.equal(s3.status, 200);
  assert.equal(s3.json.confirmedLength, data.length);

  const progress = await api(base(), `/uploads/${uploadId}`);
  assert.equal(progress.status, 200);
  assert.equal(progress.json.confirmedLength, data.length);
  assert.equal(progress.json.totalWritten, data.length);

  const pub = await api(base(), `/uploads/${uploadId}/publish`, { method: 'POST' });
  assert.equal(pub.status, 200);
  assert.equal(pub.json.version, 1);
  assert.equal(pub.json.republished, false);

  // 按名读当前版
  const cur = await download(base(), name);
  assert.equal(cur.status, 200);
  assert.deepEqual(cur.body, data);
  assert.equal(cur.headers.get('x-version'), '1');
  assert.equal(cur.headers.get('x-content-sha256'), sha256(data));

  // 按版本号读
  const v1 = await download(base(), name, 1);
  assert.equal(v1.status, 200);
  assert.deepEqual(v1.body, data);
});

test('重发同一片段：内容一致返回原确认；内容出入报 409', async () => {
  const name = 'obj-resend';
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 100 } });
  const id = init.json.uploadId;

  const chunk = pattern(100, 7);
  const first = await putSegment(base(), id, 0, chunk);
  assert.equal(first.status, 200);

  const again = await putSegment(base(), id, 0, chunk);
  assert.equal(again.status, 200);
  assert.equal(again.json.sha256, first.json.sha256);

  const different = Buffer.from(chunk);
  different[0] ^= 0xff;
  const bad = await putSegment(base(), id, 0, different);
  assert.equal(bad.status, 409);
});

test('重叠片段报 409，超声明长度报 409', async () => {
  const name = 'obj-overlap';
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 100 } });
  const id = init.json.uploadId;

  await putSegment(base(), id, 0, pattern(60, 1));
  const overlap = await putSegment(base(), id, 50, pattern(20, 2));
  assert.equal(overlap.status, 409);

  const overflow = await putSegment(base(), id, 90, pattern(20, 3));
  assert.equal(overflow.status, 409);
});

test('不完整上传不能发布；取消后不可再写', async () => {
  const name = 'obj-incomplete';
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 100 } });
  const id = init.json.uploadId;
  await putSegment(base(), id, 0, pattern(40, 1));

  const pub = await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  assert.equal(pub.status, 409);

  const cancel = await api(base(), `/uploads/${id}/cancel`, { method: 'POST' });
  assert.equal(cancel.status, 200);
  // 取消幂等
  const cancelAgain = await api(base(), `/uploads/${id}/cancel`, { method: 'POST' });
  assert.equal(cancelAgain.status, 200);

  const write = await putSegment(base(), id, 40, pattern(60, 2));
  assert.equal(write.status, 409);
});

test('支持零长度对象的上传与发布', async () => {
  const name = 'obj-empty';
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 0 } });
  const id = init.json.uploadId;
  const pub = await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  assert.equal(pub.status, 200);
  const got = await download(base(), name);
  assert.equal(got.status, 200);
  assert.equal(got.body.length, 0);
});

test('参数非法返回 400，未知对象返回 404', async () => {
  const bad1 = await api(base(), '/uploads', { method: 'POST', body: { name: '', declaredLength: 10 } });
  assert.equal(bad1.status, 400);
  const bad2 = await api(base(), '/uploads', { method: 'POST', body: { name: 'x', declaredLength: -1 } });
  assert.equal(bad2.status, 400);

  const missing = await download(base(), 'no-such-object');
  assert.equal(missing.status, 404);
});
