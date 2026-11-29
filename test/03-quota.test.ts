import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { api, download, pattern, putSegment, startServer, type TestServer } from './helpers.js';

let server: TestServer;
const base = (): string => server.url;

const QUOTA = 10000;

before(async () => {
  server = await startServer(QUOTA);
});
after(async () => {
  await server.stop();
});

test('发起即按声明长度预留，额度不足拒绝发起（507）', async () => {
  const ok = await api(base(), '/uploads', { method: 'POST', body: { name: 'q1', declaredLength: 6000 } });
  assert.equal(ok.status, 201);

  let health = await api(base(), '/health');
  assert.equal(health.json.quota.used, 6000);
  assert.equal(health.json.quota.reserved, 6000);
  assert.equal(health.json.quota.payload, 0);

  const rejected = await api(base(), '/uploads', { method: 'POST', body: { name: 'q2', declaredLength: 5000 } });
  assert.equal(rejected.status, 507);

  // 写入片段：预留转载荷，总额不变
  await putSegment(base(), ok.json.uploadId, 0, pattern(2000, 1));
  health = await api(base(), '/health');
  assert.equal(health.json.quota.payload, 2000);
  assert.equal(health.json.quota.reserved, 4000);
  assert.equal(health.json.quota.used, 6000);

  // 自清理：取消后额度全部归还
  await api(base(), `/uploads/${ok.json.uploadId}/cancel`, { method: 'POST' });
  health = await api(base(), '/health');
  assert.equal(health.json.quota.used, 0);
});

test('取消回收载荷与剩余预留后空间可再次分配', async () => {
  const init = await api(base(), '/uploads', { method: 'POST', body: { name: 'q-cancel', declaredLength: 3000 } });
  assert.equal(init.status, 201);
  const id = init.json.uploadId;
  await putSegment(base(), id, 0, pattern(1000, 3));

  const before = (await api(base(), '/health')).json.quota;
  await api(base(), `/uploads/${id}/cancel`, { method: 'POST' });
  const afterQuota = (await api(base(), '/health')).json.quota;
  assert.equal(afterQuota.used, before.used - 3000);

  // 回收后同额度的新上传可以获准
  const again = await api(base(), '/uploads', { method: 'POST', body: { name: 'q-cancel-2', declaredLength: 3000 } });
  assert.equal(again.status, 201);
  await api(base(), `/uploads/${again.json.uploadId}/cancel`, { method: 'POST' });
});

test('额度用满时已获准上传仍能发布；发布后保留旧版继续占额', async () => {
  // 前置条件：前两个用例均已自清理，可用额度回到初始值
  const init = await api(base(), '/uploads', { method: 'POST', body: { name: 'q-full', declaredLength: QUOTA } });
  assert.equal(init.status, 201);
  const id = init.json.uploadId;

  const health0 = await api(base(), '/health');
  assert.equal(health0.json.quota.available, 0);

  // 额度已用满：新发起被拒
  const rejected = await api(base(), '/uploads', { method: 'POST', body: { name: 'q-full-other', declaredLength: 1 } });
  assert.equal(rejected.status, 507);

  // 分段写满（多段）
  const chunk = 2500;
  for (let off = 0; off < QUOTA; off += chunk) {
    const size = Math.min(chunk, QUOTA - off);
    const r = await putSegment(base(), id, off, pattern(size, off));
    assert.equal(r.status, 200);
  }
  const pub = await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  assert.equal(pub.status, 200);

  const health1 = await api(base(), '/health');
  assert.equal(health1.json.quota.payload, QUOTA);
  assert.equal(health1.json.quota.reserved, 0);

  // 已发布版本可读
  const got = await download(base(), 'q-full');
  assert.equal(got.status, 200);
  assert.equal(got.body.length, QUOTA);
});

test('删除旧版：新请求读不到，空间释放后可重新分配', async () => {
  // 若上一用例因任何原因未留下版本，这里自建一个占满额度的版本，保证用例独立
  const infoBefore = await api(base(), `/meta/${encodeURIComponent('q-full')}`);
  if (infoBefore.status !== 200) {
    const init = await api(base(), '/uploads', { method: 'POST', body: { name: 'q-full', declaredLength: QUOTA } });
    const chunk = 2500;
    for (let off = 0; off < QUOTA; off += chunk) {
      const size = Math.min(chunk, QUOTA - off);
      await putSegment(base(), init.json.uploadId, off, pattern(size, off));
    }
    const pub = await api(base(), `/uploads/${init.json.uploadId}/publish`, { method: 'POST' });
    assert.equal(pub.status, 200);
  }

  const del = await api(base(), `/meta/${encodeURIComponent('q-full')}?version=1`, { method: 'DELETE' });
  assert.equal(del.status, 200);
  assert.equal(del.json.state, 'released');

  // 新请求读不到：无读者时删除已完成，版本条目移除 -> 404
  const goneRes = await download(base(), 'q-full', 1);
  assert.equal(goneRes.status, 404);
  const cur = await download(base(), 'q-full');
  assert.equal(cur.status, 404);

  const health = await api(base(), '/health');
  assert.equal(health.json.quota.payload, 0);
  assert.equal(health.json.quota.available, QUOTA);

  // 空间真正复用
  const realloc = await api(base(), '/uploads', { method: 'POST', body: { name: 'q-reuse', declaredLength: QUOTA } });
  assert.equal(realloc.status, 201);
  await api(base(), `/uploads/${realloc.json.uploadId}/cancel`, { method: 'POST' });
});

test('删除当前版后旧版仍保留，当前指针清空', async () => {
  const name = 'q-versions';
  const init1 = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 1000 } });
  await putSegment(base(), init1.json.uploadId, 0, pattern(1000, 1));
  await api(base(), `/uploads/${init1.json.uploadId}/publish`, { method: 'POST' });

  const init2 = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 1000 } });
  await putSegment(base(), init2.json.uploadId, 0, pattern(1000, 2));
  await api(base(), `/uploads/${init2.json.uploadId}/publish`, { method: 'POST' });

  // 删除当前版 v2
  const del = await api(base(), `/meta/${encodeURIComponent(name)}?version=2`, { method: 'DELETE' });
  assert.equal(del.status, 200);

  const info = await api(base(), `/meta/${encodeURIComponent(name)}`);
  assert.equal(info.json.current, null);
  assert.deepEqual(info.json.versions.map((v: { version: number }) => v.version), [1]);

  // 按名读当前版 -> 无当前版 404；v1 仍可读
  assert.equal((await download(base(), name)).status, 404);
  assert.equal((await download(base(), name, 1)).status, 200);

  // 自清理：删除 v1 归还额度
  await api(base(), `/meta/${encodeURIComponent(name)}?version=1`, { method: 'DELETE' });
});
