import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { api, download, openSlowReadStream, pattern, putSegment, sha256, startServer, type TestServer } from './helpers.js';

let server: TestServer;
const base = (): string => server.url;

const QUOTA = 8 * 1024 * 1024;

before(async () => {
  server = await startServer(QUOTA);
});
after(async () => {
  await server.stop();
});

test('分块传输编码（chunked）流式上传，无 Content-Length 也可写入', async () => {
  const name = 'stream/chunked.tif';
  const data = pattern(200_000, 13);
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: data.length } });
  const id = init.json.uploadId;

  // 把数据切成小块用 Readable 推送，且不带 content-length
  const chunks: Buffer[] = [];
  for (let off = 0; off < data.length; off += 4096) {
    chunks.push(data.subarray(off, off + 4096));
  }
  const stream = Readable.from(chunks.map((c) => new Uint8Array(c)));

  // 流式 body 且不提供 content-length：undici 自动采用 chunked 传输编码。
  const res = await fetch(
    `${base()}/uploads/${id}/segments?offset=0`,
    {
      method: 'PUT',
      headers: { 'content-type': 'application/octet-stream' },
      body: stream,
      duplex: 'half',
    } as RequestInit,
  );
  assert.equal(res.status, 200);
  const json = (await res.json()) as { length: number };
  assert.equal(json.length, data.length);

  await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  const got = await download(base(), name);
  assert.deepEqual(got.body, data);
  assert.equal(got.headers.get('x-content-sha256'), sha256(data));
});

test('慢速背压上传：生产端分多次延迟推送，服务端完整接收', async () => {
  const name = 'stream/slow.tif';
  const total = 300_000;
  const data = pattern(total, 21);
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: total } });
  const id = init.json.uploadId;

  const slow = new Readable({
    construct(cb) {
      let off = 0;
      const pushNext = (): void => {
        if (off >= total) {
          this.push(null);
          cb();
          return;
        }
        const size = Math.min(16_384, total - off);
        this.push(new Uint8Array(data.subarray(off, off + size)));
        off += size;
        setTimeout(pushNext, 2);
      };
      pushNext();
    },
    read() {},
  });

  const res = await fetch(
    `${base()}/uploads/${id}/segments?offset=0`,
    {
      method: 'PUT',
      body: slow,
      duplex: 'half',
    } as RequestInit,
  );
  assert.equal(res.status, 200);
  await res.json();

  await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  const got = await download(base(), name);
  assert.equal(got.body.length, total);
  assert.deepEqual(got.body, data);
});

test('分段乱序写入后进度只统计连续前缀，补齐后可发布', async () => {
  const name = 'stream/order';
  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: 900 } });
  const id = init.json.uploadId;

  await putSegment(base(), id, 300, pattern(300, 2));
  let p = await api(base(), `/uploads/${id}`);
  assert.equal(p.json.confirmedLength, 0); // 前缀未覆盖
  assert.equal(p.json.totalWritten, 300);

  await putSegment(base(), id, 600, pattern(300, 3));
  p = await api(base(), `/uploads/${id}`);
  assert.equal(p.json.confirmedLength, 0);

  await putSegment(base(), id, 0, pattern(300, 1));
  p = await api(base(), `/uploads/${id}`);
  assert.equal(p.json.confirmedLength, 900);

  const pub = await api(base(), `/uploads/${id}/publish`, { method: 'POST' });
  assert.equal(pub.status, 200);
  const got = await download(base(), name);
  assert.deepEqual(got.body, Buffer.concat([pattern(300, 1), pattern(300, 2), pattern(300, 3)]));
});

test('删除进行中的读取：已开始的读取读完，新请求立即失败，读完后空间才复用', async () => {
  const name = 'stream/delete-in-flight';
  const size = 512 * 1024;
  const data = pattern(size, 31);

  // 记录配额基线（共享服务器上其他用例对象的占用与本用例无关，只看差值）
  const before = (await api(base(), '/health')).json.quota.payload;

  const init = await api(base(), '/uploads', { method: 'POST', body: { name, declaredLength: size } });
  await putSegment(base(), init.json.uploadId, 0, data);
  await api(base(), `/uploads/${init.json.uploadId}/publish`, { method: 'POST' });
  const published = (await api(base(), '/health')).json.quota.payload;
  assert.equal(published, before + size);

  // 打开「慢速读取」：服务端按固定间隔逐块推送，读取会持续足够久。
  // 收到响应头即表示服务端读引用已登记；消费一块后暂停，让读取保持进行中。
  const slow = await openSlowReadStream(base(), name, 30);
  assert.equal(slow.status, 200);
  const firstChunk = await slow.readChunk();
  assert.ok(firstChunk && firstChunk.length > 0);
  // 流已暂停；服务端仍在慢速推送，读引用确定保持
  await new Promise((r) => setTimeout(r, 50));

  // 读取进行中删除：返回 pending（空间暂不释放）
  const del = await api(base(), `/meta/${encodeURIComponent(name)}?version=1`, { method: 'DELETE' });
  assert.equal(del.status, 200);
  assert.equal(del.json.state, 'pending');

  // 新请求立即读不到（deleting 标记生效）
  const newReq = await download(base(), name, 1);
  assert.equal(newReq.status, 410);

  // 配额尚未释放（在读引用持有），仍等于发布后的占用
  assert.equal((await api(base(), '/health')).json.quota.payload, published);

  // 已开始的读取仍可完整读完（逐块消费）
  const chunks: Buffer[] = [firstChunk];
  for (;;) {
    const part = await slow.readChunk();
    if (part === null) break;
    chunks.push(part);
  }
  slow.destroy();
  assert.deepEqual(Buffer.concat(chunks), data);

  // 读完且流关闭后，本对象占用的 size 字节被回收：轮询等待 finalize 完成
  let finalPayload = (await api(base(), '/health')).json.quota.payload;
  for (let i = 0; i < 50 && finalPayload !== before; i++) {
    await new Promise((r) => setTimeout(r, 20));
    finalPayload = (await api(base(), '/health')).json.quota.payload;
  }
  assert.equal(finalPayload, before);
});
