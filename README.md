# 本机 HTTP 对象存储

面向显微成像工位的本机对象存储。采集机按对象名 + 声明长度发起上传，可分段写入、
查询已确认进度、取消未完成上传；只有完整上传发布后才切换当前版本并返回版本号。
支持同名并行上传、断点续传、旧版本保留读取、全局限额管控与强制 kill 后的崩溃恢复。

- 语言/运行时：TypeScript + Node.js（仅用 Node 内置模块，无生产期第三方依赖）
- 传输：HTTP/1.1，上传下载全程流式
- 持久化：纯文件 + 一份原子写入的 JSON 清单（`manifest.json`）

---

## 1. 启动

### 依赖安装

```bash
npm install
```

### 直接运行（开发模式，tsx 直跑 TS）

```bash
npm start -- --port 8080 --data-dir ./data --quota-bytes 1073741824
```

### 编译后运行

```bash
npm run build
node dist/src/index.js --port 8080 --data-dir ./data --quota-bytes 1073741824
```

### 命令行参数

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `--port` | `8080` | 监听端口；传 `0` 由操作系统分配（启动日志打印实际端口） |
| `--data-dir` | `./data` | 数据目录，不存在会自动创建 |
| `--quota-bytes` | `1073741824`（1 GiB） | 全局限额（字节），所有上传共用 |

启动成功输出：

```
对象存储已启动: port=8080 data-dir=./data quota=1073741824 字节
配额快照: {"limit":...,"payload":...,"reserved":...,"tempCopy":...,"used":...,"available":...}
```

收到 `SIGINT`/`SIGTERM` 会先断开空闲连接再关闭 HTTP 服务后退出。

---

## 2. 一条命令跑测试

```bash
npm test
```

该命令先做 TypeScript 类型检查（`tsc --noEmit`），再用 Node 内置测试运行器执行
`test/` 下全部用例。自带数据、自起服务、自动清理，在本机约 **2–4 秒**跑完（要求 80 秒内），
结束后输出 TAP 风格的可读结果，例如：

```
# tests 23
# pass 23
# fail 0
# duration_ms 2179
```

测试覆盖：

- 完整生命周期、片段重发幂等/内容冲突、重叠与超长拒绝、不完整不可发布、零长度对象
- 同名并行上传、并发写片段、重复发布返回原版本号
- 配额预留/转载荷/取消回收、额度用满仍可发布、删除后空间复用
- `SIGKILL` 强杀后重启：进度/预留/版本恢复、孤儿回收、续完未完成的删除回收、重复重启稳定
- chunked 流式上传、慢速背压、乱序写入、读取进行中删除的两阶段回收
- 恢复核验：大段慢核验不阻塞已发布读取/其他会话续传/新上传准入、待核验按声明长度保留额度、
  截断与损坏只撤销受影响片段并可补传发布、发布中断按核验结论续完或回滚

---

## 3. 数据布局

```
<data-dir>/
├── manifest.json            # 唯一权威元数据（原子写：tmp + fsync + rename + 目录 fsync）
├── uploads/
│   └── <uploadId>/
│       └── data             # 该上传的假脱机文件，片段按偏移写入，互不重叠
└── objects/
    └── <encodeURIComponent(name)>/
        └── v<version>       # 已发布版本的不可变载荷（发布即 rename 就位）
```

---

## 4. 接口说明

所有 JSON 接口返回 `application/json`；错误响应统一为
`{"error": "<中文原因>", "status": <码>}`。

### 4.1 健康检查 / 配额视图

```
GET /health
→ 200 {"ok": true, "quota": {limit, payload, reserved, tempCopy, used, available}}
```

配额三科目的含义见第 5 节。

### 4.2 发起上传

```
POST /uploads
Content-Type: application/json

{"name": "cam/slide-A.tif", "declaredLength": 10485760}

→ 201 {"uploadId": "u_...", "name": "...", "declaredLength": 10485760}
→ 507 配额不足；400 参数非法
```

- 按 `declaredLength` 立即预留整份额度；同名对象可反复、并行发起，各自得到独立 `uploadId`。

### 4.3 写入片段（流式）

```
PUT /uploads/<uploadId>/segments?offset=<字节偏移>[&sha256=<可选校验>]
Content-Type: application/octet-stream
Content-Length: <本片字节数>      # 可省略，省略时采用 chunked 传输编码

<本片原始字节流>

→ 200 {"uploadId","offset","length","sha256","confirmedLength"}
→ 409 同 offset 内容出入 / 与已确认片段重叠 / 超出声明长度 / 上传已结束
→ 400 长度或校验不符
```

- 片段可乱序写入；服务端把字节流落到假脱机文件的 `offset` 处，并计算 SHA-256。
- **重发同一 `offset`**：内容完全一致时原样返回上次确认（幂等，不重复记账）；
  内容有出入返回 `409`。
- `confirmedLength` 是从 0 开始连续覆盖到的前缀长度；`GET /uploads/<id>` 还会给出
  `totalWritten`（含已落盘但尚未连成前缀的片段）。
- 片段先写独立临时假脱机文件并 `fsync`，再拷入数据文件偏移，崩溃不会留下半写片段。

### 4.4 查询已确认进度

```
GET /uploads/<uploadId>

→ 200 {"uploadId","name","declaredLength","confirmedLength","totalWritten",
       "state","segments":[{"offset","length","sha256"}...],"version"?}
```

`state` 取值：`active` / `verifying` / `publishing` / `published` / `canceled`。
其中 `verifying` 仅出现在崩溃恢复之后：该上传的片段 SHA-256 正在后台核验，
对它的查询、续写、发布、取消都会等待其**自身**核验结束并以核验结果为准；
其他上传与已发布版本不受影响。

### 4.5 发布

```
POST /uploads/<uploadId>/publish

→ 200 {"uploadId","version": 3, "republished": false}
→ 409 上传不完整 / 已取消
```

- 仅当全部声明字节都已连续确认时才允许发布。
- 发布原子切换该对象的当前版并返回新版本号；**重发已生效的发布请求**返回原版本号，
  且 `republished: true`。
- 发布把上传数据文件原地 `rename` 进对象目录，不产生额外载荷副本，因此额度用满时
  已获准的上传依旧能发布。

### 4.6 取消上传

```
POST /uploads/<uploadId>/cancel

→ 200 {"uploadId","canceled": true}
→ 409 已发布不可取消
```

- 回收该上传占用的全部载荷与剩余预留（合计等于声明长度），删除其假脱机目录。
- 幂等：重复取消返回同样的成功结果。

### 4.7 读取对象（流式）

```
GET /objects/<name>                 # 读当前版
GET /objects/<name>?version=<v>     # 读指定旧版

→ 200，响应头：
    Content-Length、X-Version、X-Content-Sha256、ETag
    响应体为该版本的完整字节流
→ 404 对象/版本不存在；410 版本已删除（删除标记仍在、等待在读引用释放）
```

- 每次读取从头到尾绑定同一个不可变版本文件，期间发布新版本或删除其他版本都不影响本次读取。

### 4.8 版本信息

```
GET /meta/<name>
→ 200 {"name","current": <版本号或 null>,
        "versions":[{"version","size","deleting":false}...]}
```

### 4.9 删除旧版（两阶段）

```
DELETE /meta/<name>?version=<v>

→ 200 {"name","version","state": "pending" | "released"}
```

- 删除标记一旦写入，**新请求立即读不到该版本**；已经开始的读取不受影响，可读到 EOF。
- 没有在读引用时立即释放磁盘并归还配额，返回 `released`；仍有读取在进行时返回
  `pending`，待最后一个读取结束后才真正 `unlink` 并归还配额——空间实际可复用后才会重新分配。

### 4.10 测试专用接口

```
GET /test/slow-read/<name>?delayMs=<毫秒>[&version=<v>]
```

与普通读取返回相同数据，但服务端按固定间隔逐块推送，用于在自动化测试中稳定构造
「读取进行中触发删除」的场景。生产环境如不需要，可在 `src/http.ts` 中删除该路由。

```
GET /test/wait-recovery
```

等待崩溃恢复的全部后台片段核验（含发布续完）结束，返回 `{"ok": true}`，
供自动化测试确定核验完成的时点。生产环境如不需要，可在 `src/http.ts` 中删除该路由。
慢核验节奏另可经环境变量 `LOS_VERIFY_DELAY_MS`（每个哈希块额外延迟毫秒数）调节，仅用于测试。

---

## 5. 配额模型

全局限额（字节），三类占用合计不得超过 `limit`：

| 科目 | 含义 |
| --- | --- |
| `payload` | 已确认写入的载荷：上传假脱机数据 + 已发布版本文件 |
| `reserved` | 获准但尚未写入的预留：`declaredLength − 已确认字节` |
| `tempCopy` | 发布产生的临时载荷副本（本实现用原地 rename，恒为 0；科目保留以覆盖回收/恢复流程） |

关键规则：

- 发起上传即按声明长度全额预留，**额度不足直接拒绝发起（507）**，采集机在传数据前即可判断能否存下。
- 写入片段只做「预留 → 载荷」的科目转移，总额不变。
- 取消/回收按 `declaredLength` 全额释放（已写部分从 payload、剩余部分从 reserved）。
- 发布不申请新空间，所以**额度用满时已获准的上传仍能发布**。
- 删除版本在磁盘文件真正移除后才从 payload 扣减。

---

## 6. 崩溃恢复（进程被强制结束后重启）

`Store.open()` 在启动时执行恢复，无需人工干预。恢复分两个阶段，**慢核验不阻塞服务**：

**阶段一：结构性恢复（同步，快速，完成即开始监听端口）**

1. **扫描 `uploads/`**
   - 清单无记录的孤儿目录、已 `canceled` 的残留：直接删除。
   - 清掉写到一半的 `.spool-*` 临时片段文件。
   - 所有未结束上传（含 `publishing`）一律先标记为 `verifying`，片段 SHA-256 留待后台核验；
     其额度**恢复前后都按声明长度完整保留**（整份计入 `reserved`），因此新上传的准入
     始终基于真实的剩余额度，不会因核验未完成而超发。
2. **扫描 `objects/`**
   - 带 `deleting` 标记或磁盘文件已缺失的版本：启动期无在读引用，立即续完删除回收。
   - 清单无记录的孤儿对象目录直接回收；属于待核验 `publishing` 上传的版本先保留，去留由核验结论决定。
3. **重建配额账**：待核验上传按声明长度全额计入 `reserved`，已发布版本计入 `payload`，
   保证有效预留与已发布版本全部重新纳入额度。

**阶段二：后台逐上传核验（服务已对外可用）**

- 后台扫描逐个核验上传；客户请求访问某个 `verifying` 上传时，会**按需触发该上传自身的核验**
  （单飞去重），不必排队等前面的慢核验——旧会话的大段慢核验卡住，不影响其他会话续传，
  也不影响已发布版本的完整读取。
- 核验用固定 64KiB 缓冲对数据文件**分块流式**重算 SHA-256，额外内存恒定，**不随单段大小增长**。
- 遇到截断或损坏：**只撤销受影响片段的确认**，其余完好片段（含乱序片段）原样保留，
  并重算 `confirmedLength`；缺失部分可补传后再发布完整版本。
- 配额按核验结论调整：完好字节从 `reserved` 转入 `payload`，损坏/截断字节留在 `reserved`
  （补传时再转载荷），总额度占用始终不超过声明长度。
- 处于 `publishing` 的上传在自身核验后续完：数据完整则数据文件就位、转 `published`；
  核验发现不完整则回滚版本分配、退回 `active`，补传后可重新发布。
- 对 `verifying` 上传的进度查询、续写、发布、取消都会等待其自身核验结束，并以核验结果为准。

所有元数据变更都经过「临时文件 + fsync + 原子 rename + 目录 fsync」，
保证清单永远处于完整可读状态，重启不会读到半写元数据。

---

## 7. 并发与一致性要点

- 元数据更新由一把全局互斥锁串行化；同一上传的片段写入另按 `uploadId` 加锁，
  不同上传之间互不阻塞。
- 发布与删除按对象名加锁，固定锁顺序（名锁 → 全局锁），与读取结束的回收回调一致，避免死锁。
- 读引用计数在同一把全局锁内增减并决定是否回收，删除与读取结束之间无竞争窗口。
- 片段区间互不重叠；同 offset 重发走幂等分支，天然容忍断线重连后的重复提交。

## 8. 目录结构

```
src/
├── index.ts    # 启动入口、CLI 参数、信号处理
├── http.ts     # HTTP 路由与流式收发
├── store.ts    # 核心存储：上传/片段/发布/取消/读取/删除/恢复
├── quota.ts    # 配额账
├── types.ts    # 清单与条目类型
├── locking.ts  # 互斥锁
├── errors.ts   # 带状态码的错误
└── fsutil.ts   # 原子写、fsync、哈希等文件工具
test/           # node:test 自动化测试（自带数据、自起服务）
```
