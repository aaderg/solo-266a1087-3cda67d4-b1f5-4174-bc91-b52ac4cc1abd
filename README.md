# BSON 1.1 持久卷归档服务

Python 3.11 标准库实现的持久化 `.bson` 归档 HTTP API。面向「合入 BSON 1.1
备份并脱敏」场景：不经过 JSON 中转，因此 **int32/int64 位宽、二进制子类型、
字段键序与原始字节全部保留**；流式解析与落盘使坏流/超长流不会撑爆内存；
不可变版本段 + 快照钉选 + 压实回收保证慢导出期间并发写/删/压实不断流，
`kill -9` 重启后已回执状态与版号连续。

## 启动（Docker Compose，推荐）

```bash
docker compose up --build -d
docker compose ps
curl -s http://localhost:8080/healthz
curl -s http://localhost:8080/api/v1/info
```

- 服务监听容器内 `8080`，宿主机映射 `8080`（可用 `HOST_PORT=xxxx` 覆盖）。
- 数据保存在命名卷 `bson-archive-data`（容器内 `/data`），删除容器不丢数据。
- 健康检查：`GET /healthz`。
- 构建仅使用 `python:3.11-slim`，**无第三方依赖、无需 pip 安装**。

修改端口/限制（`docker-compose.yml` 的 `environment`）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `DATA_DIR` | `/data` | 持久卷根目录 |
| `HOST` | `0.0.0.0` | 监听地址 |
| `LISTEN_PORTS` / `PORT` | `8080` | 监听端口（逗号分隔可多端口） |
| `MAX_DOC_BYTES` | `16777216` | 单文档声明/实际长度上限（16 MiB） |
| `MAX_DEPTH` | `64` | 子文档嵌套深度上限（顶层为 0） |
| `COMPACT_EVERY` | `24` | 每多少个提交版本触发一次后台压实 |
| `MAINT_INTERVAL_SECONDS` | `2` | 维护/GC 线程轮询间隔 |

本地直接运行（无需 Docker，Python ≥ 3.11）：

```bash
DATA_DIR=./.data LISTEN_PORTS=8080 python3 -m bsonarchive.server
```

## API 概览

所有响应为 JSON（导出与单文档读取除外，它们返回原始 `application/bson`）。
`/api/v1` 前缀与不带前缀、`/api` 前缀的别名均可使用（如 `/stats`、
`/api/stats`、`/api/v1/stats` 等价）。浏览器打开 `http://localhost:8080/`
有中文交互说明页。

### 单号（幂等键）

写请求（上传、删字段）必须/建议携带单号，支持三种传递方式：

- 请求头 `X-Request-Id`（兼容 `X-Request-No`、`Request-Id`、
  `Idempotency-Key`、`X-Idempotency-Key`、`X-Ticket`）；
- 查询参数 `?request_id=...`（兼容 `request_no`、`ticket`、
  `idempotency_key` 等）；
- JSON 体中的 `request_id` 字段（删除/信封接口）。

语义：

- 同一单号 + **完全相同的请求字节**重交：返回首次提交的**原递增版号**，
  响应 `"idempotent": true`，不产生新版本、不改状态；
- 同一单号 + 不同载荷：`409 request_id_conflict`，响应附 `original_version`；
- 不带单号时服务端生成 `srv-<uuid>` 并在响应中回传（`ticket_generated`），
  客户端可用该单号继续做幂等重交。

### 端点

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/healthz` | 存活探针（含当前版号） |
| GET | `/api/v1/info` | 限制、允许类型码、单号约定、端点清单 |
| GET | `/api/v1/stats` | `version`、`documents`、`live_bytes`、`volume_bytes`、压实/钉选状态与预算判定 |
| POST/PUT | `/api/v1/bson` | 原始 BSON 流整批上传（也接受 `/upload`、`/write`、`/import` 等别名；JSON base64 信封见下） |
| GET | `/api/v1/export[.bson]` | 流式导出锁定起始版的全部文档原始字节；`?version=N` 尝试导出指定版（已压实回收则 409）。加 `?path=a.b.c`（及可选闭区间 `min`/`max`）改为**按索引值区间**导出 |
| POST | `/api/v1/indexes` | 按非 `_id` 点路径 `path` 与 `type` 建持久二级索引（单号幂等，不改版号） |
| GET | `/api/v1/indexes` | 列出索引（path、type、条目数、构建版本） |
| DELETE | `/api/v1/indexes?path=a.b.c` | 按 path 删除索引（不存在 404） |
| GET | `/api/v1/documents` | 文档清单（`_id`、字节数、所在段文件） |
| GET | `/api/v1/documents/{_id}` | 取单篇文档的原始 BSON |
| POST | `/api/v1/delete` | JSON 批量点路径删字段 |
| DELETE | `/api/v1/documents/{_id}/fields?path=a.b.c` | 单文档点路径删字段（也支持 JSON 体 `{"path":"..."}`） |
| POST | `/api/v1/compact` | 压实 + GC；默认同步完成并返回最新 stats；`?async=1` 后台调度（202） |
| GET | `/api/v1/compact` | 压实状态 |
| GET | `/api/v1/receipts/{ticket}` | 查单号回执（版号、种类、载荷 SHA-256、条目） |
| GET | `/samples/{name}` | 读取仓库附带样本（`nested_valid.bson`、`malformed/*.bson`、`MANIFEST.json`） |

#### 上传

请求体是**拼接的 BSON 文档流**（一个请求可含多篇文档，即一次备份/一批）。
Content-Type 建议 `application/bson`。也支持 JSON 信封
`POST /api/v1/upload`：

```json
{"request_id":"T-1","bson_base64":"<base64 的 BSON 流>"}
```

校验白名单（严格按任务要求）：

- `0x02` 字符串（严格 UTF-8、含 `0x00` 结尾）
- `0x03` 子文档（递归，受深度限制）
- `0x05` 二进制（保留 length 与 **subtype** 字节）
- `0x08` 布尔（值必须是 `0x00/0x01`）
- `0x10` int32、`0x12` int64（宽度原样保留；普通整数按范围自动选宽）

其余类型（double `0x01`、array `0x04`、ObjectId、datetime、regex 等）一律
`unsupported_type` 拒收。顶层必须有非空字符串 `_id`。

批内同一 `_id` 出现多次时**取最后一条**；跨请求同 `_id` 整文档覆盖。

成功响应：

```json
{"ok":true,"request_id":"T-1","version":1,"kind":"write",
 "idempotent":false,"documents_in_batch":3,"distinct_ids":3,
 "documents_total":3,"live_bytes":1610,"body_sha256":"..."}
```

#### 二级索引与区间导出

在**非 `_id`** 点路径上建立持久索引，用于按字段值区间快速导出，避免全库扫描：

```bash
# 建索引（单号幂等；同号同参回原结果，异参 409；同 path 异 type 重建 409）
curl -X POST http://localhost:8080/api/v1/indexes \
  -H 'Content-Type: application/json' -H 'X-Request-Id: IDX-1' \
  -d '{"path":"meta.level1.value","type":"int"}'

# 列索引（path / type / 条目数 / 构建版本）与删除
curl -s http://localhost:8080/api/v1/indexes
curl -X DELETE 'http://localhost:8080/api/v1/indexes?path=meta.level1.value'

# 按值区间导出（闭区间，min / max 均可省略；按值、再按 _id 升序）
curl -s -D - -o part.bson \
  'http://localhost:8080/api/v1/export?path=meta.level1.value&min=10&max=20'
```

- `type` 仅 `int` 与 `string`：
  - `int`：int32 与 int64 **合排**为同一有符号数值序（负值、跨位宽正确）；
  - `string`：按严格 UTF-8 **字节序**（即 Unicode 码点序）。
- **缺路径或类型不符的文档不入索引**：路径不存在、中间段不是子文档、或值
  不是该类型（如 int 索引遇到字符串）时跳过；这些文档不会出现在区间导出中。
- **同步更新**：跨请求覆盖某文档、删除该路径字段、删除其祖先文档（重写去掉
  整个子文档）都会在同一提交内更新索引；压实不改变索引语义。
- 建索引**不改版号**；在同一单号同参重交返回原始结果（`idempotent: true`），
  异参或同 path 异 type 返回 `409`；坏参数（空 path、空段、`_id`、未知
  type）返回 `400 bad_index_path` / `bad_index_type`。
- 建索引与慢导出期间**并发写/删/压实及删索引不断流**：构建扫描钉选的不可变
  快照，构建期到达的提交在其封存前增量并入；建成结果**包含构建期提交**。
- **崩溃恢复**：定义文件仅在条目文件 (`indexes/iNNNNNNNNNN.e00000.bin`) 落盘
  并 fsync 后原子封存；`kill -9` 中断的半途构建（无定义文件的孤儿条目）重启
  时清除；已建索引与单号回执保留，后续写入继续增量维护，版号续增。
- 区间导出锁定**起始版**（响应头 `X-Export-Version`）；正文按索引值、`_id`
  升序流式输出原始 BSON 字节。响应头 `X-Read-Bytes` 报告为本次导出**实际
  读取的数据字节数**，恒 `≤` 命中文档长度之和（无索引全库导出时等于活字节）。
- 未建索引的 `path` → `404 index_not_found`；`min`/`max` 非整数或 `min > max`
  → `400 bad_index_bound`。

#### 点路径删字段
```bash
curl -X POST http://localhost:8080/api/v1/delete \
  -H 'Content-Type: application/json' -H 'X-Request-Id: D-1' \
  -d '{"operations":[{"_id":"root-001","path":"meta.level1.level2.value"}]}'
```

- 路径以 `.` 分段；禁止删除顶层 `_id`（`400 forbidden_top_level_id_delete`）。
- 字段不存在 → `400 field_not_found`；中间段不是子文档 →
  `400 path_segment_not_document`；目标 `_id` 不存在 → `404 document_not_found`
  （带 `op_index`）。
- 整批原子：任一条失败则全部不提交、版号不增、原态不变。
- 重写采用**字节拼接**：被删元素的类型字节、键、其余值字节与所有保留字段
  的原始字节逐字节不动，键序不变；仅移除目标元素跨度，并重算被编辑文档及
  每个受影响嵌套祖先的总长前缀。

#### 错误格式

所有拒收返回 4xx/5xx JSON：

```json
{"ok":false,"error":"duplicate_key","code":"duplicate_key",
 "reason":"duplicate BSON key 'a' ...","offset":25}
```

`offset` 是相对请求流（样本文件）起始的零基字节偏移；校验类错误整批拒收、
不改原态，服务进程继续存活（每连接一线程，异常被捕获并返回 500 JSON）。

错误码：`empty_stream`、`unsupported_type`、`bad_boolean`、`bad_utf8`、
`missing_terminator`、`duplicate_key`、`missing_id`、`empty_id`、
`bad_id_type`、`truncated`、`document_too_large`、`depth_exceeded`、
`bad_document_length`、`bad_string_length`、`length_mismatch`、
`bad_dot_path`、`field_not_found`、`path_segment_not_document`、
`forbidden_top_level_id_delete`、`request_id_conflict`、`document_not_found`、
`version_unavailable`、`index_exists`、`index_type_conflict`、
`index_not_found`、`index_building`、`bad_index_path`、`bad_index_type`、
`bad_index_bound`。

## 一致性与存储设计

```
/data
├── tmp/                 # 上传落盘暂存 / 删除重写暂存 / 压实临时文件（原子 rename）
├── segments/vNNNNNNNNNN.bson   # 每个提交版本的不可变增量段（写入的获胜文档原始字节）
├── compact/cGGGGGGGGGG.bson    # 压实后的全量活态文件（每 _id 一份最新原文字节）
├── indexes/
│   ├── iNNNNNNNNNN.json        # 索引定义（path/type/version/request_id/fingerprint）
│   └── iNNNNNNNNNN.e00000.bin  # 封存的排序条目：(key, _id)，构建后不再变
└── meta/
    ├── vNNNNNNNNNN.json # 版本提交记录 = 单号回执（ticket/sha256/entries/结果）
    └── cGGGGGGGGGG.json # 压实清单（generation/version/entries/live_bytes）
```

1. **写入持久化**：请求体先以 64 KiB 块流式落 `tmp/` 并算 SHA-256；
   解析校验通过后，在状态锁内分配递增版号，`rename` 为 `segments/vN.bson`，
   fsync 文件与目录，再原子写 `meta/vN.json` 并 fsync，最后更新内存索引。
   响应在所有 fsync 之后发出 → 已回执态在 `kill -9`/掉电后不丢。
2. **重启恢复**：取最新压实清单为基线，再按版本号重放其后的 `vN.json`
   条目重建 `_id -> Loc(file,offset,length)`；单号回执从全部 `vN.json`
   加载；版号取最大提交号，**只增不复用**；清理 `tmp/` 残留。
3. **导出钉版本**：导出开始时在锁内复制当前索引（或重放指定版），得到
   排序的 `(_id, Loc)` 列表，并对所有引用的不可变数据文件加引用计数钉。
   响应头 `X-Export-Version` 即锁定版；正文按 `Content-Length` 分块流式
   写出。并发写只新增版本段、改内存索引；压实只切换索引到新 compact 文件；
   GC 跳过仍被钉选的文件。导出结束释放钉。因此慢导出期间写/删/压实不断流、
   正文与起始版逐字节一致。
4. **压实与盘占**：压实把当前全部活文档原文顺序写入 `compact/cG.bson`，
   写清单后在锁内切换索引，并重放压实期间到达的尾部提交；随后 GC 删除
   索引不可达且无钉的 `segments/v*.bson` 与旧 `compact/c*.bson`。
   维护线程每 2 秒做一次无锁可达性 GC，并在版数达到 `COMPACT_EVERY` 或
   卷字节超过 `1.5×live + 2MiB` 时后台压实；`POST /compact` 可同步触发。
   排空（含导出钉释放）后卷内数据 ≈ `live_bytes` 加小型 JSON 元数据，
   满足 `volume_bytes ≤ 1.2 × live_bytes + 2 MiB`（`/stats` 的
   `disk_budget.within_budget` 实时判定）。
5. **索引一致性**：每个索引维护排序的 `(key, _id)` 列表，键为点路径值的
   可排序编码（int 为 8 字节无符号化补码，string 为 UTF-8 字节）。写入/删除
   在提交锁内就地更新所有已建索引，故索引进度与文档版号同源；索引定义文件
   记录构建时的版号水位，重启时据此重放更新的提交（最终字节取自恢复后的
   活态索引，即使原始段已被压实回收也正确）。索引条目文件与定义文件都
   fsync 后原子封存：中断构建无定义文件、重启清理其孤儿条目文件，不会暴露
   半成品；已建索引不参与版号，重建索引复用原单号幂等。
6. **内存有界**：BSON 解析器使用固定小缓冲，绝不按声明长度预分配；
   长度前缀先与单文档上限/父文档边界校验；请求体与大批量不进内存；
   删除重写一次只持有一篇文档（≤ `MAX_DOC_BYTES`）；导出 64 KiB 分块。
   自测中连续上传 96 MB / 12000 篇文档后服务 RSS 约 32 MiB，且不随总量
   线性增长；声明 2 GiB 长度的畸形头在偏移 0 立即拒绝。

## 样本

- `samples/nested_valid.bson`：3 篇拼接文档，含深层嵌套（4 层）、全部允许
  类型、int32/int64 位宽对照（含小值以 int64 编码）、多种二进制 subtype
  （0x00/0x04/0x05/0x80）、布尔、非 ASCII UTF-8。
- `samples/deep_at_limit.bson`：恰好 `MAX_DEPTH=64` 层嵌套（应接受）。
- `samples/malformed/*.bson`：15 个畸形/边界样本，覆盖空流、坏类型
  （double）、坏布尔字节、键/值坏 UTF-8、缺 0x00 结尾、同层重键、
  缺 `_id`、空 `_id`、`_id` 类型错、越界截断、声明超长、非法长度、
  超深嵌套、第二批文档畸形（偏移为流内绝对偏移）。
- `samples/MANIFEST.json`：由 `tools/make_samples.py` 用本仓库 codec
  实际校验生成，记录每个样本期望的 `code` 与 `offset`。

重新生成：

```bash
python3 -I tools/make_samples.py
```

## 自测

```bash
python3 -I tools/selftest.py
```

约 2–3 分钟，全部使用标准库，覆盖：

1. 功能/单号幂等/冲突/别名/JSON 信封；
2. 15 个畸形样本的状态码、错误码、偏移与 MANIFEST 一致，整批拒收且
   version/docs/receipts 不变；
3. 同批末条胜出、跨请求覆盖、点路径删除的字节级保留审计（类型码、键序、
   原始跨度、嵌套长度重算）、原子批失败；
4. 导出字节与上传逐字节相同；导出回灌空仓后再导出逐字节一致；
5. 慢速导出（16 KiB 读取 + 节流）期间 12 并发写、批量删、两次压实，
   导出正文与起始版快照**逐字节相同**；排空压实后盘占预算；
6. 40 次覆盖产生的垃圾段在压实后全部回收且满足 1.2×+2MiB；
7. 3 轮 `kill -9`（进程组 SIGKILL）+ 同卷重启：版号续增、旧单号原样
   重交回原版号、压实边界恢复、删除持久；
8. 96 MB / 12000 文档流式上传的 RSS 边界与声明超长攻击；在该大仓上建索引
   的额外内存有界（不随仓长线性增长）；
9. 二级索引：建/列/删、单号幂等与坏参 400、int 合排与 string UTF-8 序、
   闭区间/开区间与 `X-Read-Bytes ≤ 命中长`、覆盖/删字段/删祖先文档的增量
   维护、`kill -9` 重启后索引与回执保留、孤儿半途构建清理；
10. 路由别名、样本 HTTP 读取、路径穿越拦截、回执查询。

最近一次在最终代码上连续运行的结果：**`CHECKS: 188  FAILURES: 0 — ALL SELF-TESTS PASSED`**
（含 3 轮 SIGKILL 重启、96 MB 流式内存、索引构建期并发写/压实、索引持久化
与半途构建清理、并发钉选一致性与盘占预算）。

## 目录

```
bsonarchive/
  bson.py      # BSON 1.1 流式校验解析器、字节拼接点路径删除、点路径查找、writer/decoder
  store.py     # 持久化 MVCC 段存储、钉选快照、压实/GC、恢复、回执、二级索引
  server.py    # ThreadingHTTPServer + 路由 + 流式上传/导出
  config.py    # 环境变量配置
tools/
  make_samples.py  # 生成样本与 MANIFEST
  selftest.py      # 端到端自测
samples/           # 嵌套有效样本 + 畸形样本 + MANIFEST
Dockerfile  docker-compose.yml  .dockerignore
```
