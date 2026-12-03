# 接口说明（API Contract）

适用实现：`example.com/service-pilot/s04`

- HTTP 服务：`cmd/server`（默认 `127.0.0.1:8080`，状态目录默认 `local-state`）
- Go 接口：`package ticket` 的 `Store`（`internal/ticket/ticket.go`），引擎实现为
  `internal/engine.Store`；差分 oracle 为 `internal/refmodel.Store`
- 所有时间字段均为 **Unix 毫秒整数**（`*_unix_milli`）
- 状态（`status`）是**自由字符串**，按精确值筛选；任务样例使用 `open` / `closed`，
  常规生命周期常量定义在 `internal/ticket/ticket.go`（`open`、`pending`、`in_progress`、
  `returned`、`exchanged`、`closed`、`cancelled`、`manual_review` 等）

---

## 1. 领域对象

### Ticket

```json
{
  "id": "J-1",
  "kind": "return",
  "status": "open",
  "customer": "张三",
  "reason": "尺码不符",
  "amount_cent": 1999,
  "created_at_unix_milli": 1761984000000,
  "updated_at_unix_milli": 1761984000000
}
```

| 字段 | 类型 | 约束 |
|---|---|---|
| `id` | string | 必填（创建时可留空由服务生成）；≤128 字节；不含控制字符；首尾不得为空白 |
| `kind` | string | `return`（默认）或 `exchange` |
| `status` | string | 必填，≤64 字节，自由文本 |
| `customer` / `reason` | string | 可选 |
| `amount_cent` | int64 | ≥0 |
| `created_at_unix_milli` | int64 | 创建时缺省取服务时钟 |
| `updated_at_unix_milli` | int64 | 每次 Create（显式给定除外）/Update 由服务时钟盖章；**列表排序键** |

排序规则（全系统唯一）：

```
ORDER BY updated_at_unix_milli DESC, id ASC
```

即更新时间越新越靠前；同一毫秒则按工单 ID 字典序升序（合成数据使用零填充 ID
`TK-0000001`…`TK-0100000`，字典序即数值序）。

---

## 2. 分页与游标语义（核心约定）

### 2.1 第一页建立逻辑快照

`GET /api/v1/tickets` **不带 `cursor`** 时：

1. 读取当前已提交逻辑版本 `V0`（每次成功的 Create/Update/Delete 恰好推进一个版本）；
2. 以 `V0` 为快照版本，按 `status` 筛选、`page_size` 与固定排序读取第一页；
3. 响应中的 `next_cursor` 是一个自包含不透明令牌（base64url JSON），内部固定携带：
   - `v`：快照逻辑版本 `V0`（之后所有页都读这个版本）
   - `st`：状态筛选（`""` 表示未筛选）
   - `ps`：页大小
   - `sort`：固定 `updated_at_desc:id_asc`
   - `hb/bts/bid`：本页最后一行的边界键 `(updated_at, id)`

因此第一页之后，即使发生修改时间变更、跨状态、删除、新增、压缩甚至进程重启，
整条游标链看到的都是 `V0` 时刻的逻辑视图。

### 2.2 后续页沿用第一页参数

带 `cursor` 的请求：游标内的 `status / page_size / sort` 优先；查询串里的
`status`、`page_size` 被忽略（防止客户端中途改筛选/页大小破坏快照一致性）。

游标是**可复用的位置边界标记**，不是一次性令牌：

- 用同一个 `cursor` 调用任意多次，返回**完全相同**的页面（响应体逐字节一致，含 `scan` 计数）；
- 游标 `c`（上一页响应的 `next_cursor`）返回“边界行之后”的下一页；
- 链尾响应 `next_cursor` 为空、`has_more=false`。

> 说明：因此“用同一个游标两次”得到的是该游标所指的同一页（即上一页之后的那一页），
> 这正是 keyset 分页的确定性语义；测试 `TestHTTPCRUDAndCursorFlow`、
> `TestOrderingTieBreakAndCursorChain` 对此有逐字节/深比较断言。

### 2.3 游标过期

保留窗口按**已提交逻辑版本数**计算，配置 `RetainVersions=K`（服务标志 `-retain`，
任务重放使用 `task/replay-cases.json` 的 `historyWindowVersions: 6`）。

压缩在当前版本 `C` 时把水位推进到 `W = C - K + 1`，并只保留 `[W, C]` 窗口所需的
快照与索引记录。游标 pinned 版本 `V < W` 时：

- HTTP：`410 Gone`，错误码 `CURSOR_EXPIRED`；
- Go：`error` 可 `errors.Is(err, ticket.ErrCursorExpired)`；
- 错误消息包含游标版本、最旧保留版本与窗口大小，例如：

```
ticket: cursor snapshot version is outside the retained window:
cursor snapshot v3 was reclaimed; oldest retained v18 (window=6 committed versions)
```

`V >= W` 的游标（含压缩前创建、压缩/重启后使用）必须继续返回与参考模型一致的页面。

### 2.4 列表响应

```json
{
  "items": [ { "id": "TK-0100000", "...": "..." } ],
  "next_cursor": "eyJzIjoxLCJ2IjoxMDAwMDAsInN0IjoiIiwicHMiOjIwLCJzb3J0IjoiLi4uIn0",
  "has_more": true,
  "snapshot_version": 100000,
  "page_size": 20,
  "status": "",
  "sort": "updated_at_desc:id_asc",
  "scan": {
    "entries_examined": 22,
    "index_scope": "all",
    "snapshot_version": 100000,
    "returned": 20
  }
}
```

- `items` 恒为数组（空页为 `[]`，不是 `null`）。
- `has_more` 通过多取 1 行（`page_size+1`）探测，无需额外请求；此时 `next_cursor`
  的边界是**实际返回的最后一行**，多取的那行只计入 `scan.entries_examined`。
- `scan.entries_examined` 是本次请求遍历到的**带版本物理索引记录数**（含边界组与
  快照不可见记录）；跳表定位的 O(log n) 指针遍历不计。该字段是工作量证据，
  客户端不应依赖其具体数值。

---

## 3. HTTP 端点

### 3.1 新增 `POST /api/v1/tickets`

请求体为 `Ticket`/`CreateInput`（字段同上；`id` 可省略由服务生成，
`updated_at_unix_milli`/`created_at_unix_milli` 一般省略由服务盖章，
测试与本地样例可显式给定以保证确定性）。

- `201 Created`：返回创建后的 `Ticket`。
- `400 INVALID_INPUT`：JSON 非法、缺 status、页大小/字段约束不满足。
- `409 ALREADY_EXISTS`：显式 `id` 已存在（删除后可同 ID 重建，见 3.5）。

```powershell
Invoke-RestMethod -Method Post http://127.0.0.1:8080/api/v1/tickets `
  -ContentType 'application/json' `
  -Body '{"id":"J-1","status":"open","customer":"张三","reason":"尺码不符","amount_cent":1999}'
```

### 3.2 列表 `GET /api/v1/tickets`

查询参数：

| 参数 | 说明 |
|---|---|
| `status` | 精确状态筛选；省略或空串 = 全部状态（使用独立的 `all` 有序索引 scope） |
| `page_size` | 1–100，默认 20；仅第一页生效，游标链以游标内值为准 |
| `cursor` | 上一页 `next_cursor`；省略 = 第一页（建立新快照） |

- `200`：`Page`（见 2.4）。
- `400 INVALID_CURSOR`：令牌损坏/结构非法/排序或页大小不受支持。
- `400 INVALID_INPUT`：`page_size` 非整数或越界、状态含控制字符。
- `410 CURSOR_EXPIRED`：快照版本已被压缩回收。

```powershell
# 第一页（稀有状态）
Invoke-RestMethod 'http://127.0.0.1:8080/api/v1/tickets?status=manual_review&page_size=20'
# 翻页（把上一页 next_cursor 原样带上）
Invoke-RestMethod 'http://127.0.0.1:8080/api/v1/tickets?cursor=<next_cursor>'
```

### 3.3 查询单个 `GET /api/v1/tickets/{id}`

返回**当前**（最新已提交版本）工单；不存在 `404 NOT_FOUND`。
注意：历史快照中的旧行只能通过游标链读取，本端点不做版本回放。

### 3.4 修改 `PATCH /api/v1/tickets/{id}`

请求体为部分更新（指针字段，省略即不变）：

```json
{ "status": "closed", "reason": "已退货入库", "amount_cent": 1899 }
```

- 任何成功修改都会把 `updated_at_unix_milli` 刷新为服务时钟（因此排序位置可能变化；
  旧快照游标不受影响）。
- `status` 变化是跨状态移动：旧状态 scope 的该单区间在新版本关闭，新状态 scope
  写入新的版本化索引记录；`all` scope 同样关闭旧区间并插入新键。
- `200` 返回更新后的 `Ticket`；`404 NOT_FOUND`；`400 INVALID_INPUT`。

### 3.5 移除 `DELETE /api/v1/tickets/{id}`

- `200`：`{"id":"J-2","deleted":true,"version":4}`（`version` 是删除提交的逻辑版本）。
- 不存在 → `404 NOT_FOUND`。
- 删除只关闭对应索引区间并写删除帧，不立即物理抹除历史；因此：
  - 旧快照游标仍能读到被删行（直到其版本超出保留窗口）；
  - 之后用**同一 id 重新 Create** 会在新版本产生全新的行区间（新 `Birth`），
    旧版本快照通过版本区间判定永远读不到新数据（ID 复用不串读）。

### 3.6 运维端点

- `GET /healthz` → `200 {"status":"ok"}`。
- `GET /api/v1/admin/stats` →
  ```json
  {
    "version": 100000,
    "oldest_version": 1,
    "retain_versions": 64,
    "live_tickets": 100000,
    "index_entries": 200000,
    "data_dir": "data\\observe-100k"
  }
  ```
- `POST /api/v1/admin/compact` → 执行一次压缩，返回
  `{"watermark":18,"reclaimed_versions":17,"snapshot_tickets":15,"retained_commits":5}`。
  幂等：水位已满足窗口时返回 `reclaimed_versions:0`。

### 3.7 错误信封

所有错误响应统一为：

```json
{ "error": { "code": "CURSOR_EXPIRED", "message": "ticket: ..." } }
```

| HTTP 状态 | code | 触发条件 |
|---:|---|---|
| 400 | `INVALID_INPUT` | 请求体/参数校验失败 |
| 400 | `INVALID_CURSOR` | 游标解码或一致性校验失败 |
| 404 | `NOT_FOUND` | 工单不存在 |
| 409 | `ALREADY_EXISTS` | 显式 ID 已存在 |
| 410 | `CURSOR_EXPIRED` | 游标快照版本低于压缩水位 |
| 408 | `REQUEST_TIMEOUT` | 请求 context 超时/取消 |
| 503 | `STORE_CLOSED` | 服务已关闭 |
| 500 | `INTERNAL` | 未分类错误（服务端日志记录） |

---

## 4. Go 接口

```go
type Store interface {
    Create(ctx context.Context, in ticket.CreateInput) (ticket.Ticket, error)
    Get(ctx context.Context, id string) (ticket.Ticket, error)
    Update(ctx context.Context, id string, in ticket.UpdateInput) (ticket.Ticket, error)
    Delete(ctx context.Context, id string) (int64, error) // 返回提交版本
    List(ctx context.Context, q ticket.Query) (ticket.Page, error)
    Stats() ticket.Stats
    Compact(ctx context.Context) (ticket.CompactInfo, error)
    Close() error
}
```

游标编解码可独立使用：`ticket.EncodeCursor(ticket.Cursor{...})` /
`ticket.DecodeCursor(string) (ticket.Cursor, error)`。

打开本地存储：

```go
st, err := engine.Open(engine.Config{
    DataDir:        "local-state", // 工作区内本地文件目录
    RetainVersions: 6,              // 保留窗口（逻辑版本数）
    Now:            clock.Now,      // 可选：确定性时钟（测试/重放）
    NewID:          idGen,          // 可选：确定性 ID 生成器
    AutoCompact:    false,          // 可选：提交路径滞回自动压缩
})
```

重启：`Close()` 后用同一 `DataDir` 再次 `Open`，从 `snapshot.dat` + `commits.log`
重建全部索引；窗口内游标无需任何服务端游标表即可继续。

---

## 5. 本地文件与压缩

```
<DataDir>/
  meta.json        格式/版本/水位/保留窗口（咨询性，可由数据文件推导）
  commits.log      追加式帧日志：每帧 [uint32 BE 长度][JSON walFrame]，一个操作一个逻辑版本
  snapshot.dat     压缩快照：单帧 [uint32 BE 长度][JSON {watermark, tickets[]}]
  snapshot.dat.tmp / commits.log.tmp  压缩时的临时文件（原子 rename）
```

压缩算法（`Store.Compact`）：

1. `W = max(1, C-K+1)`；若 `W <= oldest` 则空操作；
2. 用未筛选 scope 的版本区间索引在快照版本 `W` 上物化完整 W 视图（含当时的删除/重建结果）；
3. 读取 `commits.log`，仅保留 `version > W` 的帧；
4. 原子写 `snapshot.dat`；关闭日志句柄后把保留帧原子替换为新 `commits.log`（Windows 兼容）；
5. 仅用“快照 + 保留日志”重建内存索引（证明压缩产物自足），更新 `oldest=W` 与 `meta.json`。

旧版本安全性：每条工单状态在每个 scope 中是带 `Birth/Death` 版本区间的物理记录；
删除把区间 `Death` 置为删除版本，同 ID 重建产生新 `Birth` 的记录。任何快照 `V` 只选
`Birth <= V < Death` 的记录，因此删除后复用 ID 绝不会让旧游标读到新数据；压缩快照本身
就是 W 时刻的真实视图。

---

## 6. 可重跑验证

```powershell
go test -count=1 ./...                                   # 全部测试（评测约定命令）
go test -count=1 -v ./internal/diff ./internal/replay     # 差分与任务重放
go run ./cmd/replay -task-dir task -data local-state/replay `
    -out observations/replay-transcript.json             # 任务七阶段重放
go run ./cmd/observe -n 100000 -page-size 20 -rare 3 `
    -out observations                                   # 十万条扫描证据
scripts\smoke-http.ps1                                   # 真实 TCP HTTP 冒烟（需允许 loopback）
```

测试不依赖网络、不依赖外部服务；HTTP 测试用 `httptest.ResponseRecorder` 直驱 handler，
不监听端口，可在受限沙箱中运行。
