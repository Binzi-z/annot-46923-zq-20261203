# ticketpager — 版本快照游标分页的退换件工单服务

用 Go（仅标准库，离线可构建）实现的退换件工单（return/exchange）新增、修改、移除、列表服务。
核心目标：客服逐页翻单期间，新单进入、其他客服改状态/删单/同 ID 重建、服务重启、压缩回收，
都不能改变正在翻的旧页；同一游标重复使用结果一致；每次翻页只做页大小量级的索引扫描。

- 模块路径：`example.com/service-pilot/s04`（沿用任务预置 `go.mod`）
- Go：1.22+（本机用 go1.27.4 验证），无第三方依赖，`GOPROXY=off` 可构建
- 状态：工作区内本地文件（默认 `local-state/`，已在 `.gitignore`）

## 快速开始

```powershell
# 1) 全量可重跑测试（差分对照 + 引擎 + HTTP + 游标；评测约定命令）
go test -count=1 ./...

# 2) 跑任务自带 task/sample.json + task/replay-cases.json 的七阶段重放
go run ./cmd/replay -task-dir task -data local-state/replay `
  -out observations/replay-transcript.json

# 3) 十万条合成工单的扫描条数证据（产出 observations/）
go run ./cmd/observe -n 100000 -page-size 20 -rare 3 -out observations

# 4) 启动 HTTP 服务（默认 127.0.0.1:8080，状态目录 local-state）
go run ./cmd/server -addr 127.0.0.1:8080 -data local-state -retain 64
```

也可以直接运行脚本：`scripts/run-all.ps1`（测试 + 重放 + 十万条观察）、
`scripts/smoke-http.ps1`（真实 TCP 冒烟）。

## 接口一览（详见 [docs/API.md](docs/API.md)）

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/api/v1/tickets` | 新增工单（可指定 `id`，重复 id 返回 409） |
| GET | `/api/v1/tickets` | 列表：`status` 筛选、`page_size`（1–100，默认 20）、`cursor` |
| GET | `/api/v1/tickets/{id}` | 查询当前工单 |
| PATCH | `/api/v1/tickets/{id}` | 部分修改（`status` 跨状态、客户、原因、金额等），自动刷新 `updated_at` |
| DELETE | `/api/v1/tickets/{id}` | 移除工单（写删除版本） |
| POST | `/api/v1/admin/compact` | 按保留版本窗口执行一次压缩回收 |
| GET | `/api/v1/admin/stats` | 版本/水位/工单数/索引记录数 |
| GET | `/healthz` | 健康检查 |

列表固定排序 `updated_at_unix_milli DESC, id ASC`。**无 cursor 的第一页**在当前已提交逻辑版本上
建立逻辑快照，返回的 `next_cursor` 自包含快照版本、筛选、页大小、排序和边界键；后续页与重复使用
同一游标都读取该快照。游标版本已被压缩回收时返回 HTTP 410 `CURSOR_EXPIRED`（Go 侧
`errors.Is(err, ticket.ErrCursorExpired)`）。

## 观察数据（真实运行产物）

- [`observations/scan-evidence.md`](observations/scan-evidence.md) — 十万条工单三种场景扫描证据
- [`observations/scan-evidence.json`](observations/scan-evidence.json) — 同内容结构化报告（含全部断言）
- [`observations/chain-pages.csv`](observations/chain-pages.csv) — 5000 页长游标链逐页扫描数
- [`observations/replay-transcript.json`](observations/replay-transcript.json) — 任务七阶段重放完整记录
- [`observations/test-output.txt`](observations/test-output.txt) — `go test -count=1 ./...` 输出

十万条、页大小 20 的实测（2026-12-04，windows-amd64）：

| 场景 | 实际扫描索引记录 |
|---|---:|
| 未筛选第一页 | **21**（返回 20） |
| 稀有状态 `manual_review`（全表仅 3 单） | **3**（状态独立索引，不扫 10 万表） |
| 5000 页长链 | 每页 21–22（最大 **22**），总计 109,998；10 万 ID 顺序校验全部通过；整链约 35 ms |
| 重启后首页/稀有页 | ID 与扫描数完全一致，版本恢复 v100000 |

## 代码结构

```
internal/ticket/      领域模型、游标 codec、错误、Store 接口、排序比较器
internal/engine/      版本化引擎：WAL 帧日志 + 每状态 scope 的版本区间跳表 + keyset 扫描 + 压缩
internal/refmodel/    小规模全复制参考模型（每个逻辑版本一份完整 map 拷贝，差分 oracle）
internal/replay/      消费 task/sample.json + task/replay-cases.json 的七阶段场景（测试与 CLI 共用）
internal/httpx/       JSON HTTP 处理器与错误码映射（测试用 Recorder 直驱，不占端口）
cmd/server/           HTTP 服务入口（标志/环境变量、优雅关停）
cmd/replay/           重放 CLI，产出 observations/replay-transcript.json
cmd/observe/          十万条扫描证据生成器，产出 scan-evidence.{json,md} 与 chain-pages.csv
scripts/              可重跑 PowerShell 脚本
task/                 任务自带本地输入（只读，未修改）
```

## 正确性如何被证明

1. **差分测试** `internal/diff`：固定随机种子的 180 步战役（同时刻多单、时间修改、跨状态、删除、
   同 ID 重建、随机浏览捕获游标、每 20 步压缩、第 60/130 步重启），所有存活游标链逐页与全复制
   参考模型比对（工单内容、快照版本、下一页游标字符串）；过期游标必须被引擎分类为
   `ErrCursorExpired`，而参考模型仍能回答。另有确定性的脚本化删除-重建-重启-压缩对照。
2. **任务重放测试** `internal/replay/replay_test.go`：直接读取 `task/` 两个 JSON，按
   `first_page → remove → recreate_same_id → restart → resume_cursor → compact →
   resume_expired_cursor` 执行，窗口 6 版本，12 项检查全部通过。
3. **引擎单测**：排序并列、游标两次一致、快照隔离、跨状态移动、删除后同 ID 跨压缩+重启不串读、
   过期分类、2000 单长链每页扫描 ≤ 22、8  goroutine 并发读写。
4. **HTTP 测试**：CRUD、游标确定性、409/404/400/410 错误码、压缩后过期、重启持久化。

设计与工作量边界见 [docs/DESIGN.md](docs/DESIGN.md)，接口细节见 [docs/API.md](docs/API.md)。
