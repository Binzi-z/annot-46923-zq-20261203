# 十万条工单分页扫描证据（scan evidence）

- 生成时间(UTC)：2026-12-03T18:42:44Z
- 重跑命令：`go run ./cmd/observe -n 100000 -page-size 20 -rare 3 -seed 20261204`
- 环境：Go go1.27.4 / windows-amd64 / 56 CPU；纯标准库、全程本地合成输入、离线运行（GOPROXY=off）
- 状态目录（工作区内本地文件）：`data\observe-100k`（commits.log 23.1 MiB，100000 条提交，每条一次逻辑版本）
- 排序规则：`updated_at_unix_milli DESC, id ASC`；页大小固定 20；稀有状态 `manual_review` 共 3 单，位置均匀散布。

## 1. 三种场景的实际扫描条数

| 场景 | 筛选 | 页大小 | 返回行数 | 实际扫描索引记录数 | 首页 / 末页 ID |
|---|---|---:|---:|---:|---|
| 未筛选第一页 | `(全部)` | 20 | 20 | **21** | TK-0100000 … TK-0099981 |
| 稀有状态小页 | `status=manual_review` | 20 | 3 | **3** | RARE-03, RARE-02, RARE-01 |
| 长游标链（每一页） | `(全部)` | 20 | 每页 20 | 21–22（见下表/CSV） | 共 5000 页 |

> “实际扫描索引记录数”= 引擎在该次 List 中遍历到的**带版本索引物理记录**数（含边界组与快照不可见记录）；
> 跳表 O(log n) 定位边界的指针遍历不计入。第一页不复制整张表，后续页只在对应状态 scope 内从游标边界继续。
>
> 计时说明：本证据以**精确计数器**为准。运行环境为沙箱化 Windows 虚拟机，亚毫秒级单调时钟读数会塌缩为 0
> （独立时钟探针验证：20 万次忙等约 0.5ms 也常读到 0），故不列逐请求延迟；聚合墙钟仍可参考：
> 10 万单种子写入约 **916 ms**，5000 页链（含 CSV 落盘）约 **34 ms**。

## 2. 长游标链证据（5000 页，逐页数据见 `chain-pages.csv`）

| 指标 | 数值 |
|---|---:|
| 总页数 | 5000 |
| 链上工单总数 | 100000 |
| 扫描记录总数 | 109998 |
| 单页最大扫描 | **22**（页大小 20，上限预期 ≤ 22） |
| 单页最小扫描 | 21 |
| 单页平均扫描 | 22.00 |
| 整链墙钟耗时 | 34 ms |
| 全量顺序校验（10 万 ID 拼接 == 全局 DESC 顺序） | **true** |
| 每页扫描数分布 | map[21:2 22:4998] |

结论：每页只扫描约 `page_size + 边界/回溯` 条记录（20 条小页实测最大 22 条，相对 100,000 行表约 0.02%）；
5000 页链的总扫描量为线性 O(N)，不存在每页重扫全表的 O(N²) 行为。

## 3. 稀有状态证据

稀有状态 `manual_review` 在 10 万单中只有 3 条（`RARE-03, RARE-02, RARE-01`）。状态有独立有序索引 scope，
按状态筛选的第一页直接在该 scope 头部开始，**只扫描 3 条物理记录**即返回全部匹配，而不是扫描 10 万行。

## 4. 正常重启复核

关闭进程后用同一工作区目录重新打开（从 `commits.log` 重放并重建索引）：恢复版本 v100000。

| 复核项 | 结果 |
|---|---|
| 重启后未筛选首页 ID 与重启前一致 | **true**（扫描 21 条） |
| 重启后稀有状态 ID 一致 | **true** |
| 重启后稀有状态扫描条数一致（3） | **true** |

## 5. 自检断言

| 断言 | 结果 | 细节 |
|---|---|---|
| seeded exactly N tickets | **PASS** | live=100000 version=v100000 physical_index_entries=200000 commits.log=23.1 MiB seed_wall=916ms |
| unfiltered first page returns page_size rows | **PASS** | returned=20 |
| unfiltered first page scans ~page records (no table copy) | **PASS** | entries_examined=21 (page_size=20) |
| unfiltered first row is the newest ticket | **PASS** | first_id=TK-0100000 want=TK-0100000 |
| rare status returns exactly the seeded rare tickets | **PASS** | returned=3 ids=[RARE-03 RARE-02 RARE-01] |
| rare status scan is bounded by the rare scope, not the table | **PASS** | entries_examined=3 while table has 100000 tickets |
| chain has the expected number of pages | **PASS** | pages=5000 expected=5000 |
| chain covers every ticket exactly once | **PASS** | covered=100000 |
| chain order matches updated_at DESC, id ASC for all 100k | **PASS** | concatenated page ids equal the deterministic global order |
| every chain page scans at most page_size+2 index records | **PASS** | max_entries_examined=22 (page_size=20); histogram=map[21:2 22:4998] |
| chain total scan work is linear (~N + pages) | **PASS** | total_entries_examined=109998 for 100000 tickets over 5000 pages |
| after restart version is recovered | **PASS** | reopened version=v100000 |
| after restart unfiltered first page identical | **PASS** | before=[TK-0100000 TK-0099999 TK-0099998 TK-0099997 TK-0099996 TK-0099995 TK-0099994 TK-0099993 TK-0099992 TK-0099991 TK-0099990 TK-0099989 TK-0099988 TK-0099987 TK-0099986 TK-0099985 TK-0099984 TK-0099983 TK-0099982 TK-0099981] after=[TK-0100000 TK-0099999 TK-0099998 TK-0099997 TK-0099996 TK-0099995 TK-0099994 TK-0099993 TK-0099992 TK-0099991 TK-0099990 TK-0099989 TK-0099988 TK-0099987 TK-0099986 TK-0099985 TK-0099984 TK-0099983 TK-0099982 TK-0099981] |
| after restart rare page ids and scan count identical | **PASS** | rare scanned before=3 after=3 |

## 6. 复现方式

```powershell
# 十万条证据（约数秒，产出 observations/scan-evidence.{json,md} 与 chain-pages.csv）
go run ./cmd/observe -n 100000 -page-size 20 -rare 3 -out observations

# 任务自带 sample.json / replay-cases.json 的七阶段重放（含跨压缩边界旧游标）
go run ./cmd/replay -task-dir task -data local-state/replay -out observations/replay-transcript.json

# 全量可重跑测试（差分对照 + 引擎 + HTTP + 游标）
go test -count=1 ./...
```

正确性（快照隔离、删除后同 ID 重建、重启、跨回收边界、同游标两次一致）由 `go test ./...` 中的
全复制参考模型差分测试与任务重放测试保证；本报告只负责**扫描工作量**的规模证据。

