# 设计说明：版本快照、有界扫描与压缩回收

本文解释 `internal/engine` 如何同时满足：旧页不受并发改动影响、游标重启可续、
压缩后窗口内版本仍可读、删除后 ID 复用不串读，以及每次翻页的工作量保持在页大小量级。

## 1. 逻辑版本与提交日志

- 每次 Create/Update/Delete 在写锁内分配 `version = current + 1`，追加一帧
  `walFrame{v, op, ticket|id}` 到 `commits.log`（4 字节大端长度 + JSON），
  然后把该帧应用到内存索引。**一个操作 = 一个逻辑版本**，因此保留窗口可以直接
  用“已提交逻辑版本数”度量。
- 写路径只做一次顺序追加（未逐帧 fsync；`Close`/`Compact` 会 Sync）。进程正常
  重启走 `Close` → 新进程 `Open` 重放；这正是任务要求的“服务正常重启”。
- 帧格式自描述、长度前缀，损坏的截断帧会显式报错而不是静默丢数据。

## 2. 版本区间有序索引（MVCC over keyset）

对每个状态 scope 维护一个跳表（`skipList`，18 层、固定种子随机层级，仅用于内存结构）：

- scope `""` 是未筛选的全量索引；每个工单状态提交时同时写入 `""` 和它当时的
  `status` scope。状态变更 = 关闭旧 status scope 区间 + 在新 status scope 插入。
- 每个物理记录 `indexEntry` 带有：
  - `Ord = rank(updatedAt) | idLen(2B) | id | birthVersion(8B)`，其中
    `rank = ^uint64(updatedAtMilli)`，使 `Ord` 字典序恰好等于
    `updated_at DESC, id ASC`（末尾 birth 仅用于同时间戳同 ID 的历史状态去重定序）；
  - `Birth`：引入该状态的提交版本；
  - `Death`：取代它的下一提交版本（更新/跨状态/删除），`0` 表示当前开放区间。
- 同一 `(scope, id)` 的区间互不重叠且首尾相接。快照 `V` 下记录可见当且仅当
  `Birth <= V && (Death == 0 || V < Death)`，所以每个工单在任一快照的任一 scope
  中至多贡献一行。

第一页（无游标）从 scope 表头开始顺序扫描；后续页用游标边界
`(boundaryTS, boundaryID)` 构造 floor key `Ord(ts,id,version=0)` 做跳表
`seekGE`（O(log n) 指针跳跃，不计入扫描条数），跳过边界元组组后顺序收集
`pageSize+1` 条**可见**记录。遍历到的每个物理节点都计入
`scan.entries_examined`——包括被跳过的边界组和快照下不可见的旧/未来记录。

为什么扫描是有界的：

- 没有写风暴时（十万条证据的长链正是如此），每页只访问 1 个边界节点 +
  `pageSize+1` 个候选节点；实测 pageSize=20 时每页 21–22 条。
- 旧快照在大量写入后翻页，可能多越过一些“区间已关闭”的旧记录；这些记录按
  键序聚集在被更新工单的旧位置附近。压缩把窗口外的历史折叠进 W 快照并重放
  窗口内增量，重启/压缩后的索引只保留窗口所需的区间，进一步控制物理记录数。
- 引擎**从不**为第一页复制整张表；参考模型 `refmodel` 才是小规模全复制 oracle。

## 3. 游标即快照凭证

游标是自包含 base64url JSON（`ticket.Cursor`），没有服务端游标表：

```
{s:1, v:<快照版本>, st:<状态>, ps:<页大小>, sort:"updated_at_desc:id_asc",
 hb:<是否有边界>, bts:<边界更新时间>, bid:<边界ID>}
```

- 第一页请求在锁内读取当前版本作为 `v`；响应的 `next_cursor` 带上本页末行边界。
- 翻页只信任游标内的 `v/st/ps/sort`，因此客户端无法中途改变筛选/页大小/排序，
  也不需要服务端保存会话；重启后只要 `v >= oldest` 就能继续。
- 游标是边界标记而非一次性 token：同一游标重复请求走同一 seek + 同一快照，
  结果确定（测试逐字节比较 HTTP 响应与 `reflect.DeepEqual` 页面）。

## 4. 压缩、保留窗口与过期

设 `RetainVersions=K`，压缩时当前版本 `C`，水位 `W = C-K+1`：

1. 在 `""` scope 上按 `V=W` 做一次全量可见性扫描，物化 **W 时刻的完整视图**
   （按 ID 排序写入 `snapshot.dat`）。这一步是压缩时的 O(历史) 开销，不在浏览路径。
2. 重写 `commits.log`，只留 `version > W` 的帧。
3. 原子替换快照与日志（先写 `.tmp` 再 rename；Windows 下先关闭日志句柄再 rename）。
4. 清空内存索引，用快照票据以 `Birth=W` 装基线条目，再重放保留帧（区间关闭/插入
   正常发生），`oldest=W`。重建后服务行为与压缩前在 `[W,C]` 任意版本上完全一致。

游标校验：`c.V < oldest` → 包装 `ticket.ErrCursorExpired`（HTTP 410）。
`c.V > current` 等异常归为 `ErrCursorInvalid`。

### 删除后同 ID 复用为什么不会串读

设 `REUSE` 在 v1 以旧客户建立、v4 删除、v5 同 ID 以新数据重建，K=8，
C=10 时 W=3：

- 快照 W=3 物化的是 v3 视图，包含**旧** REUSE（基线条目 Birth=3）；
- 保留日志含 v4 删除帧：重放时把旧 REUSE 的两个 scope 开放区间 `Death=4`；
- v5 重建帧插入全新记录 `Birth=5`（新时间戳、新客户）；
- 游标 pinned V=3 扫描时：旧区间 `3 < Death=4` 可见 → 读到旧行；新记录
  `Birth=5 <= 3` 不成立 → 不可见。

即使之后再压缩把水位推到 9，V=3 游标直接得到明确过期错误；而 V≥9 的新游标
读到的是新行。`TestDeleteReuseAcrossCompaction` 与 `internal/replay` 的
七阶段场景对这条链路做了端到端断言（含压缩后重启）。

## 5. 并发与持久化一致性

- `sync.RWMutex`：写路径（提交/压缩/关闭）持写锁；`List` 持读锁扫描，
  因此同一时刻多个客服的列表可并发，而提交与索引变更互斥；读期间索引结构不变。
- 每个版本的“日志追加 + 内存应用 + version 推进”在同一写锁内完成；
  List 捕获的 `version` 与索引状态对应同一提交点。
- HTTP 层每个请求带 `context`；服务端设置了读写超时，关停时 `Shutdown` 后 `Close`。
- 测试 `TestConcurrentWritesAndReads` 以 8 goroutine × 25 次创建/更新/列表压测锁路径
  （本机无 gcc，未跑 `-race`；代码无 unchecked 共享）。

## 6. 验证矩阵

| 风险 | 手段 |
|---|---|
| 排序/并列/keyset 正确性 | `internal/ticket`、`internal/engine` 单测；任务 sample（J-1/J-2 同时间戳） |
| 旧页不受改动影响 | `TestSnapshotIsolationUnderAllMutations` + 差分战役逐页对照全复制模型 |
| 同游标两次一致 | 引擎 `pagesEqual` 深比较、HTTP 原始响应字节比较、重放 `reuse1==reuse2` |
| 删除后 ID 复用 | `TestDeleteReuseAcrossCompaction`（压缩+重启+二次压缩过期）、重放场景 |
| 正常重启 | `TestRestartWithoutCompactionKeepsCursors`、HTTP 重启测试、重放 restart 阶段 |
| 跨回收边界旧游标 | 差分战役 128 次过期分类、重放 `resume_expired_cursor`（410/`ErrCursorExpired`） |
| 扫描工作量 | `cmd/observe` 十万条证据 + 2000 单小尺度有界断言 + `chain-pages.csv` |
| HTTP 契约/错误码 | `internal/httpx` 三个 handler 级测试（Recorder，不占端口） |

参考模型 `internal/refmodel` 在每个版本保存完整 `map[id]Ticket` 拷贝，
列表时在 pinned 版本的整张表上过滤排序——它是“显然正确但 O(N)”的 oracle；
差分测试用同一套游标 codec 同时驱动引擎与参考模型，保证令牌互通、页面逐字段相等。
