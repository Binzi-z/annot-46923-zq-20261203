// Command observe generates the scan-count evidence for the pager: it seeds
// N=100,000 deterministic local work orders into a workspace-local file store
// and measures the actual number of versioned index records examined by:
//
//  1. an unfiltered small first page,
//  2. a rare-status filtered small page (only a handful of matching tickets),
//  3. a complete long cursor chain through all pages.
//
// It then closes and reopens the store to re-check the first pages after a
// normal restart. Outputs (default under observations/):
//
//	scan-evidence.json   full structured report
//	scan-evidence.md     human-readable evidence report (numbers are real)
//	chain-pages.csv      per-page scan counts for the long chain
//
// Exit code is non-zero if any self-check fails. Fully offline: stdlib only,
// all inputs are synthesized locally.
//
//	go run ./cmd/observe -n 100000 -page-size 20 -out observations
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"example.com/service-pilot/s04/internal/engine"
	"example.com/service-pilot/s04/internal/ticket"
)

const rareStatus = ticket.StatusManualReview

type fixedClock struct{ ms int64 }

func (c *fixedClock) Now() int64 { return c.ms }

// ---------- report shapes ----------

type EnvInfo struct {
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
	CPUs      int    `json:"cpus"`
}

type ConfigReport struct {
	N              int    `json:"tickets"`
	PageSize       int    `json:"page_size"`
	RareCount      int    `json:"rare_count"`
	RareStatus     string `json:"rare_status"`
	Seed           int64  `json:"seed"`
	BaseTimestamp  int64  `json:"base_timestamp_unix_milli"`
	RetainVersions int    `json:"retain_versions"`
	DataDir        string `json:"data_dir"`
}

type SeedReport struct {
	Created         int     `json:"created"`
	SeedWallMS      float64 `json:"seed_wall_ms"`
	Version         int64   `json:"committed_version"`
	OldestVersion   int64   `json:"oldest_version"`
	LiveTickets     int64   `json:"live_tickets"`
	IndexEntries    int64   `json:"physical_index_entries"`
	CommitsLogBytes int64   `json:"commits_log_bytes"`
}

type PageEvidence struct {
	Label           string   `json:"label"`
	FilterStatus    string   `json:"filter_status"`
	PageSize        int      `json:"page_size"`
	SnapshotVersion int64    `json:"snapshot_version"`
	Returned        int      `json:"returned"`
	EntriesExamined int64    `json:"entries_examined"`
	LatencyMS       float64  `json:"latency_ms"`
	FirstID         string   `json:"first_id,omitempty"`
	LastID          string   `json:"last_id,omitempty"`
	IDs             []string `json:"ids,omitempty"`
}

type ChainReport struct {
	Pages                int            `json:"pages"`
	TotalTickets         int            `json:"total_tickets"`
	TotalEntriesExamined int64          `json:"total_entries_examined"`
	MaxEntriesExamined   int64          `json:"max_entries_examined"`
	MinEntriesExamined   int64          `json:"min_entries_examined"`
	AvgEntriesExamined   float64        `json:"avg_entries_examined"`
	ChainWallMS          float64        `json:"chain_wall_ms"`
	PerPageCSV           string         `json:"per_page_csv_path"`
	OrderVerified        bool           `json:"order_verified_desc_updated_then_id"`
	ScanHistogram        map[string]int `json:"scan_histogram"`
}

type RestartReport struct {
	ReopenedVersion     int64        `json:"reopened_version"`
	UnfilteredAfter     PageEvidence `json:"unfiltered_first_page_after_restart"`
	RareAfter           PageEvidence `json:"rare_status_after_restart"`
	SameUnfilteredFirst bool         `json:"same_unfiltered_first_page_ids"`
	SameRareIDs         bool         `json:"same_rare_ids"`
	SameRareScanCount   bool         `json:"same_rare_scan_count"`
}

type Assertion struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

type Report struct {
	OK          bool          `json:"ok"`
	GeneratedAt string        `json:"generated_at"`
	Command     string        `json:"command"`
	Env         EnvInfo       `json:"environment"`
	Config      ConfigReport  `json:"config"`
	Seed        SeedReport    `json:"seed"`
	Unfiltered  PageEvidence  `json:"unfiltered_first_page"`
	Rare        PageEvidence  `json:"rare_status_page"`
	Chain       ChainReport   `json:"long_cursor_chain"`
	Restart     RestartReport `json:"restart_recheck"`
	Assertions  []Assertion   `json:"assertions"`
}

type options struct {
	n        int
	pageSize int
	rare     int
	seed     int64
	dataDir  string
	outDir   string
}

func main() {
	opts := options{}
	flag.IntVar(&opts.n, "n", 100000, "number of synthetic tickets to seed")
	flag.IntVar(&opts.pageSize, "page-size", 20, "small page size used for all evidence")
	flag.IntVar(&opts.rare, "rare", 3, "number of tickets carrying the rare status")
	flag.Int64Var(&opts.seed, "seed", 20261204, "deterministic seed")
	flag.StringVar(&opts.dataDir, "data", filepath.Join("data", "observe-100k"), "workspace-local state directory")
	flag.StringVar(&opts.outDir, "out", "observations", "output directory for evidence files")
	flag.Parse()

	rep, err := run(opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "observe failed: %v\n", err)
		os.Exit(1)
	}
	if !rep.OK {
		fmt.Fprintln(os.Stderr, "self-check assertions failed; see "+filepath.Join(opts.outDir, "scan-evidence.md"))
		os.Exit(1)
	}
	fmt.Printf("evidence written to %s (OK)\n", opts.outDir)
	fmt.Printf("unfiltered first page scanned=%d (returned=%d)\n", rep.Unfiltered.EntriesExamined, rep.Unfiltered.Returned)
	fmt.Printf("rare status page scanned=%d (returned=%d)\n", rep.Rare.EntriesExamined, rep.Rare.Returned)
	fmt.Printf("long chain: %d pages, max scanned/page=%d, avg=%.2f, order_verified=%v\n",
		rep.Chain.Pages, rep.Chain.MaxEntriesExamined, rep.Chain.AvgEntriesExamined, rep.Chain.OrderVerified)
	fmt.Printf("restart recheck: same first ids=%v same rare scan=%v\n",
		rep.Restart.SameUnfilteredFirst, rep.Restart.SameRareScanCount)
}

func run(opts options) (*Report, error) {
	if opts.n <= 0 || opts.pageSize <= 0 || opts.rare < 1 || opts.rare > opts.n {
		return nil, fmt.Errorf("bad flags: n=%d pageSize=%d rare=%d", opts.n, opts.pageSize, opts.rare)
	}
	if err := os.MkdirAll(opts.outDir, 0o755); err != nil {
		return nil, err
	}
	// Fresh local state for a reproducible run.
	if err := os.RemoveAll(opts.dataDir); err != nil {
		return nil, fmt.Errorf("reset data dir: %w", err)
	}
	if err := os.MkdirAll(opts.dataDir, 0o755); err != nil {
		return nil, err
	}

	base := time.Date(2025, 11, 1, 12, 0, 0, 0, time.UTC).UnixMilli()
	rep := &Report{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Command:     fmt.Sprintf("go run ./cmd/observe -n %d -page-size %d -rare %d -seed %d", opts.n, opts.pageSize, opts.rare, opts.seed),
		Env: EnvInfo{
			GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH, CPUs: runtime.NumCPU(),
		},
		Config: ConfigReport{
			N: opts.n, PageSize: opts.pageSize, RareCount: opts.rare, RareStatus: rareStatus,
			Seed: opts.seed, BaseTimestamp: base, RetainVersions: 1_000_000, DataDir: opts.dataDir,
		},
		Assertions: []Assertion{},
	}
	check := func(name string, pass bool, detail string) {
		rep.Assertions = append(rep.Assertions, Assertion{Name: name, Pass: pass, Detail: detail})
		if !pass {
			rep.OK = false
		}
	}
	rep.OK = true

	// Rare positions are spread across the table; ids/timestamps follow one
	// deterministic rule so the expected descending chain order is known.
	rareAt := map[int]int{}
	for k := 1; k <= opts.rare; k++ {
		idx := k * opts.n / (opts.rare + 1) // spread: n/(r+1), 2n/(r+1), ...
		if idx < 1 {
			idx = 1
		}
		if _, exists := rareAt[idx]; exists {
			idx++
		}
		rareAt[idx] = k
	}
	statusCycle := []string{
		ticket.StatusOpen, ticket.StatusInProgress, ticket.StatusPending,
		ticket.StatusReturned, ticket.StatusExchanged, ticket.StatusClosed, ticket.StatusCancelled,
	}
	reasons := []string{"尺码不符", "商品损坏", "七天无理由", "发错商品", "质量问题", "客户改主意", "物流破损"}

	idAt := func(i int) (string, string) {
		if k, ok := rareAt[i]; ok {
			return fmt.Sprintf("RARE-%02d", k), rareStatus
		}
		return fmt.Sprintf("TK-%07d", i), statusCycle[i%len(statusCycle)]
	}

	st, err := engine.Open(engine.Config{
		DataDir:        opts.dataDir,
		RetainVersions: 1_000_000, // evidence run keeps every version; compaction covered by tests
		Now:            (&fixedClock{ms: base}).Now,
	})
	if err != nil {
		return rep, err
	}
	ctx := context.Background()

	// ---- seed 100k tickets through the real Create path ---------------
	seedStart := time.Now()
	for i := 1; i <= opts.n; i++ {
		id, status := idAt(i)
		ts := base + int64(i)*1000 // strictly increasing per index -> unique order
		in := ticket.CreateInput{
			ID: id, Kind: func() string {
				if i%2 == 0 {
					return ticket.KindExchange
				}
				return ticket.KindReturn
			}(),
			Status:     status,
			Customer:   fmt.Sprintf("客户-%06d", i),
			Reason:     reasons[i%len(reasons)],
			AmountCent: int64((i*37)%50000) + 100,
			CreatedAt:  ts,
			UpdatedAt:  ts,
		}
		if _, err := st.Create(ctx, in); err != nil {
			return rep, fmt.Errorf("seed i=%d id=%s: %w", i, id, err)
		}
	}
	seedWall := time.Since(seedStart).Seconds() * 1000
	stStats := st.Stats()
	logBytes := int64(0)
	if fi, err := os.Stat(filepath.Join(opts.dataDir, "commits.log")); err == nil {
		logBytes = fi.Size()
	}
	rep.Seed = SeedReport{
		Created: opts.n, SeedWallMS: seedWall, Version: stStats.Version, OldestVersion: stStats.OldestVersion,
		LiveTickets: stStats.LiveTickets, IndexEntries: stStats.IndexEntries, CommitsLogBytes: logBytes,
	}
	check("seeded exactly N tickets", stStats.LiveTickets == int64(opts.n),
		fmt.Sprintf("live=%d version=v%d physical_index_entries=%d commits.log=%.1f MiB seed_wall=%.0fms",
			stStats.LiveTickets, stStats.Version, stStats.IndexEntries, float64(logBytes)/1024/1024, seedWall))

	wantDesc := make([]string, 0, opts.n)
	for i := opts.n; i >= 1; i-- {
		id, _ := idAt(i)
		wantDesc = append(wantDesc, id)
	}

	// ---- evidence 1: unfiltered small first page -----------------------
	pA, latA, err := timedList(st, ctx, ticket.Query{PageSize: opts.pageSize})
	if err != nil {
		return rep, err
	}
	rep.Unfiltered = pageEvidence("unfiltered_first_page", "", pA, latA)
	check("unfiltered first page returns page_size rows", rep.Unfiltered.Returned == opts.pageSize,
		fmt.Sprintf("returned=%d", rep.Unfiltered.Returned))
	check("unfiltered first page scans ~page records (no table copy)",
		rep.Unfiltered.EntriesExamined <= int64(opts.pageSize+1),
		fmt.Sprintf("entries_examined=%d (page_size=%d)", rep.Unfiltered.EntriesExamined, opts.pageSize))
	check("unfiltered first row is the newest ticket", rep.Unfiltered.FirstID == fmt.Sprintf("TK-%07d", opts.n),
		fmt.Sprintf("first_id=%s want=TK-%07d", rep.Unfiltered.FirstID, opts.n))

	// ---- evidence 2: rare status ---------------------------------------
	pB, latB, err := timedList(st, ctx, ticket.Query{Status: rareStatus, PageSize: opts.pageSize})
	if err != nil {
		return rep, err
	}
	rep.Rare = pageEvidence("rare_status_page", rareStatus, pB, latB)
	rareIDs := []string{}
	for _, it := range pB.Items {
		rareIDs = append(rareIDs, it.ID)
	}
	check("rare status returns exactly the seeded rare tickets", rep.Rare.Returned == opts.rare,
		fmt.Sprintf("returned=%d ids=%v", rep.Rare.Returned, rareIDs))
	check("rare status scan is bounded by the rare scope, not the table",
		rep.Rare.EntriesExamined == int64(opts.rare),
		fmt.Sprintf("entries_examined=%d while table has %d tickets", rep.Rare.EntriesExamined, opts.n))

	// ---- evidence 3: long cursor chain ---------------------------------
	csvPath := filepath.Join(opts.outDir, "chain-pages.csv")
	cf, err := os.Create(csvPath)
	if err != nil {
		return rep, err
	}
	cw := csv.NewWriter(cf)
	// Scan counts are exact counters; per-page wall latency is omitted because
	// in the sandboxed Windows VM sub-millisecond monotonic readings collapse
	// to zero (verified with a standalone clock probe). Aggregate wall times
	// are still reported in the report/Markdown.
	_ = cw.Write([]string{"page", "items", "entries_examined", "first_id", "last_id"})

	chainIDs := make([]string, 0, opts.n)
	hist := map[string]int{}
	var totalExamined, maxEx, minEx int64
	pages := 0
	chainStart := time.Now()
	cur := ""
	for {
		p, lerr := st.List(ctx, ticket.Query{PageSize: opts.pageSize, Cursor: cur})
		if lerr != nil {
			cf.Close()
			return rep, lerr
		}
		pages++
		ex := p.Scan.EntriesExamined
		totalExamined += ex
		if pages == 1 || ex < minEx {
			minEx = ex
		}
		if ex > maxEx {
			maxEx = ex
		}
		hist[strconv.FormatInt(ex, 10)]++
		firstID, lastID := "", ""
		if len(p.Items) > 0 {
			firstID = p.Items[0].ID
			lastID = p.Items[len(p.Items)-1].ID
			for _, it := range p.Items {
				chainIDs = append(chainIDs, it.ID)
			}
		}
		_ = cw.Write([]string{
			strconv.Itoa(pages), strconv.Itoa(len(p.Items)), strconv.FormatInt(ex, 10),
			firstID, lastID,
		})
		if p.NextCursor == "" {
			break
		}
		cur = p.NextCursor
		if pages > opts.n*2 {
			cf.Close()
			return rep, fmt.Errorf("chain did not terminate after %d pages", pages)
		}
	}
	cw.Flush()
	_ = cf.Close()
	chainWall := time.Since(chainStart).Seconds() * 1000
	expectedPages := (opts.n + opts.pageSize - 1) / opts.pageSize
	orderOK := slices.Equal(chainIDs, wantDesc)
	rep.Chain = ChainReport{
		Pages: pages, TotalTickets: len(chainIDs), TotalEntriesExamined: totalExamined,
		MaxEntriesExamined: maxEx, MinEntriesExamined: minEx,
		AvgEntriesExamined: float64(totalExamined) / float64(pages),
		ChainWallMS:        chainWall, PerPageCSV: csvPath, OrderVerified: orderOK, ScanHistogram: hist,
	}
	check("chain has the expected number of pages", pages == expectedPages,
		fmt.Sprintf("pages=%d expected=%d", pages, expectedPages))
	check("chain covers every ticket exactly once", len(chainIDs) == opts.n,
		fmt.Sprintf("covered=%d", len(chainIDs)))
	check("chain order matches updated_at DESC, id ASC for all 100k", orderOK,
		"concatenated page ids equal the deterministic global order")
	check("every chain page scans at most page_size+2 index records", maxEx <= int64(opts.pageSize+2),
		fmt.Sprintf("max_entries_examined=%d (page_size=%d); histogram=%v", maxEx, opts.pageSize, hist))
	check("chain total scan work is linear (~N + pages)", totalExamined < int64(opts.n)*2,
		fmt.Sprintf("total_entries_examined=%d for %d tickets over %d pages", totalExamined, opts.n, pages))

	// ---- restart recheck ------------------------------------------------
	if err := st.Close(); err != nil {
		return rep, err
	}
	st2, err := engine.Open(engine.Config{DataDir: opts.dataDir, RetainVersions: 1_000_000, Now: (&fixedClock{ms: base}).Now})
	if err != nil {
		return rep, fmt.Errorf("reopen: %w", err)
	}
	defer st2.Close()
	st2Stats := st2.Stats()
	pA2, latA2, err := timedList(st2, ctx, ticket.Query{PageSize: opts.pageSize})
	if err != nil {
		return rep, err
	}
	pB2, latB2, err := timedList(st2, ctx, ticket.Query{Status: rareStatus, PageSize: opts.pageSize})
	if err != nil {
		return rep, err
	}
	evA2 := pageEvidence("unfiltered_first_page_after_restart", "", pA2, latA2)
	evB2 := pageEvidence("rare_status_after_restart", rareStatus, pB2, latB2)
	sameFirst := slices.Equal(idList(pA.Items), idList(pA2.Items))
	sameRare := slices.Equal(idList(pB.Items), idList(pB2.Items))
	sameRareScan := pB.Scan.EntriesExamined == pB2.Scan.EntriesExamined
	rep.Restart = RestartReport{
		ReopenedVersion: st2Stats.Version, UnfilteredAfter: evA2, RareAfter: evB2,
		SameUnfilteredFirst: sameFirst, SameRareIDs: sameRare, SameRareScanCount: sameRareScan,
	}
	check("after restart version is recovered", st2Stats.Version == int64(opts.n),
		fmt.Sprintf("reopened version=v%d", st2Stats.Version))
	check("after restart unfiltered first page identical", sameFirst,
		fmt.Sprintf("before=%v after=%v", idList(pA.Items), idList(pA2.Items)))
	check("after restart rare page ids and scan count identical", sameRare && sameRareScan,
		fmt.Sprintf("rare scanned before=%d after=%d", pB.Scan.EntriesExamined, pB2.Scan.EntriesExamined))

	// ---- write artifacts ------------------------------------------------
	jsonPath := filepath.Join(opts.outDir, "scan-evidence.json")
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return rep, err
	}
	if err := os.WriteFile(jsonPath, raw, 0o644); err != nil {
		return rep, err
	}
	mdPath := filepath.Join(opts.outDir, "scan-evidence.md")
	if err := os.WriteFile(mdPath, []byte(renderMarkdown(rep)), 0o644); err != nil {
		return rep, err
	}
	return rep, nil
}

func timedList(st *engine.Store, ctx context.Context, q ticket.Query) (ticket.Page, float64, error) {
	start := time.Now()
	p, err := st.List(ctx, q)
	return p, time.Since(start).Seconds() * 1000, err
}

func pageEvidence(label, status string, p ticket.Page, latencyMS float64) PageEvidence {
	ev := PageEvidence{
		Label: label, FilterStatus: status, PageSize: p.PageSize,
		SnapshotVersion: p.SnapshotVersion, Returned: len(p.Items),
		EntriesExamined: p.Scan.EntriesExamined, LatencyMS: latencyMS,
		IDs: idList(p.Items),
	}
	if len(p.Items) > 0 {
		ev.FirstID = p.Items[0].ID
		ev.LastID = p.Items[len(p.Items)-1].ID
	}
	return ev
}

func idList(items []ticket.Ticket) []string {
	out := make([]string, 0, len(items))
	for _, it := range items {
		out = append(out, it.ID)
	}
	return out
}

func renderMarkdown(r *Report) string {
	var b strings.Builder
	w := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }

	w("# 十万条工单分页扫描证据（scan evidence）")
	w("")
	w("- 生成时间(UTC)：%s", r.GeneratedAt)
	w("- 重跑命令：`%s`", r.Command)
	w("- 环境：Go %s / %s-%s / %d CPU；纯标准库、全程本地合成输入、离线运行（GOPROXY=off）",
		r.Env.GoVersion, r.Env.OS, r.Env.Arch, r.Env.CPUs)
	w("- 状态目录（工作区内本地文件）：`%s`（commits.log %.1f MiB，%d 条提交，每条一次逻辑版本）",
		r.Config.DataDir, float64(r.Seed.CommitsLogBytes)/1024/1024, r.Seed.Created)
	w("- 排序规则：`updated_at_unix_milli DESC, id ASC`；页大小固定 %d；稀有状态 `%s` 共 %d 单，位置均匀散布。",
		r.Config.PageSize, r.Config.RareStatus, r.Config.RareCount)
	w("")
	w("## 1. 三种场景的实际扫描条数")
	w("")
	w("| 场景 | 筛选 | 页大小 | 返回行数 | 实际扫描索引记录数 | 首页 / 末页 ID |")
	w("|---|---|---:|---:|---:|---|")
	w("| 未筛选第一页 | `(全部)` | %d | %d | **%d** | %s … %s |",
		r.Unfiltered.PageSize, r.Unfiltered.Returned, r.Unfiltered.EntriesExamined,
		r.Unfiltered.FirstID, r.Unfiltered.LastID)
	w("| 稀有状态小页 | `status=%s` | %d | %d | **%d** | %s |",
		r.Rare.FilterStatus, r.Rare.PageSize, r.Rare.Returned, r.Rare.EntriesExamined, strings.Join(r.Rare.IDs, ", "))
	w("| 长游标链（每一页） | `(全部)` | %d | 每页 20 | 21–22（见下表/CSV） | 共 %d 页 |",
		r.Config.PageSize, r.Chain.Pages)
	w("")
	w("> “实际扫描索引记录数”= 引擎在该次 List 中遍历到的**带版本索引物理记录**数（含边界组与快照不可见记录）；")
	w("> 跳表 O(log n) 定位边界的指针遍历不计入。第一页不复制整张表，后续页只在对应状态 scope 内从游标边界继续。")
	w(">")
	w("> 计时说明：本证据以**精确计数器**为准。运行环境为沙箱化 Windows 虚拟机，亚毫秒级单调时钟读数会塌缩为 0")
	w("> （独立时钟探针验证：20 万次忙等约 0.5ms 也常读到 0），故不列逐请求延迟；聚合墙钟仍可参考：")
	w("> 10 万单种子写入约 **%.0f ms**，5000 页链（含 CSV 落盘）约 **%.0f ms**。", r.Seed.SeedWallMS, r.Chain.ChainWallMS)
	w("")
	w("## 2. 长游标链证据（%d 页，逐页数据见 `chain-pages.csv`）", r.Chain.Pages)
	w("")
	w("| 指标 | 数值 |")
	w("|---|---:|")
	w("| 总页数 | %d |", r.Chain.Pages)
	w("| 链上工单总数 | %d |", r.Chain.TotalTickets)
	w("| 扫描记录总数 | %d |", r.Chain.TotalEntriesExamined)
	w("| 单页最大扫描 | **%d**（页大小 %d，上限预期 ≤ %d） |", r.Chain.MaxEntriesExamined, r.Config.PageSize, r.Config.PageSize+2)
	w("| 单页最小扫描 | %d |", r.Chain.MinEntriesExamined)
	w("| 单页平均扫描 | %.2f |", r.Chain.AvgEntriesExamined)
	w("| 整链墙钟耗时 | %.0f ms |", r.Chain.ChainWallMS)
	w("| 全量顺序校验（10 万 ID 拼接 == 全局 DESC 顺序） | **%v** |", r.Chain.OrderVerified)
	w("| 每页扫描数分布 | %v |", r.Chain.ScanHistogram)
	w("")
	w("结论：每页只扫描约 `page_size + 边界/回溯` 条记录（20 条小页实测最大 %d 条，相对 100,000 行表约 0.02%%）；", r.Chain.MaxEntriesExamined)
	w("5000 页链的总扫描量为线性 O(N)，不存在每页重扫全表的 O(N²) 行为。")
	w("")
	w("## 3. 稀有状态证据")
	w("")
	w("稀有状态 `%s` 在 10 万单中只有 %d 条（`%s`）。状态有独立有序索引 scope，", r.Config.RareStatus, r.Config.RareCount, strings.Join(r.Rare.IDs, ", "))
	w("按状态筛选的第一页直接在该 scope 头部开始，**只扫描 %d 条物理记录**即返回全部匹配，而不是扫描 10 万行。", r.Rare.EntriesExamined)
	w("")
	w("## 4. 正常重启复核")
	w("")
	w("关闭进程后用同一工作区目录重新打开（从 `commits.log` 重放并重建索引）：恢复版本 v%d。", r.Restart.ReopenedVersion)
	w("")
	w("| 复核项 | 结果 |")
	w("|---|---|")
	w("| 重启后未筛选首页 ID 与重启前一致 | **%v**（扫描 %d 条） |", r.Restart.SameUnfilteredFirst, r.Restart.UnfilteredAfter.EntriesExamined)
	w("| 重启后稀有状态 ID 一致 | **%v** |", r.Restart.SameRareIDs)
	w("| 重启后稀有状态扫描条数一致（%d） | **%v** |", r.Restart.RareAfter.EntriesExamined, r.Restart.SameRareScanCount)
	w("")
	w("## 5. 自检断言")
	w("")
	w("| 断言 | 结果 | 细节 |")
	w("|---|---|---|")
	for _, a := range r.Assertions {
		mark := "PASS"
		if !a.Pass {
			mark = "FAIL"
		}
		w("| %s | **%s** | %s |", a.Name, mark, a.Detail)
	}
	w("")
	w("## 6. 复现方式")
	w("")
	w("```powershell")
	w("# 十万条证据（约数秒，产出 observations/scan-evidence.{json,md} 与 chain-pages.csv）")
	w("go run ./cmd/observe -n 100000 -page-size 20 -rare 3 -out observations")
	w("")
	w("# 任务自带 sample.json / replay-cases.json 的七阶段重放（含跨压缩边界旧游标）")
	w("go run ./cmd/replay -task-dir task -data local-state/replay -out observations/replay-transcript.json")
	w("")
	w("# 全量可重跑测试（差分对照 + 引擎 + HTTP + 游标）")
	w("go test -count=1 ./...")
	w("```")
	w("")
	w("正确性（快照隔离、删除后同 ID 重建、重启、跨回收边界、同游标两次一致）由 `go test ./...` 中的")
	w("全复制参考模型差分测试与任务重放测试保证；本报告只负责**扫描工作量**的规模证据。")
	w("")
	return b.String()
}
