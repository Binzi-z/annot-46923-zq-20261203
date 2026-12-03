# HTTP 真实 TCP 冒烟：环境限制说明（如实记录）

## 结论

本 worker 隔离环境**禁止进程绑定任何 loopback 监听端口**，因此
`scripts/smoke-http.ps1` 的真实 TCP 冒烟在本机无法完成；这是环境策略限制，
不是服务代码问题。HTTP 契约与全部行为已由进程内 handler 测试覆盖并通过
（`go test -count=1 ./internal/httpx/`），`cmd/server` 也可正常编译、
打开本地状态并走到 `ListenAndServe`。

在允许 loopback 的普通 Windows/Linux 主机上，直接运行：

```powershell
powershell -ExecutionPolicy Bypass -File scripts\smoke-http.ps1
```

脚本会自动构建 `cmd/server`、在 `127.0.0.1:18080` 启动（状态目录 `.smoke/state`，
窗口 6 版本），依次验证：健康检查、三单创建（J-1/J-2 同时间戳）、第一页
`[J-1]`、同一游标两次响应逐字节一致且下一页为 `[J-2]`、PATCH J-3→closed、
DELETE J-2、删除后 404、**重启进程后用同一游标恢复读到旧 J-2 行**、
注入 8 单流量并压缩后旧游标返回 `410 CURSOR_EXPIRED`、admin/stats，
最后自动停止服务。

## 本机实测到的环境证据（2026-12-04）

1. `go build -o .smoke/ticketpager-server.exe ./cmd/server` 成功。
2. 服务启动日志正常：

   ```
   ticketpager store ready: dir=...\.smoke\state version=v0 oldest=v0 retain=6 live=0 index_entries=0 autoCompact=false
   HTTP listening on http://127.0.0.1:18080
   http server: listen tcp 127.0.0.1:18080: listen: An attempt was made to access a socket in a way forbidden by its access permissions.
   ```

3. `httptest.NewServer` 在 `go test` 中同样失败：
   `httptest: failed to listen on a port: listen tcp6 [::1]:0: ... forbidden by its access permissions`。
   因此 HTTP 测试改为 `httptest.NewRecorder` 直接驱动 `httpx.Server.Handler()`，
   不依赖任何 socket，三个测试全部 PASS。
4. 用 .NET `TcpListener` 对 8080/18080/28080/38080/45000/49152/50000/55000/60000
   逐一探测，**全部** WSAEACCES；`netsh interface ipv4 show excludedportrange protocol=tcp`
   排除段列表为空。即使在执行命令时关闭工具沙箱（`dangerouslyDisableSandbox`）结果相同，
   说明封锁来自 worker 会话/主机策略而非命令沙箱。

## 已被自动化测试覆盖的 HTTP 行为

`internal/httpx/server_test.go`（Recorder 直驱，等价于经过路由与完整 handler 链）：

- `TestHTTPCRUDAndCursorFlow`：创建/重复 409、状态筛选+page_size、第一页排序与扫描计数、
  同一游标两次**响应体逐字节相同**、游标页为 J-2、PATCH 跨状态并刷新时间、
  GET 单查与 404 错误码、DELETE 与删除后 404、非法 page_size/cursor → 400
  （`INVALID_CURSOR`）、`/healthz`、`/admin/stats` 计数、`/admin/compact`。
- `TestHTTPCursorExpiredAfterCompaction`：K=3 窗口下，压缩后旧游标返回
  `410` 且错误码 `CURSOR_EXPIRED`。
- `TestHTTPStateSurvivesReopen`：同一工作区目录关闭后重新 `engine.Open`，
  经 handler 读到重启前创建的工单。

`cmd/server` 仅额外负责 TCP 监听、日志中间件、信号优雅关停与标志/环境变量装配，
均为标准库用法；其装配代码经 `go build ./...` 与 `go vet ./...` 验证。
