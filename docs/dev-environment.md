# 开发环境与本地门禁

本文记录 `drpc-nats` 的本地工具链、提交前门禁、基准基线与常见坑。目标是把仓库交给另一台机器或另一个会话时，能照着本文复现同一套结果。

状态：2026-12-21 验证；Windows 11 + PowerShell 7；Go 1.27.5（`go.mod` 为 `go 1.27.0` + `toolchain go1.27.5`）；golangci-lint v2.15.0；protoc 33.5；WSL2 Ubuntu（Go 1.27.5 linux/amd64，含 gcc，用于 `-race` 与 386 vet）。测试不依赖外部 `nats-server` 可执行文件：`internal/natstest` 在进程内启动 `github.com/nats-io/nats-server/v2`（v2.15.4）。

## 1. 工具链

| 工具 | 版本 | 用途 |
|---|---|---|
| Go | 1.27.5（`toolchain go1.27.5`） | 构建、测试、`go vet`、基准与 fuzz |
| golangci-lint | v2.15.0 | 提交前 lint 门禁（`0 issues`） |
| protoc | 33.5 | 重新生成 `internal/testpb` 的测试桩 |
| `protoc-gen-go` | v1.36.12 | 生成 `echo.pb.go` |
| `protoc-gen-go-drpc` | v0.0.34 | 生成 `echo_drpc.pb.go` |
| gcc（WSL） | 发行版自带 | `-race` 需要 cgo |
| nats-server | 不需要单独安装 | 测试内嵌 `nats-server/v2 v2.15.4` |

`go.mod` 的 `go` 行是 1.27.0（n-1 与依赖最高要求 `nats-server/v2 v2.15.4` 的较大值），`toolchain` 固定为 1.27.5，原因见 ADR-011。如果本机默认 `go` 是更新版本（例如 1.28rc），Windows 上跑测试前把 1.27.5 的 `bin` 目录放到 `PATH` 最前并设 `GOTOOLCHAIN=local`，否则 `goleak` 会对新版 `internal/poll` 的后台 goroutine 误报。示例（路径按本机调整）：

```powershell
$env:PATH = '<go1.27.5>\bin;' + $env:PATH
$env:GOTOOLCHAIN = 'local'
$env:GOMODCACHE = '<module cache>'
$env:GOPROXY = 'https://goproxy.cn,direct'
go version   # go version go1.27.5 windows/amd64
```

## 2. 提交前门禁

全部要绿，缺一不可：

```powershell
cd E:\Opensource\rpc-labs\drpc-nats

# 1) 格式：应无输出
gofmt -l .

# 2) vet
go vet ./...

# 3) lint：必须 0 issues
golangci-lint run ./...

# 4) 文档一致性（ADR 编号/引用、相对链接、CHANGELOG [Unreleased]）
go test -run '^TestDocumentationConsistency$' -count=1 .

# 5) 全套测试（非 race）；TestMain 最后检查 goroutine/NATS server/堆/fd 泄漏
go test -count=1 -timeout=5m ./...

# 6) 竞态；Windows 需 gcc，Linux/WSL 与 CI 同口径
go test -race -count=1 -timeout=20m ./...
```

说明：

- **为什么 `-timeout=5m`**：Go 默认测试超时是 10 分钟，出问题时等太久；全套测试本机约 4 秒，5 分钟足够且能快速失败。
- **`gofmt -l .`**：PowerShell 不会展开 `*.go`，直接写 `.` 由 gofmt 递归即可；需要写回时用 `gofmt -w .`。
- **lint 阈值**：`gocyclo.min-complexity: 15`、`funlen` 100 行 / 60 语句、`dupl` 100 token。库代码的复杂函数已拆分到阈值以内；`gosec` 的整数转换告警只在值已被显式校验后以 `//nolint:gosec // 原因` 豁免，`nolintlint` 要求指定 linter 且写明原因。测试文件排除 `dupl`/`funlen`/`gocyclo`/`gosec`/`unparam`，协议测试额外排除 `canonicalheader`/`gosec`（故意构造非规范 header 与畸形帧）。
- **`TestMain` 的四道泄漏检查**：`goleak`（忽略 `nats.go` 的 `flusher`/`waitForMsgs`/`readLoop`、`internal/poll.runtime_pollWait` 与 `os/signal.*`）、`internal/natstest.CheckClean()`（所有进程内 NATS server 必须已关闭）、`internal/testgate`（堆上限约 32 MiB，Linux 上检查 `/proc/self/fd`）、以及 `internal/testgate` 自身的测试。Windows 没有 `/proc/self/fd`，fd 检查在 WSL/CI 生效。
- **不在提交门禁里跑 fuzz**：CI 也不跑长 fuzz；改动帧解析或握手回复解析后，按 README 命令对四个目标各短跑 5 秒。

### 2.1 32 位兼容检查（386 vet）

库支持 32 位平台，测试常量也必须在 32 位 `int` 下可编译（`TestOptionValidation` 的越界窗口取 `1<<31 - 1`，在 386 上仍可表示且大于 1 GiB 上限）。Linux/WSL 示例：

```powershell
wsl bash -c 'cd /mnt/e/Opensource/rpc-labs/drpc-nats && export GOMODCACHE=/mnt/d/go-tpl/pkg/mod GOPROXY=https://goproxy.cn,direct && CGO_ENABLED=0 GOARCH=386 /usr/local/go/bin/go vet .'
```

注意用 `wsl bash -c` 而不是 `bash -lc`：登录 shell 会把 Windows 的 `PATH` 混进来，可能选到 `windows/amd64` 的 `go`。CI 的 `build` job 同样执行 `CGO_ENABLED=0 GOARCH=386 go vet .`。

### 2.2 竞态测试（`-race`）

`-race` 需要 cgo。CI 在 `ubuntu-latest` 上跑；本机可用 WSL2：

```powershell
wsl bash -c 'cd /mnt/e/Opensource/rpc-labs/drpc-nats && export CGO_ENABLED=1 GOMODCACHE=/mnt/d/go-tpl/pkg/mod GOPROXY=https://goproxy.cn,direct && /usr/local/go/bin/go test -race -count=1 -timeout=20m ./...'
```

`TestBenchmarkBudgets` 在 `-race` 下自动跳过：race 运行时会向同一套分配计数里分配，数值不具可比性。

## 3. 基准、调参扫描与分配预算

```powershell
# 记录性能（Windows 或 Linux 均可）
go test -run '^$' -bench . -benchtime 1s -benchmem .

# 分配预算门禁（只在 linux/amd64 生效；Windows 上会 skip）
go test -run '^TestBenchmarkBudgets$' -count=1 -v .

# 分片/窗口调参扫描与裸 NATS 上限（DRPCNATS_BENCH_SWEEP 门控；WSL 下建议 taskset 固定核）
DRPCNATS_BENCH_SWEEP=1 go test -run '^$' -bench '^BenchmarkTuning' -benchtime 2s -benchmem .
```

- 六个基准：NATS 路径的 `BenchmarkPingPong`（默认选项 8 字节往返）、`BenchmarkStream`（8 MiB 单向流，默认 chunk/window）、`BenchmarkDRPCUnary`（完整 drpc 一元 RPC，64 字节负载，经进程内 NATS）；以及一一对应的 loopback TCP 对照 `BenchmarkTCPPingPong`、`BenchmarkTCPStream`、`BenchmarkTCPDRPCUnary`。方法、优化前后 A/B、调参扫描、裸 NATS 上限与 caveat 见 [benchmarks.md](benchmarks.md) 与 ADR-018。
- 调参扫描由 `bench_tuning_test.go` 提供（`BenchmarkTuningStream`/`BenchmarkTuningPingPong`/`BenchmarkTuningUnary`/`BenchmarkTuningRawNATS`），只有设置 `DRPCNATS_BENCH_SWEEP=1` 才运行，普通 `go test -bench .` 不受影响。数据路径优化后（ADR-018）默认分片/窗口仍为 64 KiB / 4 MiB；批量流式场景可在两端同时设置 `WithChunkSize(256 KiB)`。
- `TestBenchmarkBudgets` 在非 `-race` 且 `linux/amd64` 时断言 `allocs/op` 与 `B/op` 上限，并打印 `ns/op`；其他平台跳过。**时间只记录不设闸**：共享 runner 的 `ns/op` 波动太大，而分配次数跨机器确定。CI 在 `-race` 全套之前先跑一次预算测试。
- 当前预算（`bench_budget_test.go`，linux/amd64，ADR-018 收紧后）：

| 基准 | allocs/op 上限 | B/op 上限 | linux/amd64 实测参考 |
|---|---|---|---|
| `BenchmarkPingPong` | 13 | 800 | 12 / 721 B |
| `BenchmarkStream` | 1200 | 21 MiB | 925 / 约 19.7 MB（`testing.Benchmark` 单次约 1021–1031 / 19.9 MB） |
| `BenchmarkDRPCUnary` | 32 | 3800 | 30 / 3385 B |

- 本机 Windows（i7-13700F，go1.27.5，单次 `-benchtime=1s -benchmem`）实测参考，不参与断言：`BenchmarkPingPong` 122 µs / 12 allocs / 725 B；`BenchmarkStream` 468 MB/s / 1120 allocs / 20.3 MB；`BenchmarkDRPCUnary` 134 µs / 30 allocs / 3404 B。TCP 对照同机单次约：`BenchmarkTCPPingPong` 13.6 µs、`BenchmarkTCPStream` 3.1 GB/s、`BenchmarkTCPDRPCUnary` 85 µs / 10 allocs / 1901 B。Windows 上调度、时间与分配计数都比 linux 更受运行时影响（Stream 的 allocs 比 linux 多约 100），只作数量级参考；跨平台比较请以 WSL/linux 固定核运行结果为准。
- 预算是有意留出余量的 ratchet：只有当热点路径多出一次分配或明显增长时才会失败。优化后应下调预算记录值，而不是只让它更松。

## 4. 重新生成测试桩

`internal/testpb/echo.proto` 定义了测试服务 `Echo`（`Unary`、`ClientStream`、`ServerStream`、`BidiStream`）与消息 `Message{bytes data = 1}`。修改 proto 后：

```bash
cd internal/testpb
protoc --go_out=paths=source_relative:. --go-drpc_out=paths=source_relative:. echo.proto
```

生成文件带 `// Code generated ... DO NOT EDIT.` 标记，`.golangci.yml` 对生成文件使用 `generated: lax`。文件头保留项目版权声明。

## 5. Soak 与发布前检查

`soak_test.go` 的 `TestSoak` 默认只跑 3 秒，随每次 `go test ./...` 执行；发布前需要显式加长。负载与判据见 ADR-017：并发工作协程交替新建/关闭会话与复用 `drpcpool`，循环执行小/中/大一元（大载荷跨窗口）、元数据、三种流、`drpcerr` 错误与取消，同时摘流协程反复 `StopAccepting`/`ResumeAccepting`；结束后检查 goroutine（基线 +8）与两次 GC 后堆增长（≤8 MiB），并要求每类操作都被执行过。

```powershell
# 短跑（默认 3 秒）已包含在全套测试中；单独跑并看检查点
go test -run '^TestSoak$' -count=1 -v -timeout=20m .

# 发布前长跑：非 race
$env:DRPCNATS_SOAK_DURATION = '10m'
go test -run '^TestSoak$' -count=1 -v -timeout=20m .
Remove-Item Env:DRPCNATS_SOAK_DURATION

# 发布前长跑：-race（Linux/WSL，按需加长）
DRPCNATS_SOAK_DURATION=3m go test -race -run '^TestSoak$' -count=1 -v -timeout=20m .
```

- `DRPCNATS_SOAK_DURATION`：Go duration，未设置默认 `3s`，`0` 跳过（例如只跑其它用例时）。`DRPCNATS_SOAK_WORKERS`：并发工作协程数，默认 4，范围 1–32。
- 拨号重试只针对 `nats.ErrNoResponders`、`ErrRefused` 与握手超时（`context.DeadlineExceeded`），每次退避 5ms；其他错误立即让 soak 失败并报告首个错误。
- 日志里的 `soak checkpoint` 行给出运行中的堆、goroutine 与累计操作计数；`soak done` 行给出相对基线的堆增长、goroutine 变化与最终计数。`dial_retries` 随摘流窗口产生，属于预期现象。

### 5.1 实测记录（2026-12-21，WSL2 linux/amd64，24 逻辑 CPU，Go 1.27.5；提交 `4eda1d9`，ADR-018 数据路径调优前）

| 运行 | 时长 | 会话 | 一元 | 元数据 | 应用错误 | 客户端流 | 服务端流 | 双向流 | 取消 | 摘流/恢复 | 拨号重试 | 堆增长 | goroutine |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 非 race | 5m | 98,230 | 58,936 | 19,648 | 19,644 | 19,648 | 19,646 | 19,644 | 19,644 | 2,967 / 2,967 | 61,462 | +1,224 KiB | 24 → 19 |
| `-race` | 3m | 33,845 | 20,304 | 6,772 | 6,768 | 6,772 | 6,772 | 6,768 | 6,764 | 1,778 / 1,777 | 32,606 | +865 KiB | 24 → 19 |

- 非 race 的 5 分钟运行用于发布前确认会话、订阅、定时器与连接池条目没有随运行时长的累积泄漏；`-race` 的 3 分钟运行用于确认同一负载在高并发摘流与取消下没有数据竞争。这两次长跑在 ADR-018 数据路径调优之前完成；ADR-018 改变了 credit 批量归还、写合并与接收队列，发布 v0.1.0 前需按 5.2 第 2 条重新执行长 soak 并更新本表（`go test ./...` 的默认 3 秒 `TestSoak` 已在每次全套测试中覆盖新数据路径）。
- soak 使用进程内 loopback NATS，只验证正确性与资源回收，不代表目标拓扑下带 TLS/跨主机链路的容量或尾延迟。
- `TestMain` 的 `goleak`、`natstest.CheckClean` 与 `testgate` 仍在 soak 之后兜底。
- 定时 nightly（`.github/workflows/nightly.yml`）默认运行 10 分钟 `-race` `TestSoak`，手动 `workflow_dispatch` 可设 `soak_duration`（校验 `0 < d ≤ 75m`），结束后以 `pgrep -x nats-server` 检查泄漏；本仓库没有外部 cluster/WAN 用例，nightly 只跑 soak，不设 cluster/WAN job。供应链更新由 `.github/dependabot.yml` 每周为 GitHub Actions 与 Go 模块提 PR。

### 5.2 v0.1.0 发布清单（待确认后执行）

1. 全套本地门禁通过：`gofmt -l .` 无输出、`go vet ./...`、`golangci-lint run ./...` 0 issues、`TestDocumentationConsistency`、`go test -count=1 ./...`、WSL `go test -race ./...`、`CGO_ENABLED=0 GOARCH=386 go vet .`、`TestBenchmarkBudgets` 与六个基准。
2. 发布前长 soak 通过并更新 5.1 的实测记录（非 race 至少 10 分钟，`-race` 至少 3 分钟；如改动负载或阈值需追加 ADR）。
3. 复核 `CHANGELOG.md`：把 `[Unreleased]` 定稿为 `## [v0.1.0] - YYYY-MM-DD`，同步比较链接；确认 `README.md` 的状态行不再写“尚未发布”，`SECURITY.md` 的支持范围与发布状态一致；`docs_test.go` 的规则随格式同步调整（若需要）。
4. 确认 `go.mod` 的 `go`/`toolchain`、依赖版本与 `LICENSE`、版权头一致；CI 的 `build`/`test`/`lint`/`vuln` 四个 job 在 `main` 上为绿，并至少手动触发一次 nightly（默认 10m `-race` soak）通过。
5. 由维护者确认后打带注释的 `v0.1.0` tag 并推送，在 GitHub 创建 Release（说明从 CHANGELOG 摘取）。**打 tag 与发布不在本地门禁或脚本中自动执行。**

## 6. 常见坑

- **CRLF**：仓库在 Windows 上 `core.autocrlf=true`，`gofmt -l` 与 diff 偶尔会受行尾影响；提交前以 `gofmt -l .` 无输出为准。
- **PowerShell 控制台编码**：默认代码页下控制台可能把中文显示成乱码；读写中文文档统一用 UTF-8 的编辑工具，不要依赖控制台回显判断文件内容。
- **WSL 的 localhost 警告**：启动 `wsl` 时若打印 localhost 代理相关提示，不影响命令结果；不要把 `wsl bash -lc` 用于构建（PATH 污染）。
- **测试用 NATS 服务器**：所有测试使用随机 loopback 端口的内嵌服务器，不连接外部 NATS，也不读取 `NATS_URL` 之类的环境变量。leaf node 与 ACL 测试同样在进程内启动 `nats-server`（`leaf_test.go`、`acl_test.go`），不依赖外部证书或服务；TLS/mTLS 与真实跨主机链路不在默认测试覆盖范围内。
- **`go test` 全绿但进程退出码非 0**：先看 `TestMain` 输出（`goleak`/NATS 清理/资源门禁），而不是只看 `ok` 行。
- **`go.sum`/`go.mod`**：依赖由 `go mod tidy` 维护；升级 `nats.go`/`nats-server` 后需重跑 386 vet、`-race` 与基准预算，并在 `docs/decisions.md` 追加 ADR（若触及版本策略或协议）。

## 7. 提交规范

- 提交前用 `git status`、`git diff --cached --stat` 确认文件清单；仓库按功能分块提交（传输、摘流、基准与部署文档等），保持每个提交可独立审阅。
- 提交信息使用祈使句；发布与打 tag 另行确认，不在本地门禁中自动执行。
- 不要把凭据、个人 NATS 地址或 `.env` 写进仓库与文档。
