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

## 3. 基准与分配预算

```powershell
# 记录性能（Windows 或 Linux 均可）
go test -run '^$' -bench . -benchtime 1s -benchmem .

# 分配预算门禁（只在 linux/amd64 生效；Windows 上会 skip）
go test -run '^TestBenchmarkBudgets$' -count=1 -v .
```

- 六个基准：NATS 路径的 `BenchmarkPingPong`（默认选项 8 字节往返）、`BenchmarkStream`（8 MiB 单向流，默认 chunk/window）、`BenchmarkDRPCUnary`（完整 drpc 一元 RPC，64 字节负载，经进程内 NATS）；以及一一对应的 loopback TCP 对照 `BenchmarkTCPPingPong`、`BenchmarkTCPStream`、`BenchmarkTCPDRPCUnary`。方法、实测数字与 caveat 见 [benchmarks.md](benchmarks.md)。
- `TestBenchmarkBudgets` 在非 `-race` 且 `linux/amd64` 时断言 `allocs/op` 与 `B/op` 上限，并打印 `ns/op`；其他平台跳过。**时间只记录不设闸**：共享 runner 的 `ns/op` 波动太大，而分配次数跨机器确定。CI 在 `-race` 全套之前先跑一次预算测试。
- 当前预算（`bench_budget_test.go`，linux/amd64）：

| 基准 | allocs/op 上限 | B/op 上限 | linux/amd64 实测参考 |
|---|---|---|---|
| `BenchmarkPingPong` | 26 | 2000 | 24 / 约 1.8 KB |
| `BenchmarkStream` | 2600 | 28 MiB | 2389 / 约 26.5 MB |
| `BenchmarkDRPCUnary` | 50 | 5500 | 47 / 约 5.1 KB |

- 本机 Windows（i7-13700F，go1.27.5）实测参考，不参与断言：`BenchmarkPingPong` 约 24 allocs/op、1844 B/op、65 µs/op；`BenchmarkStream` 约 3725 allocs/op、22.3 MB/op、778 MB/s；`BenchmarkDRPCUnary` 约 49 allocs/op、5318 B/op、161 µs/op。TCP 对照同机单次运行约：`BenchmarkTCPPingPong` 13 µs、`BenchmarkTCPStream` 3.1 GB/s、`BenchmarkTCPDRPCUnary` 87 µs / 10 allocs / 1902 B。单次运行的时间受机器负载影响较大（Windows 上 `BenchmarkPingPong` 曾在 65–120 µs 间波动），只作数量级参考；分配计数更稳定。
- 预算是有意留出余量的 ratchet：只有当热点路径多出一次分配或明显增长时才会失败。优化后应下调预算记录值，而不是只让它更松。

## 4. 重新生成测试桩

`internal/testpb/echo.proto` 定义了测试服务 `Echo`（`Unary`、`ClientStream`、`ServerStream`、`BidiStream`）与消息 `Message{bytes data = 1}`。修改 proto 后：

```bash
cd internal/testpb
protoc --go_out=paths=source_relative:. --go-drpc_out=paths=source_relative:. echo.proto
```

生成文件带 `// Code generated ... DO NOT EDIT.` 标记，`.golangci.yml` 对生成文件使用 `generated: lax`。文件头保留项目版权声明。

## 5. 常见坑

- **CRLF**：仓库在 Windows 上 `core.autocrlf=true`，`gofmt -l` 与 diff 偶尔会受行尾影响；提交前以 `gofmt -l .` 无输出为准。
- **PowerShell 控制台编码**：默认代码页下控制台可能把中文显示成乱码；读写中文文档统一用 UTF-8 的编辑工具，不要依赖控制台回显判断文件内容。
- **WSL 的 localhost 警告**：启动 `wsl` 时若打印 localhost 代理相关提示，不影响命令结果；不要把 `wsl bash -lc` 用于构建（PATH 污染）。
- **测试用 NATS 服务器**：所有测试使用随机 loopback 端口的内嵌服务器，不连接外部 NATS，也不读取 `NATS_URL` 之类的环境变量。leaf node 与 ACL 测试同样在进程内启动 `nats-server`（`leaf_test.go`、`acl_test.go`），不依赖外部证书或服务；TLS/mTLS 与真实跨主机链路不在默认测试覆盖范围内。
- **`go test` 全绿但进程退出码非 0**：先看 `TestMain` 输出（`goleak`/NATS 清理/资源门禁），而不是只看 `ok` 行。
- **`go.sum`/`go.mod`**：依赖由 `go mod tidy` 维护；升级 `nats.go`/`nats-server` 后需重跑 386 vet、`-race` 与基准预算，并在 `docs/decisions.md` 追加 ADR（若触及版本策略或协议）。

## 6. 提交规范

- 提交前用 `git status`、`git diff --cached --stat` 确认文件清单；仓库按功能分块提交（传输、摘流、基准与部署文档等），保持每个提交可独立审阅。
- 提交信息使用祈使句；发布与打 tag 另行确认，不在本地门禁中自动执行。
- 不要把凭据、个人 NATS 地址或 `.env` 写进仓库与文档。
