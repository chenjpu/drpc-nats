# drpc-nats

[![Go Reference](https://pkg.go.dev/badge/github.com/chenjpu/drpc-nats.svg)](https://pkg.go.dev/github.com/chenjpu/drpc-nats)
[![CI](https://github.com/chenjpu/drpc-nats/actions/workflows/ci.yml/badge.svg)](https://github.com/chenjpu/drpc-nats/actions/workflows/ci.yml)
[![Go Version](https://img.shields.io/github/go-mod/go-version/chenjpu/drpc-nats)](https://github.com/chenjpu/drpc-nats/blob/main/go.mod)
[![License](https://img.shields.io/github/license/chenjpu/drpc-nats)](LICENSE)

`drpc-nats` 把 [NATS](https://nats.io) 当作一条**可靠、有序的字节管道**，为 [storj.io/drpc](https://github.com/storj/drpc) 提供 `net.Listener` / `net.Conn` 传输适配。它**不修改 drpc、不定义新的 RPC 线协议**：drpc 原有的 `drpcconn`、`drpcserver`、`drpcmux`、`drpcpool`、`drpcwire`、元数据与错误码全部原样复用，NATS 只负责在两个端点之间搬运字节。

> **状态**：开发中，尚未发布首个版本。协议版本为 v1，Go API 在 v0.1.0 之前仍可能调整。当前目标 Go 版本为 1.27.0（`toolchain go1.27.5`），见 [`docs/decisions.md`](docs/decisions.md) 的 ADR-011。

## 工作原理

```text
客户端                                                          服务端
pb.Client ── drpcconn.Conn ── drpc-nats session ═══ NATS ═══ session ── net.Listener ── drpcserver.Serve
                                 (net.Conn)                 五个 subject                (net.Conn)
```

一次 drpc 连接对应一个 drpc-nats 会话；每个会话使用五个 NATS subject：

| Subject | 用途 |
|---|---|
| `<prefix>.<service>` | 打开会话（`OPEN` 请求），listener 以 queue group 订阅 |
| `<prefix>.<service>.c2s.<sid>` | 客户端 → 服务端的 DATA / FIN 帧 |
| `<prefix>.<service>.s2c.<sid>` | 服务端 → 客户端的握手回复、DATA / FIN 帧 |
| `<prefix>.<service>.ctrl.c2s.<sid>` | 客户端 → 服务端的 CREDIT / PING / PONG 控制帧 |
| `<prefix>.<service>.ctrl.s2c.<sid>` | 服务端 → 客户端的 CREDIT / PING / PONG 控制帧 |

`<sid>` 是客户端为每个会话生成的 16 字节随机数的 32 位小写十六进制。`<prefix>` 默认 `drpc`，`<service>` 是单段 subject token。完整线格式、握手、流控与失败模型见 [`docs/protocol.md`](docs/protocol.md)。

## 快速开始

```bash
go get github.com/chenjpu/drpc-nats
```

服务端：`Listen` 返回 `drpcnats.Listener`（内嵌 `net.Listener`），可以直接交给 `drpcserver.Serve`。`Serve` 在 `ctx` 取消时会关闭 listener 并等待所有会话退出。需要优雅摘流时，在实例不再接收新流量时调用 `lis.StopAccepting()`：它把本实例移出 queue group，新客户端不会再被路由过来，而已有会话继续服务（见 [API](#api)）。

```go
nc, err := nats.Connect(nats.DefaultURL)
if err != nil {
	return err
}
defer nc.Close() // drpc-nats 借用 nc，从不关闭它

lis, err := drpcnats.Listen(nc, "echo")
if err != nil {
	return err
}

mux := drpcmux.New()
if err := testpb.DRPCRegisterEcho(mux, &echoServer{}); err != nil { // 你自己的生成代码
	return err
}
return drpcserver.New(mux).Serve(ctx, lis)
```

客户端：`Dial` 返回一个 `net.Conn`，交给 `drpcconn.New`，之后就是普通的 drpc 客户端。

```go
nc, err := nats.Connect(nats.DefaultURL)
if err != nil {
	return err
}
defer nc.Close()

raw, err := drpcnats.Dial(ctx, nc, "echo")
if err != nil {
	return err
}
conn := drpcconn.New(raw)
defer conn.Close()

client := testpb.NewDRPCEchoClient(conn)
out, err := client.Unary(ctx, &testpb.Message{Data: []byte("hello")})
```

并发：drpc 的约定是**一个 `drpc.Conn` 同一时刻只能有一个进行中的调用或流**，并发请用 `drpcpool`。连接池的 dial 函数返回 `drpcconn.New(raw)` 即可：

```go
pool := drpcpool.New[string, *drpcconn.Conn](drpcpool.Options{Capacity: 8})
defer pool.Close()

conn := pool.Get(ctx, "echo", func(ctx context.Context, _ string) (*drpcconn.Conn, error) {
	raw, err := drpcnats.Dial(ctx, nc, "echo")
	if err != nil {
		return nil, err
	}
	return drpcconn.New(raw), nil
})
client := testpb.NewDRPCEchoClient(conn)
```

被取消的进行中调用会让 drpc 关闭整条客户端连接（drpc 自身的语义，与传输无关）；`drpcpool` 会自动跳过已阻塞/已关闭的连接并重新拨号。

可运行示例：[`examples/echo`](examples/echo/README.md) 自带 `echopb` 生成代码与 Echo 服务实现（一元、客户端流、服务端流、双向流、元数据、`drpcerr` 错误码）。默认 demo 模式在进程内启动一个随机端口的 `nats-server`，无需外部依赖即可运行：

```bash
go run ./examples/echo
```

示例会依次演示一元调用、元数据、`drpcerr` 应用错误、三种流、`drpcpool` 并发与 `StopAccepting`/`ResumeAccepting` 摘流/恢复。连接已有 NATS 或分进程运行服务端/客户端的方式见 [`examples/echo/README.md`](examples/echo/README.md)。取消与更多失败路径的端到端测试见 [`e2e_test.go`](e2e_test.go)。

## API

```go
type Listener interface {
	net.Listener
	StopAccepting() error
	ResumeAccepting() error
}

func Listen(nc *nats.Conn, service string, opts ...Option) (Listener, error)
func Dial(ctx context.Context, nc *nats.Conn, service string, opts ...Option) (net.Conn, error)
```

`Listen` 返回的 `Listener` 的 `Accept` 返回 `net.Conn`；`Close` 幂等，取消订阅 open subject，并关闭该 listener 已创建的全部会话（包括已接受和尚未接受的），但不会关闭借用的 `*nats.Conn`。当借用的 NATS 连接永久关闭/断开（`DISCONNECTED`/`CLOSED`，含 `nc.Drain()`）或 open 订阅意外关闭/成为慢消费者时，listener 会自动关闭：`Accept` 返回 `net.ErrClosed`，其上会话被失败（连接已死时，`ErrClosed`）或优雅关闭（仅 open 订阅慢消费者时）；`RECONNECTING` 不关闭 listener（旧会话立即以 `ErrClosed` 失败，重连后继续接受新会话）。自动关闭后 `StopAccepting`/`ResumeAccepting` 返回 `ErrClosed`，需要时重新 `Listen`。

摘流与恢复（ADR-015）：

- `StopAccepting` 幂等：取消 open subject 的 queue group 订阅并 `Flush`，返回后 NATS 不再把新 `OPEN` 路由到本 listener。同服务同组的其他 listener 照常接单；没有其他 listener 时，新 `Dial` 返回包装 `nats.ErrNoResponders` 的错误。它**不关闭已有会话**，包括已建立但尚未被 `Accept` 取走的会话；若某条 `OPEN` 在摘流发生时已经投递到本 listener，则回 `REFUSE busy`（原因 `listener is not accepting sessions`）。
- `ResumeAccepting` 幂等：以原 queue group 重新订阅 open subject 并等待订阅生效；之后新 `Dial` 重新有机会落到本 listener。
- `Close` 之后（或 listener 自动关闭之后）调用 `StopAccepting` 或 `ResumeAccepting` 返回包装 `net.ErrClosed` 的 `ErrClosed`；在摘流状态下直接 `Close` 仍会关闭全部会话。已有会话不会迁移到其他 listener；要交给其他实例需由客户端重新 `Dial`（`drpcpool` 会跳过已关闭的连接）。

`Dial` 返回的 `net.Conn` 完整支持 `Read`/`Write`/`Close` 与三个 deadline 方法，`Close` 幂等且不影响共享的 `*nats.Conn`。

| 选项 | 默认值 | 适用方 | 说明 |
|---|---|---|---|
| `WithPrefix(string)` | `drpc` | 双方 | subject 前缀，点分 token，每段限 `[A-Za-z0-9_-]` |
| `WithChunkSize(int)` | 64 KiB | 双方 | 单条 DATA 消息的最大负载；实际取配置值、对端提议、NATS `MaxPayload-9` 与 16 MiB 上限的最小值 |
| `WithWindow(int)` | 4 MiB | 双方 | 每个方向的接收窗口字节数，范围 `[1, 1 GiB]` |
| `WithMaxSessions(int)` | 1024 | listener | 并发会话上限（含建立中、待 Accept 与已 Accept 的会话），超出回 `REFUSE busy` |
| `WithAcceptBacklog(int)` | 64 | listener | 已建立但尚未被 `Accept` 取走的会话上限，超出回 `REFUSE busy` |
| `WithHandshakeTimeout(time.Duration)` | 5s | listener / Dial | `Listen` 用它等待 open 订阅生效；`Dial` 用它限制整个 `OPEN` 往返 |
| `WithHeartbeatInterval(time.Duration)` | 20s | 双方 | 客户端每隔该间隔发送 `PING`；服务端不主动 ping |
| `WithSessionIdleTimeout(time.Duration)` | 60s | 双方 | 超过该时长没有收到对端任何数据或控制帧即以 `ErrIdleTimeout` 失败；与心跳必须同时为 0 或同时为正且心跳严格更短 |
| `WithQueueGroup(string)` | 服务名 | listener | open subject 上的 NATS queue group；同服务同组的多个 listener 分摊新会话 |
| `WithErrorHandler(func(error))` | 无 | 双方 | 后台失败（协议错误、空闲超时、NATS 断开、慢消费者等）、坏 `OPEN` 与 `REFUSE`/`FIN` 发布失败的回调；在 NATS 回调 goroutine 中执行，不得阻塞；回调自身 panic 会被隔离在该回调边界（恢复并计数），不会拖垮 NATS goroutine |

导出的错误：`ErrClosed`（同时包装 `net.ErrClosed`）、`ErrProtocol`、`ErrRefused`、`ErrIdleTimeout`、`ErrSlowConsumer`。`Dial` 在无人监听服务时返回包装 `nats.ErrNoResponders` 的错误，握手超时返回包装 `context.DeadlineExceeded` 的错误，被拒绝时返回包装 `ErrRefused` 并附带拒绝码与原因。常量 `DefaultPrefix`、`DefaultChunkSize`、`DefaultWindow`、`DefaultMaxSessions`、`DefaultAcceptBacklog`、`DefaultHandshakeTimeout`、`DefaultHeartbeatInterval`、`DefaultSessionIdleTimeout` 给出上表默认值。

超时类选项（`WithHandshakeTimeout`、`WithHeartbeatInterval`、`WithSessionIdleTimeout`）必须为正且不超过约 292 年（`MaxInt64` 纳秒取整到毫秒）；所有选项都在 `Listen`/`Dial` 入口校验，非法值返回错误且不产生任何 NATS 流量。

默认值来源：`DefaultChunkSize`（64 KiB）与 drpc 自身的分帧默认值一致（`drpcwire.SplitData` 在 `n == 0` 时按 64 KiB 分片）；`DefaultWindow`（4 MiB）与 `drpcwire.ReaderOptions.MaximumBufferSize` 的默认值一致（每个方向的接收窗口对应 drpc 缓冲一个完整包所需的上限）。其余参数在 drpc 中没有对应定义（`drpcmanager.Options.InactivityTimeout` 默认 0 且只约束等待调用开始，`drpcwire.NewWriter` 的 4 KiB 只是内部写缓冲），按本项目的建议值处理，核对记录见 ADR-014。

性能调优（ADR-018）：默认分片/窗口在优化后保持不变；分片/窗口扫描显示延迟对小分片/大窗口不敏感，而 8 MiB 单向流在 256 KiB 分片下从默认 64 KiB 的约 2.0 GB/s 提到约 2.3–2.4 GB/s（分配约 925 → 360 allocs/op），窗口超过 4 MiB 没有可测收益。**批量流式传输**（大消息、大文件）建议两端同时设置 `WithChunkSize(256 KiB)`；调参方法与实测见 [`docs/benchmarks.md`](docs/benchmarks.md)。一元 RPC 已优化到约 47 µs（同机 loopback TCP 的约 1.6 倍），流式吞吐仍受 NATS 管道自身约 2–2.4 GB/s 的天花板限制，需要更高吞吐请并行多个会话（`drpcpool`）。

## 部署

- 同集群、私有云/混合云的两种接法（出站 NATS 连接或私有云内 leaf node）、readiness + `StopAccepting`/`ResumeAccepting` 编排示例、TLS/认证、限额与故障处理见 [`docs/deployment.md`](docs/deployment.md)。
- NATS subject 权限按服务命名空间 `<prefix>.<service>` 授权，最小权限表见 [`docs/deployment.md`](docs/deployment.md) §4，并由 `acl_test.go` 测试覆盖。`Listen` 的 open 订阅权限错误只经 NATS 异步错误通道上报，请为两侧的 `*nats.Conn` 配置 `nats.ErrorHandler`。
- leaf node 拓扑（hub + leaf）下的会话往返、drpc 一元 RPC 与摘流/恢复由 `leaf_test.go` 覆盖。

## 语义与保证

- **有序、单方向不重不漏**：每个数据 subject 上的帧带从 0 开始、逐帧加 1 的序号（`FIN` 也占一个序号）。出现缺口、重复、乱序、`FIN` 之后的任何帧或畸形帧，接收方立即以 `ErrProtocol` 终止会话，效果等同 TCP reset。core NATS 不重传，因此序号缺口不可能被悄悄容忍。
- **基于 credit 的字节级流控**：发送方的初始 credit 为 0，只由接收方的 `CREDIT` 帧增长；接收方保证未读缓冲不超过自己宣告的窗口，应用 `Read` 消费数据后按 `max(W/4, 1)` 字节批量归还 credit（低于阈值的小读取不逐次发控制帧；`credit + consumed + 未读缓冲 = W` 的不变量保证发送方不会因此停顿）。`CREDIT` 使发送方 credit 超过 1 GiB，或对端发送超过窗口的数据，都是协议错误。
- **写合并与零拷贝接收**：`Write` 把字节追加进会话复用的待发布缓冲，填满协商分片（`chunk_eff`）即发布为一条 DATA 帧；小于 1 KiB 的单独写入同步发布以保持请求/响应延迟，较大写入（或缓冲已有数据时）会与后续写入合并，由填满分片、`Read` 阻塞前刷新、100 µs 定时器或 `Close` 兜底发布。因此 `Write` 返回时数据可能仍在待发布缓冲中，异步刷新发现的发布失败经 `WithErrorHandler` 与后续 `Read`/`Write` 报告。接收端直接按到达顺序持有 NATS 消息负载切片，`Read` 时拷出、读完即释放，不再把负载二次复制进会话缓冲。
- **半关闭与排空**：本地 `Close` 会先发布仍在待发布缓冲中的字节并等待已进入 `Write` 的分片按序发出，再发送 `FIN`，随后释放订阅与定时器；收到对端 `FIN` 后已缓冲的数据仍可读完，之后 `Read` 返回 `io.EOF`，再 `Write` 返回 `ErrClosed`。
- **失败即整条会话**：首个失败生效（本地已正常关闭除外），阻塞中的 `Read`/`Write` 被唤醒并返回该错误，随后以同样错误经由 `WithErrorHandler` 报告一次。NATS 连接进入 `DISCONNECTED`/`RECONNECTING`/`CLOSED` 或排空、数据或控制订阅任一个被关闭映射为 `ErrClosed`；任一订阅被 NATS 判定为慢消费者（开始丢消息）映射为 `ErrSlowConsumer`。`RECONNECTING` 时立即失败会话而不是等待丢帧后的序号错误或空闲超时，因为断线期间丢失的帧无法补齐，心跳会掩盖停滞（见 ADR-020）。
- **异常终止与资源回收**：本端会话在本地 `Close`、失败、NATS 连接状态变化、订阅关闭或 listener 关闭时释放定时器、订阅、缓冲与 watcher；本端进程崩溃时内存、goroutine、定时器与 NATS 连接由操作系统回收，NATS 删除该客户端的订阅，对端依靠 NATS 连接状态或默认 20s/60s 心跳/空闲超时回收。listener 随 NATS 连接永久关闭（或 open 订阅丢失）自动关闭。心跳与空闲超时同为 0、收到对端 `FIN` 后不本地关闭、或握手阶段被放弃且服务端未 `Accept` 的会话存在保留到本地关闭的残余边界，标准用法见 [`docs/deployment.md`](docs/deployment.md) §8.1。
- **服务端会话粘性**：一个会话从建立到结束只属于接收 `OPEN` 的那个 listener。多个 listener 使用相同服务名与 queue group 时，NATS 会把不同的 `OPEN` 随机分摊给它们；这是无状态的分摊，不是同一会话的迁移，也不提供最少连接或加权策略。`StopAccepting` 只把 listener 移出 queue group，不影响已有会话。
- **并发模型**：drpc 每个 `drpc.Conn` 同时只跑一个调用或流；并发 RPC 用 `drpcpool`，每次 `Dial` 建立一个独立会话，彼此互不阻塞。

## 非目标与限制

- **不与 TCP drpc 或其他 drpc 传输互通**；两端都必须使用 drpc-nats。
- **不支持跨断线续传、重传、漫游或会话迁移**。NATS 连接断开/进入重连时两端已有会话立即以 `ErrClosed` 失败（不等待丢帧后的协议错误）；listener 在重连完成后继续接受新 `Dial`，旧连接不可复用。要重试请在上层重新 `Dial` 并发起 RPC。
- **不提供 exactly-once / 持久化**：完全依赖 core NATS 的 at-most-once 投递；不使用 JetStream。
- **不做每条 RPC 独立 subject 路由**：会话内所有 drpc 帧都走固定的数据/控制 subject，因此 NATS 在这里是字节管道，不能按 RPC 方法做 subject 级 ACL 或按方法负载均衡。若需要这些能力，应另做“每 RPC 一 subject”的传输（见 ADR-001）。
- **没有内建加密与对端认证**：TLS、账号与 subject 权限由 NATS 部署提供。任何能向会话 subject 发布消息的客户端都能注入帧，请用 NATS 权限把服务前缀/账号隔离开；会话 ID 使用 128 位随机数，且 listener 只向由 `sid` 派生出的 `s2c` subject 回复，避免被当作反射放大器。
- **单连接吞吐受 NATS 客户端与服务器单连接上限约束**；需要更高并发时开多个会话。
- **慢消费者与断线是致命错误**，不会自动降级或重试。
- **不内建健康检查探针、加权/最少连接调度或自动故障转移**：queue group 只做随机分摊；`StopAccepting` 提供由外部探针或编排系统驱动的摘流，已有会话不迁移，`Dial` 在被拒绝或无人监听时也不会自动改投其他服务。
- **不内建日志、指标与限流**：`WithErrorHandler` 是唯一的后台错误出口，在 NATS 调度 goroutine 上调用且不得阻塞；回调 panic 会被隔离并计数，但持续坏帧会持续触发回调，日志采样与速率限制由部署侧完成。
- **入站数据有硬上限**：`REFUSE` 超过 259 字节（3 字节头 + 256 字节原因）按协议错误处理；分片 ≤ 16 MiB、窗口与 credit 累计 ≤ 1 GiB；握手、心跳、空闲超时最大约 292 年，超出在 `Listen`/`Dial` 入口拒绝。漏洞报告渠道与已知边界见 [`SECURITY.md`](SECURITY.md)。

## 测试与门禁

```bash
# 单元、生命周期、协议白盒、端到端（真实 drpc 生成代码经进程内 NATS）
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
golangci-lint run ./...

# 基准与分配预算（NATS 基准 + TCP 对照基准，见 docs/benchmarks.md）
go test -run '^$' -bench . -benchtime 1s -benchmem .
go test -run '^TestBenchmarkBudgets$' -count=1 -v .

# 分片/窗口调参扫描（DRPCNATS_BENCH_SWEEP 门控，普通 -bench . 不包含）
DRPCNATS_BENCH_SWEEP=1 go test -run '^$' -bench '^BenchmarkTuning' -benchtime 2s -benchmem .

# 示例测试（demo 与 server/client 模式；在进程内 NATS 上运行）
go test -count=1 ./examples/...

# 长时间 soak：默认 TestSoak 的 3 秒短跑已包含在 go test ./... 中；
# 发布前用环境变量加长（PowerShell 写法与实测见 docs/dev-environment.md）
DRPCNATS_SOAK_DURATION=10m go test -run '^TestSoak$' -count=1 -v -timeout=20m .
DRPCNATS_SOAK_DURATION=3m go test -race -run '^TestSoak$' -count=1 -v -timeout=20m .

# 帧解析/握手回复 fuzz（各 5 秒即可覆盖入口）
go test -run '^$' -fuzz '^FuzzParseDataFrame$' -fuzztime 5s .
go test -run '^$' -fuzz '^FuzzParseOpen$' -fuzztime 5s .
go test -run '^$' -fuzz '^FuzzParseHandshakeReply$' -fuzztime 5s .
go test -run '^$' -fuzz '^FuzzParseCredit$' -fuzztime 5s .
```

- 测试在进程内启动真实 `nats-server`（`internal/natstest`），不依赖外部服务；除传输/摘流/端到端外，还覆盖 hub+leaf 的 leaf node 拓扑（`leaf_test.go`）、最小权限/越权拒绝/租户前缀隔离（`acl_test.go`），以及异常终止后的资源回收（`lifecycle_test.go`、`lifecycle_internal_test.go`、`security_internal_test.go`）。专门的故障注入测试（`fault_test.go`、`fault_internal_test.go`，ADR-021）通过脚本化对端或精确的订阅/连接状态注入故障，并在每个故障后统一核对终态错误、`WithErrorHandler` 上报、订阅数回落、缓冲与定时器释放、`WithMaxSessions` 名额与 listener 关闭语义：会话 data/control 与 listener open 订阅的慢消费者（`SetPendingLimits` + 阻塞回调，真实 `nats.go` `SubscriptionSlowConsumer` 事件）、数据/控制协议违规后的资源释放、无人 `Accept` 的握手会话按空闲超时回收、`Dial` 握手超时/上下文到期后的回复订阅释放与迟到 `ACCEPT` 忽略、drpc 一元 handler 阻塞期间服务端 NATS 连接关闭（handler 取消失败返回、listener 自动关闭、`drpcserver.Serve` 返回）、`drpcpool` 在取消拆连接后重新拨号、以及关闭 leaf `nats-server` 后 leaf 侧 listener 自动关闭与 hub 侧客户端按空闲超时回收。生命周期测试还包括：真实子进程 `Kill()` 验证服务端按空闲超时回收会话、释放 `WithMaxSessions` 名额并取消订阅；NATS 连接关闭/排空、NATS server 关闭与同端口重启；数据/控制/open 订阅意外关闭时会话与 listener 的收尾；`terminate` 释放发送与接收缓冲；`TestMain` 的 `goleak` 与资源门禁兜底。
- TCP 对照基准（`BenchmarkTCPPingPong`、`BenchmarkTCPStream`、`BenchmarkTCPDRPCUnary`）与 NATS 基准成对运行；优化前后对比、调参扫描与 caveat 见 [`docs/benchmarks.md`](docs/benchmarks.md)（ADR-016、ADR-018）。
- `TestMain` 在所有测试结束后运行 `goleak`、NATS 服务端清理检查与 `internal/testgate` 资源门禁（goroutine、堆、描述符）。
- `TestSoak`（`soak_test.go`）默认跑 3 秒短 soak：并发工作协程交替新建/关闭会话与复用 `drpcpool`，循环执行一元（含跨窗口大载荷）、元数据、三种流、`drpcerr` 错误与取消，同时摘流器反复 `StopAccepting`/`ResumeAccepting`；结束后按基线检查 goroutine 与堆增长。`DRPCNATS_SOAK_DURATION` 调整时长（`0` 跳过），`DRPCNATS_SOAK_WORKERS` 调整并发（默认 4，范围 1–32）。实测与发布前长时间 soak 记录见 [`docs/dev-environment.md`](docs/dev-environment.md)。
- 文档结构检查 `TestDocumentationConsistency` 校验 ADR 编号连续唯一、文档相对链接可达（含 `SECURITY.md`）、CHANGELOG 含 `[Unreleased]`。
- `security_internal_test.go` 覆盖安全与鲁棒性回归：会话 ID 的形状与唯一性、`WithErrorHandler` 回调 panic 在 listener 与 session 路径上的隔离、`REFUSE`/`FIN` 发布失败上报、`terminate` 释放接收与发送缓冲；`TestOptionValidation` 覆盖负值、上限边界与心跳/空闲组合，fuzz 种子包含超长 `REFUSE`。
- CI 见 [`.github/workflows/ci.yml`](.github/workflows/ci.yml)：`build`（含 `GOARCH=386` vet）、`test`（文档检查、分配预算、`-race`、`nats-server` 泄漏检查）、`lint`（golangci-lint v2.15.0）、`vuln`（govulncheck，固定 Go 1.27.5）。定时任务见 [`.github/workflows/nightly.yml`](.github/workflows/nightly.yml)：每日与手动触发（默认 10 分钟，手动上限 75 分钟）的 `-race` `TestSoak`、时长校验与 `pgrep -x nats-server` 泄漏检查；`.github/dependabot.yml` 每周更新固定 SHA 的 Actions 与 Go 模块。
- 本地环境、工具链与基准基线见 [`docs/dev-environment.md`](docs/dev-environment.md)；安全策略见 [`SECURITY.md`](SECURITY.md)。

重新生成测试用 protobuf/drpc 代码（`internal/testpb`）：

```bash
cd internal/testpb
protoc --go_out=paths=source_relative:. --go-drpc_out=paths=source_relative:. echo.proto
```

## 文档

- [`SECURITY.md`](SECURITY.md)：安全策略（支持范围、私密报告渠道、已知边界、供应链）。
- [`docs/protocol.md`](docs/protocol.md)：线协议规范（subject、帧格式、握手、流控、生命周期、失败模型、限制）。
- [`docs/deployment.md`](docs/deployment.md)：部署指南（同集群与私有云/混合云拓扑、leaf node、readiness 与摘流、NATS ACL、账号/租户隔离、TLS/认证、限额、故障处理、§8.1 异常终止与标准用法/残余边界）。
- [`docs/benchmarks.md`](docs/benchmarks.md)：drpc-nats 与 loopback TCP 对照基准的方法、优化前后实测、分片/窗口调参扫描、裸 NATS 上限与 caveat。
- [`docs/decisions.md`](docs/decisions.md)：架构决策记录（ADR-001 起，只追加）。
- [`docs/dev-environment.md`](docs/dev-environment.md)：本地工具链、提交前门禁、基准基线、soak 与发布前检查。
- [`examples/echo/README.md`](examples/echo/README.md)：可直接 `go run` 的完整示例（demo 与分进程模式、参数说明）。
- [`CHANGELOG.md`](CHANGELOG.md)：变更记录。

## 许可证

[Apache License 2.0](LICENSE)
