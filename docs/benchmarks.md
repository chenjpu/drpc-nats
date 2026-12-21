# 基准：drpc-nats 与 loopback TCP 对照

本文记录 `drpc-nats` 与“drpc 直接跑在 loopback TCP 上”的对照基准：测什么、怎么跑、实测数字，以及这些数字能说明什么、不能说明什么。相关决策见 [decisions.md](decisions.md) 的 ADR-016。

## 1. 目的与方法

`drpc-nats` 的 RPC 路径包含两层成本：

1. drpc 自身的线编码、帧解析、流状态机与调用层开销（TCP 与 NATS 两种传输都有）；
2. NATS 字节管道带来的额外成本：把字节切成 DATA 消息、经 NATS server 路由/投递、credit 流控、心跳与会话 goroutine 调度，以及相应的内存分配。

只看 `drpc-nats` 的绝对数字无法区分这两部分。因此 `bench_tcp_test.go` 用与 NATS 基准一一对应的三个基准，在相同的进程内 loopback TCP 连接上测 drpc 自身的基线；两组之差可近似看作 NATS 这一跳的成本（在 loopback 条件下）。

| drpc-nats 基准（`bench_test.go`） | TCP 对照基准（`bench_tcp_test.go`） | 测量内容 |
|---|---|---|
| `BenchmarkPingPong` | `BenchmarkTCPPingPong` | 已建立连接上 8 字节回显的请求/响应延迟（一次往返） |
| `BenchmarkStream` | `BenchmarkTCPStream` | 8 MiB 单向流吞吐，按 32 KiB 写入，使用默认分片（64 KiB）与窗口（4 MiB） |
| `BenchmarkDRPCUnary` | `BenchmarkTCPDRPCUnary` | 完整 drpc 一元 RPC（64 字节负载），含 drpc 编解码、分帧、传输与调度 |

共同条件：

- 客户端与服务端（以及 NATS 基准里的内嵌 `nats-server`）都在同一进程、同一台机器上，走 loopback；无 TLS、无跨主机网络。
- `BenchmarkStream`/`BenchmarkTCPStream` 用 `b.SetBytes(8 MiB)` 报告吞吐（MB/s）；`BenchmarkDRPCUnary`/`BenchmarkTCPDRPCUnary` 报告分配。
- NATS 基准的三个结果同时受 `TestBenchmarkBudgets`（`bench_budget_test.go`）的分配预算约束；TCP 基准只作对照参考，不设预算（见 §4）。

## 2. 如何运行

```bash
# 全部六个基准（NATS 三个 + TCP 三个）
go test -run '^$' -bench . -benchtime 1s -benchmem .

# 只跑 TCP 对照
go test -run '^$' -bench 'BenchmarkTCP' -benchtime 1s -benchmem .

# 只跑 NATS 路径
go test -run '^$' -bench 'Benchmark(PingPong|Stream|DRPCUnary)$' -benchtime 1s -benchmem .

# 多轮取样看波动
go test -run '^$' -bench . -benchtime 1s -benchmem -count 5 .
```

`go test -bench` 的 `ns/op` 是平均值；需要分位数时应把基准逻辑放进独立的测量程序并用 `b.ReportMetric` 或外部计时统计，本文只给平均值与分配计数。

## 3. 实测参考

以下为一次 `go test -run '^$' -bench . -benchtime 1s -benchmem .` 的结果（2026-12-21；WSL2 Ubuntu，Go 1.27.5 linux/amd64，`CGO_ENABLED=0`；CPU 为 i7-13700F，24 逻辑 CPU；进程内 `nats-server/v2 v2.15.4`；NATS 基准使用默认选项）：

| 基准 | ns/op | 吞吐（MB/s） | B/op | allocs/op |
|---|---:|---:|---:|---:|
| `BenchmarkTCPPingPong` | 4,548 | — | 0 | 0 |
| `BenchmarkPingPong` | 47,435 | — | 1,815 | 24 |
| `BenchmarkTCPStream` | 1,165,594 | 7,196.85 | 9 | 0 |
| `BenchmarkStream` | 6,099,100 | 1,375.38 | 26,407,900 | 2,416 |
| `BenchmarkTCPDRPCUnary` | 31,971 | — | 1,897 | 10 |
| `BenchmarkDRPCUnary` | 88,121 | — | 5,123 | 47 |

分配数字（allocs/op、B/op）在 linux/amd64 上跨运行较稳定，时间数字随机器负载、GC 与内核调度波动；不同运行之间看到 ±30% 甚至更大的 `ns/op` 变化是正常的。上表是单次参考，不是门槛。

Windows 同机单次运行（go1.27.5 windows/amd64）量级一致但更嘈杂，例如 `BenchmarkTCPPingPong` 约 13 µs、`BenchmarkTCPStream` 约 3.1 GB/s、`BenchmarkTCPDRPCUnary` 约 87 µs / 10 allocs；`BenchmarkPingPong` 约 65–120 µs、`BenchmarkStream` 约 660–780 MB/s、`BenchmarkDRPCUnary` 约 160–170 µs。Windows 上调度与 loopback 实现不同，跨平台不要直接比较时间。

## 4. 如何解读

- **一元 RPC**：`BenchmarkDRPCUnary`（约 88 µs）比 `BenchmarkTCPDRPCUnary`（约 32 µs）多约 56 µs，这基本就是 loopback 下 NATS 一跳的成本：一次 RPC 的请求与响应各需要一次 NATS 发布与投递，加上会话读写 goroutine、channel 与 `nats.go` 的调度。两者都包含 drpc 自身的编码/解码；drpc-nats 每个 RPC 比 TCP 多约 37 次分配、约 3.2 KB（NATS 消息对象、payload 缓冲与订阅投递路径的分配）。
- **PingPong**：8 字节回显从约 4.5 µs 升到约 47 µs（约 10 倍）。这是每次小消息往返都要经过 NATS 的直接体现；绝对值仍是几十微秒量级，但在高频小 RPC 场景中会成为主要开销。真实部署还要叠加客户端到 NATS、NATS 到服务端（以及 leaf node 链路上）的网络 RTT 与 TLS 成本，跨主机后网络延迟通常远大于这里的进程内成本。
- **Stream**：单向 8 MiB 流从约 7.2 GB/s 降到约 1.38 GB/s。差异来自把字节切成 DATA 消息、经 NATS 路由与拷贝、按窗口归还 credit，以及每帧的序号/帧头处理。NATS 路径的分配几乎都来自 8 MiB 流的消息载荷与接收缓冲（约 26 MB/op、约 2,400 allocs/op）；drpc 自身没有为 32 KiB 写入产生明显分配。
- **分配预算只管 NATS 路径**：`TestBenchmarkBudgets` 断言的是 `drpc-nats` 三个基准的 allocs/op 与 B/op 上限，用来防止热点路径退化；TCP 基准测的是 drpc 与内核的行为，不受本库控制，因此不纳入预算。
- **单会话视角**：所有基准都只使用一条连接/一个会话（NATS 侧一个 `drpc.Conn`，同一时刻一个进行中的调用）。并发 RPC 需要多个会话（`drpcpool`），吞吐可以随 CPU 与 NATS 连接数扩展，但单连接数字不会自动反映扩展后的表现。

## 5. Caveat

- **进程内 NATS 与 loopback**：NATS 基准的“NATS 一跳”没有真实网卡、没有 TLS、没有跨主机 RTT；它衡量的是 `drpc-nats` 与 `nats.go`/`nats-server` 的软件开销，不是生产网络延迟。部署到真实集群、leaf node 或开启 TLS 后，延迟与吞吐都会变化，请在自己的拓扑上复测。
- **不是容量承诺**：这些数字不构成 SLA 或容量规划依据。生产容量受 NATS 集群规格、TLS、网络 RTT、消息大小分布、并发会话数、慢消费者阈值与 GC 行为共同影响。
- **平均值不是尾延迟**：`ns/op` 是平均值，不能替代 p50/p99/p999；对延迟敏感的服务应使用真实负载做分位数测量。
- **默认参数**：NATS 基准使用默认分片 64 KiB、窗口 4 MiB、心跳 20s/空闲 60s；调整这些选项（例如更大窗口、更小分片）会改变结果，改选项后应重跑两组基准。
- **可重复性**：时间数字受机器负载影响；如需对比两个提交，应在同一台空闲机器上交替运行，或使用 `-count` 多次取样并比较中位数。分配计数（`-benchmem`）在同一平台、同一 Go 版本上更稳定。
