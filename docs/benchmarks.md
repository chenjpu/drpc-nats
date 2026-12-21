# 基准：drpc-nats 与 loopback TCP 对照

本文记录 `drpc-nats` 与“drpc 直接跑在 loopback TCP 上”的对照基准：测什么、怎么跑、实测数字，以及这些数字能说明什么、不能说明什么。相关决策见 [decisions.md](decisions.md) 的 ADR-016，数据路径优化与调参扫描见 ADR-018。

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
- NATS 基准的三个结果同时受 `TestBenchmarkBudgets`（`bench_budget_test.go`）的分配预算约束；TCP 基准只作对照参考，不设预算（见 §5）。
- 为回答“能不能靠调分片/窗口把差距压到 TCP 的 2–3 倍”，`bench_tuning_test.go` 另外提供 `DRPCNATS_BENCH_SWEEP=1` 门控的调参扫描（`BenchmarkTuningStream`、`BenchmarkTuningPingPong`、`BenchmarkTuningUnary`）以及作为 NATS 管道上限参照的 `BenchmarkTuningRawNATS`（纯 core NATS 发布/订阅 8 MiB，无帧、无 credit、无会话）。

## 2. 如何运行

```bash
# 全部六个基准（NATS 三个 + TCP 三个）
go test -run '^$' -bench . -benchtime 1s -benchmem .

# 只跑 TCP 对照
go test -run '^$' -bench 'BenchmarkTCP' -benchtime 1s -benchmem .

# 只跑 NATS 路径
go test -run '^$' -bench 'Benchmark(PingPong|Stream|DRPCUnary)$' -benchtime 1s -benchmem .

# 多轮取样看波动（降低固定核噪声）
go test -run '^$' -bench . -benchtime 3s -benchmem -count 3 .

# 分片/窗口调参扫描（默认不跑，需显式开启）
DRPCNATS_BENCH_SWEEP=1 go test -run '^$' -bench '^BenchmarkTuning' -benchtime 2s -benchmem .

# 只测裸 NATS 管道上限
DRPCNATS_BENCH_SWEEP=1 go test -run '^$' -bench '^BenchmarkTuningRawNATS$' -benchtime 2s -benchmem .
```

`go test -bench` 的 `ns/op` 是平均值；需要分位数时应把基准逻辑放进独立的测量程序并用 `b.ReportMetric` 或外部计时统计，本文只给平均值与分配计数。`-bench .` 默认不会运行调参扫描。

## 3. 实测参考

以下数字均在同一台机器上测得（2026-12-21；WSL2 Ubuntu，Go 1.27.5 linux/amd64，`CGO_ENABLED=0`；CPU 为 i7-13700F，24 逻辑 CPU；用 `taskset -c 0-3` 固定 4 个核；进程内 `nats-server/v2 v2.15.4`；NATS 基准使用默认选项；`-benchtime=3s -count=3 -benchmem`，表中为 3 次的中位数，括号内为范围）：

### 3.1 数据路径优化前后（同机固定核 A/B）

“优化前”是提交 `4eda1d9`，“优化后”是 ADR-018 的工作树（批量归还 credit、写合并、零拷贝接收队列、`sync.Cond`、原子 `established`）；两份代码用同一脚本、同一固定核条件各跑 3 次。

| 基准 | 优化前 | 优化后 | 说明 |
|---|---:|---:|---|
| `BenchmarkTCPPingPong` | 4,523 ns（4,517–4,524） | 4,459 ns（4,427–4,477） | TCP 自身开销，跨运行稳定 |
| `BenchmarkPingPong` | 46,143 ns（44,745–47,637）；1,812 B / 24 allocs | 61,865 ns（61,634–62,446）；721 B / 12 allocs | 延迟慢约 34%（批量归还 credit 的权衡，见 §4）；分配减半 |
| `BenchmarkTCPStream` | 9,913 MB/s（6,956–11,355） | 11,385 MB/s（11,365–12,619） | TCP 流吞吐本身在此机器上波动约 ±30% |
| `BenchmarkStream` | 2,066 MB/s（1,836–2,139）；26.49 MB / 1,935 allocs | 2,006 MB/s（1,974–2,141）；19.69 MB / 925 allocs | 吞吐持平（在噪声内），分配约减半、分配字节减约 26% |
| `BenchmarkTCPDRPCUnary` | 31,790 ns（30,274–33,811）；1,896 B / 10 allocs | 29,955 ns（29,928–30,084）；1,897 B / 10 allocs | |
| `BenchmarkDRPCUnary` | 79,062 ns（76,164–83,177）；5,112 B / 47 allocs | 47,383 ns（47,229–47,774）；3,385 B / 30 allocs | 延迟降约 40%，约为 TCP 的 1.58 倍（优化前 2.49 倍）；分配降约 36% |

说明：早期文档里有一次未固定 CPU 的单次记录（`BenchmarkStream` 1,375 MB/s、`BenchmarkPingPong` 47.4 µs、`BenchmarkDRPCUnary` 88.1 µs），其中 `BenchmarkStream` 的 1,375 MB/s 是当时主机负载下的偏低样本；同一提交 `4eda1d9` 在固定核复测中已是约 2.0 GB/s。跨运行比较请一律以固定核 A/B 为准。

### 3.2 分片/窗口调参扫描与裸 NATS 上限

`BenchmarkTuningStream`（8 MiB 单向流，`-benchtime=2s -count=2`，表中为两次结果）在同一进程内切换 `WithChunkSize`/`WithWindow`：

| chunk | window | 吞吐（MB/s） | allocs/op | B/op（约） |
|---|---|---:|---:|---:|
| 16 KiB | 4 MiB | 2,497.53 / 2,486.14 | 2,406 / 2,402 | 12.6 MB |
| 32 KiB | 4 MiB | 2,136.37 / 2,224.60 | 1,405 / 1,378 | 16.5 MB |
| 64 KiB（默认） | 4 MiB | 1,852.76 / 1,907.58 | 928 / 917 | 19.7 MB |
| 128 KiB | 4 MiB | 2,091.03 / 2,155.96 | 567 / 565 | 18.6 MB |
| 256 KiB | 4 MiB | 2,262.49 / 2,439.85 | 373 / 355 | 18.0 MB |
| 512 KiB | 4 MiB | 2,348.49 / 2,480.09 | 247 / 243 | 17.7 MB |
| 1 MiB | 4 MiB | 2,082.35 / 2,095.63 | 212 / 209 | 17.3 MB |
| 256 KiB | 8 MiB | 2,253.25 / 2,298.75 | 340 / 328 | 18.0 MB |
| 256 KiB | 16 MiB | 2,163.44 / 2,318.32 | 331 / 319 | 18.0 MB |
| 256 KiB | 32 MiB | 2,101.94 / 2,323.58 | 323 / 309 | 18.0 MB |
| 64 KiB | 16 MiB | 1,825.51 / 2,014.76 | 900 / 884 | 19.6 MB |

（1 MiB 分片会被默认 `MaxPayload=1 MiB` 钳到 `1 MiB - 9` 字节；增大窗口对吞吐没有可测收益，4 MiB 足够。16 KiB 这一行的吞吐高于 64 KiB、但分配多 2.4 倍，属于小消息缓存效应与运行噪声叠加，复测波动大，不作为推荐值。）

`BenchmarkTuningPingPong`（8 字节回显）与 `BenchmarkTuningUnary`（完整一元 RPC）在上述分片/窗口范围内基本不变：PingPong 约 59.3–62.0 µs、721 B / 12 allocs；Unary 约 45.9–47.7 µs、3,383 B / 30 allocs。分片与窗口只影响大宗流式传输。

`BenchmarkTuningRawNATS` 是同一机器上用纯 core NATS（两条独立 `nats.Conn`，无帧、无 credit、无会话）把一个 8 MiB 缓冲按固定消息大小发布并回调接收的吞吐，代表任何 NATS 字节管道都不可能超过的上限（`-benchtime=2s -count=2`）：

| 消息大小 | 吞吐（MB/s） | allocs/op | B/op（约） |
|---|---:|---:|---:|
| 64 KiB | 1,866.26 / 1,280.41 | 911 / 910 | 18.5 MB |
| 256 KiB | 2,024.21 / 2,195.88 | 339 / 323 | 17.7 MB |
| 1 MiB | 1,854.38 / 1,901.59 | 125 / 133 | 17.5 MB |

裸 NATS 本身在这台机器上就只有约 1.3–2.2 GB/s，而 `drpc-nats` 默认配置的 `BenchmarkStream` 为约 2.0 GB/s、256 KiB 分片约 2.3–2.4 GB/s，已经与裸 NATS 参照持平或略高（差异在 NATS 与 GC 的运行噪声内）；分配也几乎只剩 NATS 自身每条消息的开销（优化后 `BenchmarkStream` 925 allocs/op，裸 NATS 64 KiB 为 911 allocs/op）。

### 3.3 Windows 单次运行参考

Windows 同机（go1.27.5 windows/amd64）时间数字更嘈杂，仅作数量级参考；分配计数与 linux/amd64 一致。优化前曾测得 `BenchmarkPingPong` 约 65–120 µs、`BenchmarkStream` 约 660–780 MB/s、`BenchmarkDRPCUnary` 约 160–170 µs；需要比较版本时应在 WSL/linux 固定核上按 §2 的方法运行。

分配数字（allocs/op、B/op）在 linux/amd64 上跨运行较稳定，时间数字随机器负载、GC 与内核调度波动。上表是参考，不是延迟门槛；`TestBenchmarkBudgets` 只对分配设闸。

## 4. 如何解读

- **一元 RPC**：`BenchmarkDRPCUnary` 从约 79 µs 降到约 47 µs（-40%），与同机 `BenchmarkTCPDRPCUnary`（约 30 µs）的差距从 2.5 倍降到约 1.6 倍，达到“一元 RPC 保持在 TCP 的 2 倍左右”的目标。收益主要来自批量归还 credit：优化前接收方每读空缓冲就发一条 `CREDIT`，一次一元 RPC 每个方向都多出一条独立 NATS 控制消息（走完整的 server 路由、客户端解析与订阅分发）；改为累计到 `max(W/4, 1)` 再归还后，小 RPC 期间不再产生额外的控制消息。分配从 47 次/5.1 KB 降到 30 次/3.4 KB，接近 TCP 的 10 次/1.9 KB。
- **PingPong**：8 字节回显从约 46 µs 升到约 62 µs（约 10 倍 → 约 14 倍 TCP）。同一批实验中“读空即归还 credit”的变体能把 PingPong 拉回约 45–49 µs，但它会让一元 RPC 慢约 22 µs、流式分配大增，且 PingPong 绝对延迟仍由 NATS 往返主导（TCP 是 4.5 µs）。因此保留批量归还，接受这次回归；分配减半（24 → 12 allocs、1.8 KB → 0.7 KB）。PingPong 的绝对值仍在几十微秒量级，高频小 RPC 场景应使用 `drpcpool` 并发多个会话，并注意真实部署还有跨主机 NATS RTT 与 TLS 成本。
- **Stream**：优化后吞吐与优化前持平（约 2.0 GB/s），没有回到早期噪声样本的 1.38 GB/s 基线，也没有达到“TCP 的 2–3 倍差距”这一目标。原因不是 `drpc-nats` 自身还有大量可回收开销：裸 NATS 参照在相同条件下只有约 1.3–2.2 GB/s，`drpc-nats` 已经贴着这条管道的上限，且分配几乎与裸 NATS 相同。优化实际回收的是分配（约 1,935 → 925 allocs/op、26.5 → 19.7 MB/op）；吞吐需要减少 NATS 消息数与每条消息在 `nats.go`/`nats-server` 中的解析、拷贝与调度成本，这在不 fork NATS 的前提下不可达。需要更高单会话吞吐时可用 `WithChunkSize(256 KiB)`（约 2.3–2.4 GB/s、约 360 allocs/op），但这只是把 NATS 管道自身的天花板从约 2.0 提到约 2.4 GB/s，相对 TCP 仍是约 4–5 倍差距；更高吞吐应按 ADR-018 的结论并行多个会话。
- **为什么流式差距压不到 2–3 倍**：同机 loopback TCP 的 `BenchmarkTCPStream` 为 7–12.6 GB/s（自身波动 ±30%），而 NATS server + `nats.go` 在 8 MiB 单向、单发布/单订阅下的实测天花板就是约 2.0–2.4 GB/s；即使我们的会话层开销为零，差距仍是 4–6 倍。这属于 NATS 软件栈自身的开销（见 §5 的 caveat），不是 `drpc-nats` 可以消除的。
- **NATS 客户端发送缓冲**：`drpc-nats` 借用调用方创建的 `*nats.Conn`，不修改它的选项。把发送端连接的 `nats.WriteBufferSize` 调大可以放宽 `Publish` 的同步 flush 阈值，让 flusher 合并多次写系统调用：在本机同条件实验里 64 KiB 分片下默认 32 KiB 约 2.07 GB/s，256 KiB 约 1.98 GB/s，1 MiB 约 2.22 GB/s，4 MiB 约 2.43 GB/s（各 3 次中位数）；256 KiB 分片下各档约 2.3–2.4 GB/s，差异在噪声内。这是部署侧可选的 NATS 连接调优（ADR-018 记录了实验），不属于库的默认行为。
- **分配预算只管 NATS 路径**：`TestBenchmarkBudgets` 断言的是 `drpc-nats` 三个基准的 allocs/op 与 B/op 上限（优化后收紧为 PingPong 13/800、Stream 1200/21 MiB、DRPCUnary 32/3800），用来防止热点路径退化；TCP 基准测的是 drpc 与内核的行为，不受本库控制，因此不纳入预算。
- **单会话视角**：所有基准都只使用一条连接/一个会话（NATS 侧一个 `drpc.Conn`，同一时刻一个进行中的调用）。并发 RPC 需要多个会话（`drpcpool`），吞吐可以随 CPU 与 NATS 连接数扩展，但单连接数字不会自动反映扩展后的表现。NATS 客户端侧的 `nats.WriteBufferSize`、`nats.ReconnectBufSize` 与会话选项属于部署调优，不在本基准的默认配置内。

## 5. Caveat

- **进程内 NATS 与 loopback**：NATS 基准的“NATS 一跳”没有真实网卡、没有 TLS、没有跨主机 RTT；它衡量的是 `drpc-nats` 与 `nats.go`/`nats-server` 的软件开销，不是生产网络延迟。部署到真实集群、leaf node 或开启 TLS 后，延迟与吞吐都会变化，请在自己的拓扑上复测。
- **不是容量承诺**：这些数字不构成 SLA 或容量规划依据。生产容量受 NATS 集群规格、TLS、网络 RTT、消息大小分布、并发会话数、慢消费者阈值与 GC 行为共同影响。
- **平均值不是尾延迟**：`ns/op` 是平均值，不能替代 p50/p99/p999；对延迟敏感的服务应使用真实负载做分位数测量。
- **默认参数**：NATS 基准使用默认分片 64 KiB、窗口 4 MiB、心跳 20s/空闲 60s；调参扫描表明分片只影响流式吞吐（128–512 KiB 约 2.1–2.5 GB/s、分配更少），窗口增大到 4 MiB 以上没有可测收益，延迟基准对两者不敏感。批量流式场景可在两端同时设置 `WithChunkSize(256 KiB)`；改选项后应重跑两组基准。写合并（<1 KiB 单写同步发布、大写入合并到分片或 100 µs 定时器/阻塞前 `Read`/`Close` 刷出）与批量 credit 归还对基准的影响见 ADR-018。
- **可重复性**：时间数字受机器负载影响；如需对比两个提交，应在同一台空闲机器上固定 CPU（例如 `taskset -c 0-3`）、交替运行，并使用 `-count` 多次取样比较中位数。分配计数（`-benchmem`）在同一平台、同一 Go 版本上更稳定。
