# Changelog

本项目的重要变更记录在此文件。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [Unreleased]

> **未发布**：这是 `drpc-nats` 的首个开发版本，尚未打 tag 或发布。下面列出的是截至当前工作树已实现的全部内容；首个正式版本（计划 `v0.1.0`）发布时会在此处定稿并移入版本小节。

### 新增

- **NATS 字节流传输（`net.Listener` / `net.Conn`）**：`Listen(nc, service, opts...)` 返回可直接交给 `drpcserver.New(mux).Serve(ctx, lis)` 的 listener；`Dial(ctx, nc, service, opts...)` 返回可直接交给 `drpcconn.New(conn)` 的 `net.Conn`，并可用于 `drpcpool` 的拨号函数。借用 `*nats.Conn`，从不关闭它。
- **线协议 v1**：每会话五个 NATS subject（open、双向数据、双向控制）；`OPEN` / `ACCEPT` / `REFUSE` 握手；DATA / FIN 帧带 64 位连续序号；`CREDIT`、`PING`、`PONG` 控制帧。规范见 [`docs/protocol.md`](docs/protocol.md)。
- **可靠有序的数据路径**：序号缺口、重复、乱序、FIN 之后的帧、畸形帧、超窗数据、越界 credit 均以 `ErrProtocol` 使整条会话失败，不会把损坏的字节流交给 drpc。
- **基于 credit 的字节级流控**：每个方向独立窗口（默认 4 MiB），发送方初始 credit 为 0；接收方保证未读缓冲不超过窗口，应用读取后按 `max(window/4, 1)` 字节批量归还 credit（不变量 `credit + consumed + 未读缓冲 = window` 保证不会因此停顿，见 ADR-018）。
- **生命周期与失败语义**：本地 `Close` 幂等并保序发送 `FIN`；收到 `FIN` 后已缓冲数据仍可读完再返回 `io.EOF`；首个失败生效并唤醒阻塞的读写、释放订阅与定时器；会话 `watch` goroutine 同时监听数据与控制订阅的 `SubscriptionClosed`/`SubscriptionSlowConsumer`，以及 NATS 连接的 `DISCONNECTED`/`RECONNECTING`/`CLOSED` 状态（会话终止时退出并注销连接状态监听）。
- **心跳与空闲检测**：客户端按间隔发送 `PING`，服务端回 `PONG`；任一方向超过空闲超时无入站帧即以 `ErrIdleTimeout` 失败；两者可同时关闭。
- **Listener 限额与队列**：`WithMaxSessions`、`WithAcceptBacklog`、`WithQueueGroup`；超出限额回 `REFUSE busy`，关闭后回 `REFUSE closed`；`Close` 同时关闭已接受与排队中的会话。listener 另行监听 open 订阅与借用 NATS 连接的状态：连接永久关闭/断开（含 `nc.Drain()`）或 open 订阅意外关闭/成为慢消费者时自动关闭，`Accept` 返回 `net.ErrClosed`，`StopAccepting`/`ResumeAccepting` 返回 `ErrClosed`；连接已死时会话以 `ErrClosed` 失败且不向死连接发 `FIN`，仅 open 订阅慢消费者时会话优雅关闭发 `FIN`；`RECONNECTING` 不关闭 listener（重连成功后继续接受新会话，旧会话已失败）。
- **优雅摘流（ADR-015）**：`Listen` 返回 `Listener` 接口（内嵌 `net.Listener`），新增幂等的 `StopAccepting()` / `ResumeAccepting()`：摘流会取消 open subject 订阅并 `Flush`，新客户端不再被路由到该 listener（无其他 listener 时 `Dial` 返回包装 `nats.ErrNoResponders`），已有会话（含排队待 `Accept` 的会话）不受影响，摘流时已在投递中的 `OPEN` 回 `REFUSE busy`（`listener is not accepting sessions`）；`Close` 后两方法返回包装 `net.ErrClosed` 的 `ErrClosed`。
- **选项与错误**：`WithPrefix`、`WithChunkSize`、`WithWindow`、`WithMaxSessions`、`WithAcceptBacklog`、`WithHandshakeTimeout`、`WithHeartbeatInterval`、`WithSessionIdleTimeout`、`WithQueueGroup`、`WithErrorHandler`；导出 `ErrClosed`、`ErrProtocol`、`ErrRefused`、`ErrIdleTimeout`、`ErrSlowConsumer` 与对应默认值常量。
- **测试与门禁**：进程内真实 `nats-server` 的单元、生命周期（含摘流/恢复并发压力、摘流后关闭与关闭后契约）、白盒协议注入（含摘流期间在途 `OPEN` 回 `REFUSE busy`）与端到端 drpc 测试（一元、客户端/服务端/双向流、元数据、`drpcerr`、取消、`drpcpool`、5 条并发连接、优雅关闭、被拒绝请求、摘流期间已有连接继续服务）；leaf node 拓扑测试（hub + leaf 跨节点会话往返、drpc 一元 RPC、摘流/恢复与兴趣传播最终一致）；NATS subject ACL 测试（最小权限可用、越权订阅/发布被拒、`Listen` 订阅被拒只经异步错误通道、被拒 `Dial` 握手超时、租户前缀隔离）；四个帧解析 fuzz 目标；`TestMain` 的 `goleak`、NATS 清理与资源门禁；基准（NATS 路径 + TCP 对照）与 `TestBenchmarkBudgets` 分配预算；`TestDocumentationConsistency` 文档一致性检查。
- **工程与文档**：`.golangci.yml`、`.github/workflows/ci.yml`（`build` 含 `GOARCH=386` vet，`test` 含文档检查、分配预算与 `-race`，`lint` 为 golangci-lint v2.15.0，`vuln` 固定 Go 1.27.5）、`README.md`、`docs/protocol.md`、`docs/deployment.md`（同集群与私有云/混合云拓扑、leaf node、readiness 与摘流、NATS ACL 最小权限表、账号/租户隔离、TLS/认证、限额）、`docs/benchmarks.md`（drpc-nats 与 loopback TCP 对照基准的方法、实测参考与 caveat）、`docs/decisions.md`（ADR-001 ~ ADR-020）、`docs/dev-environment.md`、Apache-2.0 `LICENSE`。
- **TCP 对照基准与部署验证（ADR-016）**：新增 `BenchmarkTCPPingPong`、`BenchmarkTCPStream`、`BenchmarkTCPDRPCUnary`（loopback TCP，与三个 NATS 基准一一对应；TCP 基准不纳入分配预算）；新增 `leaf_test.go` 与 `acl_test.go` 覆盖 leaf node 拓扑与 subject 权限最小集；`internal/natstest` 抽出 `RunServerOnly` 供自定义认证的测试复用。
- **默认值核对（ADR-014）**：`DefaultChunkSize`（64 KiB）与 `DefaultWindow`（4 MiB）沿用 drpc `drpcwire` 的默认分片与最大缓冲上限；其余参数在 drpc 中无对应定义，沿用本项目建议值。新增 `TestDefaults` 锁定默认常量与 `drpcwire.SplitData` 的对应关系。
- **可运行 echo 示例（ADR-017）**：新增 `examples/echo`（自带 `echopb/echo.proto` 及生成代码、Echo 服务实现与测试），支持 `demo`/`server`/`client` 三种模式与 `-url`/`-service` 参数；默认 `go run ./examples/echo` 在进程内启动随机端口 `nats-server`，依次演示一元、元数据、`drpcerr` 错误码、三种流、`drpcpool` 并发和 `StopAccepting`/`ResumeAccepting` 摘流/恢复；说明见 [`examples/echo/README.md`](examples/echo/README.md)。
- **Soak 与发布前检查（ADR-017）**：新增 `soak_test.go` 的 `TestSoak`。默认 3 秒短 soak 随 `go test ./...` 运行；`DRPCNATS_SOAK_DURATION`（`0` 跳过，如 `10m`）与 `DRPCNATS_SOAK_WORKERS`（默认 4，范围 1–32）控制时长与并发。负载交替使用新建/关闭会话与 `drpcpool`，循环执行一元（含跨窗口大载荷）、元数据、三种流、`drpcerr` 错误与取消，并持续摘流/恢复；结束后按基线检查 goroutine 与堆增长，并确认每类操作都被执行。linux/amd64 实测（非 race 5 分钟、`-race` 3 分钟）与 v0.1.0 发布清单位于 [`docs/dev-environment.md`](docs/dev-environment.md)。
- **调参扫描基准（ADR-018）**：新增 `bench_tuning_test.go`，由 `DRPCNATS_BENCH_SWEEP=1` 门控：`BenchmarkTuningStream`/`BenchmarkTuningPingPong`/`BenchmarkTuningUnary` 扫描 `WithChunkSize` 与 `WithWindow` 组合，`BenchmarkTuningRawNATS` 测量纯 core NATS 的 8 MiB 吞吐上限。新增写合并与批量 credit 测试 `coalesce_test.go`/`coalesce_internal_test.go`。
- **安全策略与供应链门禁（ADR-019）**：新增根 `SECURITY.md`（支持范围、GitHub Security Advisories 与 `[drpc-nats security]` 邮件前缀私密渠道、3 个工作日确认、已知边界、供应链）；新增 `.github/dependabot.yml`（GitHub Actions 与 Go 模块每周更新）与 `.github/workflows/nightly.yml`（每日与手动触发 `-race` `TestSoak`，默认 10 分钟、上限 75 分钟并校验时长，结束后 `pgrep -x nats-server` 泄漏检查）；`TestDocumentationConsistency` 将 `SECURITY.md` 纳入链接与 ADR 引用检查。
- **安全与鲁棒性回归测试（ADR-019）**：新增 `security_internal_test.go`，覆盖会话 ID 的形状与唯一性、`WithErrorHandler` 回调 panic 在 listener 与 session 路径上的隔离、`REFUSE`/`FIN` 发布失败上报、`terminate` 释放接收与发送缓冲；`TestOptionValidation` 覆盖负值、上限边界与心跳/空闲组合；`FuzzParseHandshakeReply` 增加 257 字节超长 `REFUSE` 种子。
- **异常终止与资源回收（ADR-020）**：会话 `watch` 覆盖数据与控制两个订阅及 NATS 连接的 `DISCONNECTED`/`RECONNECTING`/`CLOSED`：NATS 断线/重连立即以 `ErrClosed` 失败会话（不等丢帧后的序号错误或空闲超时，也不给心跳继续刷新僵尸会话的机会），任一订阅关闭映射为 `ErrClosed`、慢消费者映射为 `ErrSlowConsumer`。listener 新增 `watchConn`/`watchOpen`：NATS 连接永久关闭/断开/排空或 open 订阅意外关闭/慢消费者时自动关闭、唤醒阻塞的 `Accept` 返回 `net.ErrClosed`；连接已死时以 `ErrClosed` 失败会话且不向死连接发 `FIN`，仅 open 订阅慢消费者时优雅关闭会话发 `FIN`；`RECONNECTING` 不关闭 listener，重连后 open 订阅自动恢复并继续接受新会话。`Listener.Close` 与 watcher 驱动的关闭统一为只执行一次的收尾并等待完成；`Dial` 在 flush 期间会话已失败时不再发布 `OPEN`。新增 `TestVanishedServerReapedByClientIdleTimeout`、`TestNATSDisconnectFailsSessionsAndClosesListener`、`TestListenerSurvivesNATSReconnectAfterServerRestart`、`TestNATSDrainFailsSessionsAndClosesListener`、`TestClientProcessCrashReapsServerSession`（真实子进程 `Kill()` 后验证服务端按空闲超时回收会话、释放名额与订阅），以及白盒 `TestControlSubscriptionCloseFailsSession`、`TestOpenSubscriptionCloseShutsDownListener`；文档新增 [`docs/deployment.md`](docs/deployment.md) §8.1（异常终止标准用法与残余边界），并更新 `docs/protocol.md`、`README.md`、`SECURITY.md`。

### 变更

- **数据路径调优（ADR-018）**：`CREDIT` 改为累计到 `max(window/4, 1)` 字节批量归还（不再读空缓冲就发控制帧）；`Write` 对小于 1 KiB 的单次写入保持同步发布，对大写入或已有挂起字节做写合并，填满分片、100 µs 定时器、`Read` 阻塞前或 `Close` 时刷出（`Close` 保证挂起字节先于 `FIN`）；接收队列直接持有 NATS 投递负载切片，消除二次复制；等待改用 `sync.Cond`，`established` 改用原子标志。线协议、公开 API 与默认参数（64 KiB / 4 MiB）不变。**语义提示**：`Write` 返回时接受的字节可能仍在挂起缓冲中，异步刷新的发布失败经 `WithErrorHandler` 与后续 `Read`/`Write` 报告。linux/amd64 固定 4 核同机 A/B：一元 RPC 约 79 → 47 µs（TCP 的 2.5 → 1.6 倍）、分配 47 → 30 次；流式 8 MiB 吞吐约 2.07 → 2.01 GB/s 持平、分配 1,935 → 925 次/op（裸 NATS 上限约 1.3–2.2 GB/s，256 KiB 分片可达约 2.3–2.4 GB/s）；PingPong 约 46 → 62 µs、分配 24 → 12 次（批量归还 credit 的权衡）。分配预算收紧为 PingPong 13/800、Stream 1200/21 MiB、DRPCUnary 32/3800；实测与扫描见 [`docs/benchmarks.md`](docs/benchmarks.md)。
- **非功能需求对齐（ADR-019）**：`WithErrorHandler` 回调自身 panic 在回调边界被恢复并计数，不再可能击穿 NATS 调度 goroutine（库自身的 panic 不吞）；入站 `REFUSE` 超过 259 字节（3 字节头 + 256 字节原因）按 `ErrProtocol` 拒绝；`REFUSE` 与 `Close` 时 `FIN` 的发布失败经 `WithErrorHandler` 报告（`Close` 仍返回 `nil`）；握手、心跳与空闲超时上限约 292 年（`MaxInt64` 纳秒取整到毫秒），超出在 `Listen`/`Dial` 入口拒绝；会话 ID 生成抽为 `newSessionID()`，随机源失败时 `Dial` 返回错误且不发布任何 NATS 消息，不 panic。线协议、公开 API 与默认参数不变。

### 已知限制

- 仅支持 core NATS 的 at-most-once 投递；不提供重传、跨断线续传、会话迁移、JetStream 或 exactly-once。
- 不与 TCP drpc 或其他传输互通；NATS 只是字节管道，不支持 per-RPC subject 路由、ACL 或按方法负载均衡。
- 取消进行中的 drpc 调用会按 drpc 自身语义关闭整个客户端连接，重试与并发应通过 `drpcpool` 取得新会话。
- 不内建加密或对端认证；隔离依赖 NATS 的 TLS、账号与 subject 权限。
- 不内建日志、指标与限流：`WithErrorHandler` 在 NATS 调度 goroutine 调用，不得阻塞；持续坏帧的日志采样与速率控制由部署侧负责。已知边界与漏洞报告渠道见 [`SECURITY.md`](SECURITY.md)。
- 异常终止的回收有残余边界：对端进程崩溃依赖 NATS 连接状态或默认 20s/60s 心跳/空闲超时回收；心跳与空闲超时同为 0、收到对端 `FIN` 后不本地关闭、或握手阶段被放弃且服务端未 `Accept` 的会话保留到本地关闭/进程退出；NATS 连接配置为无限重连且服务器长期不可达时 listener 不会自动关闭，需要 supervisor 或有限的 `MaxReconnects`。标准用法见 [`docs/deployment.md`](docs/deployment.md) §8.1。
