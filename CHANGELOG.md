# Changelog

本项目的重要变更记录在此文件。格式参考 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [Unreleased]

> **未发布**：这是 `drpc-nats` 的首个开发版本，尚未打 tag 或发布。下面列出的是截至当前工作树已实现的全部内容；首个正式版本（计划 `v0.1.0`）发布时会在此处定稿并移入版本小节。

### 新增

- **NATS 字节流传输（`net.Listener` / `net.Conn`）**：`Listen(nc, service, opts...)` 返回可直接交给 `drpcserver.New(mux).Serve(ctx, lis)` 的 listener；`Dial(ctx, nc, service, opts...)` 返回可直接交给 `drpcconn.New(conn)` 的 `net.Conn`，并可用于 `drpcpool` 的拨号函数。借用 `*nats.Conn`，从不关闭它。
- **线协议 v1**：每会话五个 NATS subject（open、双向数据、双向控制）；`OPEN` / `ACCEPT` / `REFUSE` 握手；DATA / FIN 帧带 64 位连续序号；`CREDIT`、`PING`、`PONG` 控制帧。规范见 [`docs/protocol.md`](docs/protocol.md)。
- **可靠有序的数据路径**：序号缺口、重复、乱序、FIN 之后的帧、畸形帧、超窗数据、越界 credit 均以 `ErrProtocol` 使整条会话失败，不会把损坏的字节流交给 drpc。
- **基于 credit 的字节级流控**：每个方向独立窗口（默认 4 MiB），发送方初始 credit 为 0；接收方保证未读缓冲不超过窗口，应用读取后按阈值归还 credit。
- **生命周期与失败语义**：本地 `Close` 幂等并保序发送 `FIN`；收到 `FIN` 后已缓冲数据仍可读完再返回 `io.EOF`；首个失败生效并唤醒阻塞的读写、释放订阅与定时器；监听 `SubscriptionClosed`、`SubscriptionSlowConsumer` 与 NATS 连接 `CLOSED`。
- **心跳与空闲检测**：客户端按间隔发送 `PING`，服务端回 `PONG`；任一方向超过空闲超时无入站帧即以 `ErrIdleTimeout` 失败；两者可同时关闭。
- **Listener 限额与队列**：`WithMaxSessions`、`WithAcceptBacklog`、`WithQueueGroup`；超出限额回 `REFUSE busy`，关闭后回 `REFUSE closed`；`Close` 同时关闭已接受与排队中的会话。
- **优雅摘流（ADR-015）**：`Listen` 返回 `Listener` 接口（内嵌 `net.Listener`），新增幂等的 `StopAccepting()` / `ResumeAccepting()`：摘流会取消 open subject 订阅并 `Flush`，新客户端不再被路由到该 listener（无其他 listener 时 `Dial` 返回包装 `nats.ErrNoResponders`），已有会话（含排队待 `Accept` 的会话）不受影响，摘流时已在投递中的 `OPEN` 回 `REFUSE busy`（`listener is not accepting sessions`）；`Close` 后两方法返回包装 `net.ErrClosed` 的 `ErrClosed`。
- **选项与错误**：`WithPrefix`、`WithChunkSize`、`WithWindow`、`WithMaxSessions`、`WithAcceptBacklog`、`WithHandshakeTimeout`、`WithHeartbeatInterval`、`WithSessionIdleTimeout`、`WithQueueGroup`、`WithErrorHandler`；导出 `ErrClosed`、`ErrProtocol`、`ErrRefused`、`ErrIdleTimeout`、`ErrSlowConsumer` 与对应默认值常量。
- **测试与门禁**：进程内真实 `nats-server` 的单元、生命周期（含摘流/恢复并发压力、摘流后关闭与关闭后契约）、白盒协议注入（含摘流期间在途 `OPEN` 回 `REFUSE busy`）与端到端 drpc 测试（一元、客户端/服务端/双向流、元数据、`drpcerr`、取消、`drpcpool`、5 条并发连接、优雅关闭、被拒绝请求、摘流期间已有连接继续服务）；四个帧解析 fuzz 目标；`TestMain` 的 `goleak`、NATS 清理与资源门禁；基准与 `TestBenchmarkBudgets` 分配预算；`TestDocumentationConsistency` 文档一致性检查。
- **工程与文档**：`.golangci.yml`、`.github/workflows/ci.yml`（`build` 含 `GOARCH=386` vet，`test` 含文档检查、分配预算与 `-race`，`lint` 为 golangci-lint v2.15.0，`vuln` 固定 Go 1.27.5）、`README.md`、`docs/protocol.md`、`docs/decisions.md`（ADR-001 ~ ADR-015）、`docs/dev-environment.md`、Apache-2.0 `LICENSE`。
- **默认值核对（ADR-014）**：`DefaultChunkSize`（64 KiB）与 `DefaultWindow`（4 MiB）沿用 drpc `drpcwire` 的默认分片与最大缓冲上限；其余参数在 drpc 中无对应定义，沿用本项目建议值。新增 `TestDefaults` 锁定默认常量与 `drpcwire.SplitData` 的对应关系。

### 已知限制

- 仅支持 core NATS 的 at-most-once 投递；不提供重传、跨断线续传、会话迁移、JetStream 或 exactly-once。
- 不与 TCP drpc 或其他传输互通；NATS 只是字节管道，不支持 per-RPC subject 路由、ACL 或按方法负载均衡。
- 取消进行中的 drpc 调用会按 drpc 自身语义关闭整个客户端连接，重试与并发应通过 `drpcpool` 取得新会话。
- 不内建加密或对端认证；隔离依赖 NATS 的 TLS、账号与 subject 权限。
