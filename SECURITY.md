# 安全策略

`drpc-nats` 把 NATS 当作字节管道承载 drpc 线协议。安全边界以 NATS 账号与 ACL 为准；本库不替代 NATS 自身的鉴权、TLS 与账号体系。

## 支持范围

首个版本（计划 `v0.1.0`）尚未发布，`main` 上的最新提交始终是可以报告问题的对象。发布后安全修复只进入最新 minor 线，不承诺为旧分支回补。

## 报告漏洞

请不要在公开 issue 里贴可利用细节。用以下任一私密渠道：

- GitHub Security Advisories：仓库 **Security → Report a vulnerability**；
- 邮件：`chenjpu@gmail.com`，标题前缀 `[drpc-nats security]`。

请附：受影响提交/版本、Go 版本、`nats-server -v`、最小复现、影响判断（保密性/完整性/可用性）。我们会在 3 个工作日内确认收到，并在确认后给出处理计划；修复完成前不公开细节。没有漏洞赏金计划。

## 已知边界（不是漏洞）

- **没有调用方身份**：`sid` 是随机的会话标识，不是认证凭据。任何能向 `<prefix>.<service>` 发布 `OPEN` 或向会话 subject 发布消息的客户端都能建立会话、注入帧或使已有会话失败；隔离依赖 NATS 账号与 subject 权限（见 [`docs/deployment.md`](docs/deployment.md) §4–§5）。
- **没有内建加密与对端认证**：TLS、账号与权限由 NATS 连接与部署提供；链路上任一明文 NATS hop 都会暴露会话字节。
- **会话 ID 使用系统 CSPRNG**：`sid` 为 128 位 `crypto/rand` 随机数，防止猜测、抢答与反射；随机源失败时 `Dial` 返回错误而不是 panic。listener 只向由 `sid` 派生的 `s2c` subject 回复，reply subject 不匹配的 `OPEN` 被静默丢弃。
- **at-most-once**：core NATS 不重传；NATS 连接进入 `DISCONNECTED`/`RECONNECTING`/`CLOSED` 或排空、任一会话订阅关闭都会以整条会话失败（`ErrClosed`）呈现，慢消费者以 `ErrSlowConsumer` 呈现，不提供跨断线续传、重放或会话迁移。`RECONNECTING` 立即失败会话，避免心跳掩盖丢帧后的停滞；listener 只在连接永久关闭或 open 订阅丢失时自动关闭，重连后继续接受新会话。
- **取消不绑定调用者**：取消进行中的 drpc 调用会按 drpc 自身语义关闭整条客户端连接；能看到会话 subject 的人也能通过注入坏帧使会话失败。
- **资源上界靠选项与部署**：单会话每方向未读缓冲不超过 `WithWindow`（默认 4 MiB）；listener 并发会话与 accept backlog 分别由 `WithMaxSessions`（默认 1024）与 `WithAcceptBacklog`（默认 64）限制；空闲会话由 `WithHeartbeatInterval`/`WithSessionIdleTimeout` 回收。没有这些上界兜底的开放部署可被大量 `OPEN` 或慢读会话消耗内存。
- **异常终止后的回收边界**：对端进程崩溃时，本端依靠 NATS 连接断开/重连（`ErrClosed`）或默认心跳/空闲超时 60s（`ErrIdleTimeout`）回收会话、订阅与缓冲；本端进程崩溃后自身资源由操作系统回收，NATS 删除其订阅。关闭存活检测（心跳与空闲同为 0）、收到对端 `FIN` 后不本地关闭、或握手阶段被放弃且服务端未 `Accept` 的会话依赖本地 `Close`、`Listener.Close` 或进程退出；这些是可用性/资源上界的残余边界，不是身份认证绕过，标准用法见 [`docs/deployment.md`](docs/deployment.md) §8.1。
- **入站数值有上限**：`OPEN` 中的分片与窗口、`ACCEPT` 中的分片、`CREDIT` 的金额与累计值、`REFUSE` 的长度（线上最多 259 字节，超长按协议错误处理）都在使用前校验；选项中的超时上限为 `MaxInt64` 纳秒取整到毫秒（约 292 年），超出在 `Listen`/`Dial` 入口拒绝。
- **错误回调不做日志与限流**：`WithErrorHandler` 在 NATS 调度 goroutine 上执行，不得阻塞；回调自身 panic 会被隔离在该回调边界并计数，不会拖垮 NATS goroutine。库不内建日志或速率限制，持续发送坏帧会持续触发回调，日志速率控制属于部署侧策略。
- **没有 per-RPC subject 路由与 ACL**：会话内所有 drpc 帧共用固定 subject，NATS 权限只能按服务命名空间授予，不能按 RPC 方法细分。

完整清单见 [`README.md`](README.md) 的「非目标与限制」、[`docs/protocol.md`](docs/protocol.md) §9 与 [`docs/deployment.md`](docs/deployment.md) §9。

## 供应链

- GitHub Actions 固定到提交 SHA（`.github/workflows/`），由 Dependabot 每周提更新 PR（GitHub Actions 与 Go 模块）。
- Go 依赖由 `go.sum` 固定；`govulncheck` 在 CI 的 `vuln` job 中运行。
- Go 版本策略见 [`docs/decisions.md`](docs/decisions.md) 的 ADR-011：`go` 行声明最低支持版本（当前 `go 1.27.0`），`toolchain` 固定开发、CI 与证据验证的补丁版本（`go1.27.5`）；标准库安全修复通过 `toolchain` 与 `govulncheck` 门禁落实。
- nightly 只使用 `go.mod`/`go.sum` 固定的模块（`nats-server/v2` 在进程内启动），不拉取浮动的容器镜像。
