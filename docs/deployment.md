# 部署指南

本文说明如何把基于 `drpc-nats` 的服务部署到 NATS 上：拓扑选择（含私有云/混合云）、优雅摘流与 readiness、NATS subject 权限最小集、账号与租户隔离、TLS/认证、限额，以及部署层面的非目标、故障处理与异常终止回收边界（§8.1）。线协议细节见 [protocol.md](protocol.md)，相关决策见 [decisions.md](decisions.md) 的 ADR-016 与 ADR-021。

本文不包含任何凭据、真实地址或证书；示例中的 `<...>` 为占位符，`hub.example.com` 属于文档保留域名。

## 1. 角色与前置条件

`drpc-nats` 只有两种角色：

- **listener 侧（服务端）**：进程调用 `drpcnats.Listen(nc, service, opts...)`，把返回的 `Listener` 交给 `drpcserver.Serve`，等待并接受会话。
- **client 侧（调用方）**：进程调用 `drpcnats.Dial(ctx, nc, service, opts...)`，把返回的 `net.Conn` 交给 `drpcconn.New`（并发用 `drpcpool`）。

两侧都必须连接到**同一个 NATS subject 命名空间**（同一账号，或通过 leaf node 扩展到同一账号）。部署前确认：

- 同一服务、同一 queue group（默认等于服务名）、同一 prefix 的多个 listener 才会互相分摊新会话；`<prefix>.<service>` 是隔离单位。
- 两侧的 `WithPrefix`、`WithChunkSize`、`WithWindow` 保持一致。分片与窗口在握手时取双方较小值，但一致配置让容量规划可预测。
- `*nats.Conn` 由应用创建、配置和关闭；`drpc-nats` 只借用，从不关闭它。
- 两侧都应为 NATS 连接注册 `nats.ErrorHandler` 并记录错误，尤其是 `nats.ErrPermissionViolation`（见 §4）。

## 2. 拓扑

### 2.1 同集群、同账号（基线）

服务实例与客户端各自连接最近的 NATS server，NATS 集群的 route 负责跨节点转发。`drpc-nats` 不关心 NATS 的集群拓扑，只要求 open subject 的订阅与各会话 subject 的发布/订阅最终可达。

### 2.2 私有云 / 混合云：两种接法

典型约束是私有云不开放入站端口、只允许出站。以下两种接法都能让私有云内的 drpc-nats 进程与外部客户端互通，选择取决于进程数量与运维边界。

#### 方案 A：出站 NATS 连接（应用直连可达的 NATS）

私有云内的 drpc-nats 进程直接用 `nats.Connect` 连到边界可达的 NATS（或 NATS 网关），只需放行出站 TCP（NATS client 端口或 TLS 端口）。

- 适合：进程数量少、已有 NATS 网关与账号体系、不希望多维护一个组件。
- listener 与 client 哪一侧在私有云内都可以，取决于服务提供方在哪边。
- 注意：每个进程各自维持到 NATS 的连接；NATS 连接断开/重连时（如 NATS server 重启或网络分区）已有 drpc 会话立即以 `ErrClosed` 失败且不续传，listener 在重连后继续接受新会话，客户端需重新 `Dial`（见 §8）

#### 方案 B：私有云内 leaf node（多进程/多服务共享出口时推荐）

在私有云内部署一个（或一主一备）`nats-server` 作为 leaf，由它主动向 hub 的 leafnode 端口建立出站连接；私有云内的 drpc-nats 进程只连接本地 leaf 的 client 端口。

- 好处：对外只开一条（或少量）leafnode 出站连接；内部流量可留在 leaf 本地；hub 侧的认证与 ACL 集中在 leafnode 链路上维护。
- 两个方向都可用：listener 在 leaf、client 在 hub（本仓库 [leaf_test.go](../leaf_test.go) 验证的形态），或反过来。leaf 把订阅兴趣按需传播到 hub，因此两侧看到的是同一个 subject 命名空间。
- queue group 会跨 leaf 传播，NATS 按权重在成员间分摊新会话；会话粘性不变（一个会话只属于接受它的那个 listener）。
- `StopAccepting`/`ResumeAccepting` 在 leaf 本地取消/重建订阅并 `Flush`。兴趣撤销传播到 hub 是异步的，见 §3 的说明。
- 安全边界在 leafnode 链路上：leaf 上的客户端在 hub 看来属于同一个账号。必须为 leafnode 配置 TLS 与认证，并在 hub 的 leafnode 用户权限或 leaf remote 的 `deny_imports`/`deny_exports` 上限制可跨越的 subject 命名空间，否则 leaf 上任意客户端都能读写 hub 上同账号的其他 subject。

配置骨架（只示意结构，证书、用户名、密码均需替换并由密钥管理注入）：

hub 侧：

```text
port: 4222
leafnodes {
  listen: "0.0.0.0:7422"
  tls {
    cert_file: "<hub-leaf-cert>"
    key_file:  "<hub-leaf-key>"
    ca_file:   "<ca-cert>"
  }
  authorization {
    users = [
      { user: "<leaf-user>", password: "<leaf-password>" }
    ]
  }
}
```

leaf 侧：

```text
port: 4222
leafnodes {
  remotes = [
    {
      url: "nats-leaf://<leaf-user>:<leaf-password>@hub.example.com:7422"
      tls {
        ca_file:   "<ca-cert>"
        cert_file: "<leaf-cert>"
        key_file:  "<leaf-key>"
      }
    }
  ]
}
```

说明：

- 端口 `4222`（client）与 `7422`（leafnode）是 NATS 默认值，按实际环境调整。
- leaf 的本地客户端连接配置取决于私有云内部策略；如果 leaf 与进程同机或在内网可信区，可以按内网要求配置认证/TLS。
- 若要限制可跨越的 subject，在 hub 的 leafnode 用户上配置 publish/subscribe 权限，或在 leaf 的 remote 上配置 `deny_imports`/`deny_exports`（具体语法以所用 nats-server 版本文档为准）。
- 本仓库测试用进程内 hub+leaf 覆盖了跨 leaf 的会话往返、drpc 一元 RPC 与摘流/恢复（`TestLeafNodeTransport`、`TestLeafNodeDRPC`），但不覆盖真实网络上的 TLS 与多跳 leaf 链，部署前需在目标环境验证。

#### 两种接法的取舍

| 维度 | 方案 A：出站 NATS 连接 | 方案 B：leaf node |
|---|---|---|
| 额外组件 | 无 | 私有云内一个（或一对）nats-server |
| 出站连接数 | 每个进程一条（或按应用配置多条） | 每个 leaf 一条（到 hub，可配多个 remote） |
| 进程直连 NATS | 是，需能访问 NATS 网关 | 只连本地 leaf |
| 内部流量 | 全部经 hub/网关 | 同一 leaf 内的发布/订阅可留在本地 |
| ACL/认证落点 | hub 的账号与用户 | leaf 本地用户 + leafnode 链路认证 + 可选的导入/导出限制 |
| 运维复杂度 | 低 | 中（多维护 leaf、监控 leaf 连接与重连） |

## 3. 优雅摘流与 readiness

`drpc-nats` 不内建健康检查探针，也不自动感知业务健康。它提供的是**停止接新会话**的原语：`Listener` 接口的 `StopAccepting()` 与 `ResumeAccepting()`（ADR-015）。把 readiness 探针、编排系统的摘流与这两个方法串起来，是部署方的责任。

行为回顾：

- `StopAccepting` 幂等：把本实例移出 open subject 的 queue group 并等待 `Flush`，返回后 NATS 不再把新 `OPEN` 路由到本 listener。同组其他 listener 照常接单；没有其他 listener 时，新 `Dial` 返回包装 `nats.ErrNoResponders` 的错误。
- 它**不关闭已有会话**（包括已建立但尚未被 `Accept` 取走的会话）。摘流期间已在投递中的 `OPEN` 回 `REFUSE busy`（原因 `listener is not accepting sessions`）；并发窗口内已被 NATS 路由、又在 `nats.go` 本地取消订阅时被丢弃的 `OPEN` 表现为握手超时。
- `ResumeAccepting` 幂等：以原 queue group 重新订阅并等待生效，之后新 `Dial` 重新有机会落到本实例。
- `Close`（或取消 `drpcserver.Serve` 的 `ctx`）仍会关闭全部会话；`Listener` 不提供“等待全部会话自然结束”的方法，排空等待由应用或编排系统的 grace period 决定。
- 经 leaf node 部署时，取消订阅的兴趣撤销传播到 hub 是异步的。摘流后的短时间内，hub 侧 `Dial` 仍可能被路由到正在摘流的 leaf listener，得到 `REFUSE busy`，或落入手握超时。客户端应把 `ErrRefused`（busy）、`nats.ErrNoResponders` 与握手超时视为可重试错误，并做有上限的退避重试。
- **自动关闭**：借用 NATS 连接永久关闭/断开（`DISCONNECTED`/`CLOSED`，含 `nc.Drain()`），或 open 订阅意外关闭/成为慢消费者时，listener 会自动进入关闭状态：`Accept` 返回 `net.ErrClosed`，已有会话被失败（连接已死时）或优雅关闭（仅 open 订阅慢消费者时），`StopAccepting`/`ResumeAccepting` 返回 `ErrClosed`。此时 readiness 应转为不就绪，由 supervisor 重建 NATS 连接与 listener；仅是 `RECONNECTING` 时 listener 不关闭，重连后继续接单，但旧会话已失败（见 §8.1）。

### 3.1 推荐的 readiness + 下线顺序

1. 实例收到下线信号（例如 Kubernetes 的 `preStop` 或 `SIGTERM`）后，先把 readiness 置为不就绪，并调用 `StopAccepting()`。
2. readiness 探针失败后，编排系统把该实例从流量端点摘除；新会话不会再被路由过来。
3. 等待已有会话自然完成（或等待 grace period 到期）。
4. 取消 `drpcserver.Serve` 的 `ctx` 或调用 `Close`，关闭剩余会话并退出进程。

恢复接单时反向操作：先 `ResumeAccepting()`，确认成功后再让 readiness 探针通过。

### 3.2 应用内示例

下面的骨架把 readiness 探针（HTTP）与 `StopAccepting`/`ResumeAccepting` 绑定；具体探针路径、超时和信号处理按实际服务调整。

```go
var (
	accepting atomic.Bool
	lis       drpcnats.Listener
)

// readiness 探针：只有本实例愿意接收新会话时才返回 200。
http.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
	if !accepting.Load() {
		http.Error(w, "draining", http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
})

// 下线：先摘流，再让 readiness 失败。
drain := func() {
	accepting.Store(false)
	if err := lis.StopAccepting(); err != nil {
		log.Printf("stop accepting: %v", err)
	}
}

// 恢复接单：先恢复订阅，再让 readiness 通过。
resume := func() {
	if err := lis.ResumeAccepting(); err != nil {
		log.Printf("resume accepting: %v", err)
		return
	}
	accepting.Store(true)
}
```

进程启动时 `accepting.Store(true)` 应在 `Listen` 成功之后执行。`drpcserver.Serve(ctx, lis)` 在 `ctx` 取消时会关闭 listener 并等待会话退出；`StopAccepting` 本身不会让 `Serve` 返回。

### 3.3 编排系统注意事项

- readiness 探针只反映本实例是否接受新会话；业务自定义的健康条件（依赖是否可用等）应在调用 `ResumeAccepting`/`StopAccepting` 的决策里一起考虑。
- 滚动发布时，如果同组没有其他健康 listener，摘流窗口内的新 `Dial` 会得到 `nats.ErrNoResponders`；客户端需要重试。
- 已有会话不会迁移到其他实例；需要转移的调用方应结束当前会话并重新 `Dial`（`drpcpool` 会跳过已关闭的连接并重新拨号）。

## 4. NATS 权限（ACL）最小权限表

`drpc-nats` 的隔离单位是 `<ns>`，其中 `<ns> = <prefix>.<service>`（`<prefix>` 默认 `drpc`，`<service>` 为单段 subject token）。NATS 权限是 subject 命名空间级的，**不是** RPC 方法级；`sid` 是随机的会话标识，不是认证凭据，NATS 也不会向订阅者传递发布者身份。

令 `<ns>` 为某个服务的前缀命名空间（例如 `drpc.echo`），最小权限如下：

| 角色 | Publish 允许 | Subscribe 允许 |
|---|---|---|
| listener | `<ns>.s2c.>`、`<ns>.ctrl.s2c.>` | `<ns>`（queue group，默认组名为 `<service>`）、`<ns>.c2s.>`、`<ns>.ctrl.c2s.>` |
| client | `<ns>`、`<ns>.c2s.>`、`<ns>.ctrl.c2s.>` | `<ns>.s2c.>`、`<ns>.ctrl.s2c.>` |

说明：

- listener 需要发布 `s2c`（`ACCEPT`/`REFUSE` 与下行 DATA/FIN）和 `ctrl.s2c`（下行 `CREDIT`/`PONG`）；需要订阅 open subject `<ns>`（接收 `OPEN`）以及每个会话的 `c2s`、`ctrl.c2s`。
- client 需要发布 `<ns>`（`OPEN`）与上行数据/控制 subject；需要订阅自己会话的 `s2c` 与 `ctrl.s2c`。
- queue group 名不是独立 subject，不需要额外权限。
- 上表按“整个服务命名空间”授权。若一个 NATS 用户需要同时服务多个服务，把多个 `<ns>` 的规则并列即可；跨租户请用账号或不同 prefix，见 §5。
- 这些规则已由 [acl_test.go](../acl_test.go) 写成可执行测试：`TestACLMinimalPermissions` 验证最小权限下双向大载荷（触发双向 `CREDIT`）可完成；`TestACLEnforcesPermissions` 验证越权订阅/发布被 NATS 拒绝；`TestACLDeniedDialTimesOut` 与 `TestPrefixIsolationWithNATSPermissions` 验证错误配置的客户端无法建立会话。

### 4.1 权限错误的暴露方式

- **发布与异步订阅的越权**由 NATS 异步上报：`nats.go` 的 `Publish` 本身通常返回 `nil`，错误通过 `nats.ErrorHandler` 送达（`errors.Is(err, nats.ErrPermissionViolation)`）。`SubscribeSync` 默认也要等到 `NextMsg` 或错误处理器才能看到；启用 `nats.PermissionErrOnSubscribe(true)` 后可在同步订阅路径上观察到拒绝。因此两侧都必须配置 `nats.ErrorHandler`，并对权限违规告警。
- **`Listen` 不会同步报告 open 订阅被拒**：`Listen` 内部的 `QueueSubscribe` 权限失败只经 NATS 异步错误通道上报，`Listen` 本身可能成功返回。若 open 订阅未生效，客户端 `Dial` 会表现为 `nats.ErrNoResponders` 或握手超时。`TestACLMisconfiguredListenerReportsAsyncError` 固定了这一行为，部署后应通过 NATS 连接错误日志或就绪自检确认 listener 真的收到了订阅。
- **`Dial` 在客户端权限不足时**通常以握手超时（包装 `context.DeadlineExceeded`）失败，同时 NATS 错误处理器收到权限违规；若客户端有权限但无人监听，则返回包装 `nats.ErrNoResponders` 的错误。

## 5. 账号与租户隔离

- **账号是强隔离边界**：不同 NATS 账号默认不能互通 subject，除非显式配置导入/导出。需要强隔离的租户/信任域应使用独立账号；需要跨账号暴露服务时，只导入/导出该服务命名空间，不要把整个 `drpc.>` 或 `>` 作为导入/导出范围。
- **同账号内用 prefix 做逻辑隔离**：不同租户使用不同的 `WithPrefix`，例如租户 A 用 `tenantA.drpc`、租户 B 用 `tenantB.drpc`，并分别配用户与权限：

| 用户 | Publish 允许 | Subscribe 允许 |
|---|---|---|
| 租户 A listener | `tenantA.drpc.echo.s2c.>`、`tenantA.drpc.echo.ctrl.s2c.>` | `tenantA.drpc.echo`、`tenantA.drpc.echo.c2s.>`、`tenantA.drpc.echo.ctrl.c2s.>` |
| 租户 A client | `tenantA.drpc.echo`、`tenantA.drpc.echo.c2s.>`、`tenantA.drpc.echo.ctrl.c2s.>` | `tenantA.drpc.echo.s2c.>`、`tenantA.drpc.echo.ctrl.s2c.>` |

  租户 B 同理，只需把前缀换成 `tenantB.drpc`。`WithPrefix` 本身不是安全机制，隔离必须由 NATS 权限或账号落实；`TestPrefixIsolationWithNATSPermissions` 验证了租户 A 的客户端无法向租户 B 的前缀建立会话。

- 多个服务共享一个前缀时，用不同 `<service>` 区分；同一服务需要灰度/版本分流时，可用不同 `<service>`（例如 `echo_v2`）或不同 prefix 配合各自的权限与 queue group，而不是在 `drpc-nats` 内做按方法或按版本的路由。
- 不要为所有租户开放 `<prefix>.>` 通配符权限；按 `<ns>` 精确授权，避免一个租户的 listener/client 能读写其他服务的会话 subject。

## 6. TLS 与认证

`drpc-nats` 自身不提供加密或对端认证，安全性完全由 NATS 连接提供：

- **客户端到 NATS**：使用 NATS 的 TLS 选项或 `tls://` URL，并配置 CA；需要双向认证时提供客户端证书（mTLS）。不要把证书校验关掉，也不要在代码或仓库里硬编码凭据、私钥或连接串；用密钥管理或只读挂载注入。
- **NATS server**：在 client 端口配置 TLS 与认证（用户名/密码、NKey、JWT/credentials 等按部署体系选择）；leafnode 端口同样必须配置 TLS 与认证（见 §2.2）。
- **认证与权限的关系**：认证决定“是谁”，权限决定“能读写哪些 subject”；两者都需要。仅有认证而没有按 §4 限制权限，任意已认证用户都能向其他服务的会话 subject 发布或订阅。
- **数据保护范围**：NATS 链路上的 TLS 保护 drpc 字节流；如果某个 hop 是明文 NATS，该 hop 上的会话数据与帧就是明文。跨主机/跨云部署应确保每一段（包括 leafnode 链路）都启用 TLS。
- 本仓库的进程内测试使用 loopback 明文连接；TLS/mTLS 配置属于部署环境验证项，不在默认测试覆盖范围内。

## 7. 限额与容量

`drpc-nats` 侧（默认值见 README 与 ADR-014）：

| 参数 | 默认 | 说明 |
|---|---|---|
| `WithMaxSessions` | 1024 | 每个 listener 的并发会话上限（含建立中、待 `Accept` 与已 `Accept`）；超出回 `REFUSE busy` |
| `WithAcceptBacklog` | 64 | 已建立但尚未被 `Accept` 取走的会话上限；超出回 `REFUSE busy` |
| `WithHandshakeTimeout` | 5s | `Listen` 等待订阅生效、`Dial` 限制整个 `OPEN` 往返 |
| `WithHeartbeatInterval` / `WithSessionIdleTimeout` | 20s / 60s | 客户端发 `PING`，双向空闲检测；两者必须同时为 0 或同时为正且心跳严格小于空闲超时；握手、心跳与空闲超时最大约 292 年（`MaxInt64` 纳秒取整到毫秒） |
| `WithChunkSize` | 64 KiB | 实际分片取配置值、对端提议与 NATS `MaxPayload-9` 的最小值 |
| `WithWindow` | 4 MiB | 每个方向的接收窗口 |

容量规划要点：

- drpc 的一个 `drpc.Conn` 同一时刻只跑一个调用或流；并发 RPC 用 `drpcpool`，池里每个连接对应一个 drpc-nats 会话。`WithMaxSessions` 应覆盖峰值并发会话数、正在握手的会话与 accept backlog。
- 每个会话在每侧占用 2 个 NATS 订阅（数据与控制），每个 listener 另占 1 个 open subject 订阅；同时注意 NATS 账号/连接的订阅数上限。
- NATS server 的 `max_payload` 若小于配置的分片大小，握手后分片会缩小，消息数与开销随之上升；默认 `max_payload` 为 1 MiB，高于默认 64 KiB 分片，一般无需调整。
- 高吞吐或大窗口场景要关注 NATS 的慢消费者阈值与写超时配置：一旦 NATS 判定会话订阅为慢消费者，会话以 `ErrSlowConsumer` 失败，不会静默丢帧后继续。
- 单个 NATS 连接与单个会话的吞吐有上限；需要更高并发时增加会话或 NATS 连接，并在目标拓扑上实测（见 [benchmarks.md](benchmarks.md) 的 caveat）。
- 心跳/空闲超时保持默认正值适合大多数部署；同时设为 0 会关闭空闲检测，对端进程崩溃失联时既没有空闲超时也收不到 NATS 连接状态变化，会话、订阅与缓冲区会保留到上层超时、本地 `Close`、`Listener.Close` 或进程退出（见 §8.1）。

## 8. 可观测性与故障处理

- 为两侧的 `nats.Conn` 配置 `nats.ErrorHandler`，记录 `nats.ErrPermissionViolation`、慢消费者、认证失败等异步错误；为 `drpcnats.WithErrorHandler` 配置非阻塞回调，记录会话级后台失败（`ErrProtocol`、`ErrIdleTimeout`、`ErrSlowConsumer`、`ErrClosed` 等）。两个回调都在 NATS 调度 goroutine 上执行，不得阻塞或做重活。`WithErrorHandler` 回调自身 panic 会被隔离在回调边界（恢复并计数），不会拖垮 NATS goroutine；但库不内建日志或限流，持续坏帧会持续触发回调，日志采样与速率控制由部署侧完成。`REFUSE` 与 `Close` 时的 `FIN` 发布失败也经该回调报告。
- 已知边界与漏洞报告渠道见根目录 [SECURITY.md](../SECURITY.md)：`sid` 不是认证凭据、没有调用方身份与内建加密、core NATS 为 at-most-once、取消会拆整条客户端连接、资源上界依赖 `WithMaxSessions`/`WithAcceptBacklog`/`WithWindow` 与 NATS 权限。
- `Dial` 错误分类：包装 `nats.ErrNoResponders` 表示当前没有 listener 订阅 open subject（未部署、全部摘流、权限/前缀不匹配）；包装 `ErrRefused` 表示被拒绝（`busy` 为限额或摘流中，`closed` 为 listener 正在关闭，其他为协议/内部错误）；包装 `context.DeadlineExceeded` 多为握手超时（路由未收敛、权限不足或网络问题）。
- **NATS 断线、重连与重启**：`nats.go` 会自动重连并重发订阅，但已有 drpc 会话不保留。任一端观察到 `DISCONNECTED`/`RECONNECTING` 就立即把该 NATS 连接上的全部会话以 `ErrClosed` 失败并释放定时器、订阅与缓冲，不等丢帧后的 `ErrProtocol` 或 `ErrIdleTimeout`，避免出现心跳仍在刷新空闲定时器的僵尸会话。重连完成后 listener 继续有效（open 订阅无在途状态，自动恢复）并接受新 `Dial`；旧 `drpc.Conn` 不可复用。上层重试应只针对幂等或可安全重放的调用（`TestListenerSurvivesNATSReconnectAfterServerRestart` 覆盖 NATS server 关闭并在同端口重启的场景）。
- **listener 自动关闭**：NATS 连接永久关闭/断开（含 `nc.Drain()`）或 open 订阅被关闭/成为慢消费者时，`Listener` 自动关闭，`Accept` 返回 `net.ErrClosed`，`StopAccepting`/`ResumeAccepting` 返回 `ErrClosed`；连接已死时其上会话以 `ErrClosed` 失败（不向死连接发 `FIN`），仅 open 订阅慢消费者时会话优雅 `Close`（发送 `FIN`）。应用/supervisor 应把 `Accept` 返回 `net.ErrClosed` 视为 listener 生命周期结束并重建。
- 被取消的进行中 RPC 会按 drpc 自身语义关闭整条客户端连接；这是 drpc 的行为，与传输无关，`drpcpool` 会自动丢弃并重建连接。
- 建议监控：活跃会话数、`Dial` 失败分类、`ErrRefused` 的拒绝码、`ErrSlowConsumer`/`ErrProtocol`/`ErrIdleTimeout`/`ErrClosed` 计数、listener 是否处于摘流或已关闭状态、`nats.Conn.NumSubscriptions()`（基线：空闲 listener 仅有 1 个 open 订阅，每个会话每侧 2 个，关闭后应回落）、`nats.Conn` 重连次数与 `ClosedHandler`、leafnode 连接数与重连次数（方案 B）。

### 8.1 异常终止与标准用法

客户端/服务端进程崩溃、被 `kill`、网络分区、NATS server 关闭或重启时，`drpc-nats` 只能回收自己观察到的资源。崩溃进程自身的内存、goroutine、定时器与到 NATS 的 TCP 连接由操作系统回收；NATS server 检测到连接断开后会删除该客户端的订阅。仍存活的对端通过两条路径回收旧会话：

- NATS 连接状态变化（`DISCONNECTED`/`RECONNECTING`/`CLOSED` 或 `nc.Drain()`）：立即 `ErrClosed`，释放会话订阅、定时器与缓冲；
- 对端只是进程消失而 NATS 连接仍在（或对端不再发帧）：默认心跳/空闲超时（20s/60s）以 `ErrIdleTimeout` 回收，客户端停止 `PING` 后两端空闲定时器都会到期。

避免把“对端已死”变成无界占用的标准用法：

- **客户端调用**：每个一元调用与流都带 `context` deadline 或 `drpcconn`/`drpcpool` 层超时；读完或放弃后显式 `Close`。被取消的进行中 RPC 会拆掉整条客户端连接（drpc 语义），不要复用旧 `drpc.Conn`。
- **服务端处理**：把 `Listener` 交给 `drpcserver.Serve`，由它在读循环 EOF/错误时关闭会话；handler 必须尊重 ctx/deadline 并及时返回，不在 handler 内做无超时阻塞 I/O。需要整体上界时通过取消 `Serve` 的 ctx 与 `Listener.Close`（或给连接设置 deadline）收尾。
- **存活检测双侧保持默认**：不要只在一侧或两侧同时把 `WithHeartbeatInterval`/`WithSessionIdleTimeout` 设为 0。关闭后静默崩溃的对端不再有 60s 自动回收，只剩上层超时、本地 `Close`、`Listener.Close` 或进程退出；协议没有保活能力位，运行期无法检测两侧配置不对称。
- **NATS 连接显式配置**：`nats.MaxReconnects`（有界或 `-1`）、`nats.ReconnectWait`、`nats.ReconnectBufSize`、`nats.PingInterval`/`nats.MaxPingsOut`；两侧注册 `nats.ErrorHandler` 与 `drpcnats.WithErrorHandler`。监听 `nats.ClosedHandler` 或由 supervisor 检测 `nc.IsClosed()`：连接永久关闭后 `Listener` 自动关闭、其上会话 `ErrClosed`，supervisor 应关闭旧 `Listener`、新建 NATS 连接并重新 `Listen`；`drpc-nats` 不会在已关闭的 `*nats.Conn` 上自动重建连接或 listener。
- **优雅退出顺序**：先 `StopAccepting()` 摘流，等待在途会话结束或 grace period 到期，取消 `drpcserver.Serve` 的 ctx / `Listener.Close()`，最后 `nc.Close()` 或 `nc.Drain()`。`nc.Drain()` 会排空并关闭 open 订阅与会话订阅，listener 自动关闭且会话以 `ErrClosed` 结束；客户端一侧的会话由自身空闲超时或整体调用超时回收。
- **监控与回收验证**：`nats.Conn.NumSubscriptions()` 空闲 listener 应为 1、每个会话每侧 2 个，异常后应回落；`Accept` 返回 `net.ErrClosed`、`ErrClosed`/`ErrIdleTimeout`/`ErrSlowConsumer`/`ErrProtocol` 计数、`WithMaxSessions` 饱和与 `REFUSE busy`（名额是否释放）、重连次数、`ClosedHandler`。
- **残余边界**：
  - 进程被强杀后没有任何清理代码能运行：本进程资源靠操作系统回收；对端靠 NATS 连接断开/重连或默认空闲超时（60s）发现。关闭存活检测时只能靠上层超时、本地 `Close` 或进程退出。
  - 服务端收到对端 `FIN` 后不会自动关闭本地会话（见 [protocol.md](protocol.md) §7.2）：需要 `drpcserver`/应用读取 EOF 并本地 `Close`；若应用既不读也不关（或会话一直未被 `Accept`），会话及其订阅保留到 `Listener.Close` 或进程退出。
  - 客户端在 `Dial` 握手阶段取消或超时：服务端可能已建立会话但尚未被 `Accept`，且客户端不会为未建立的会话发送 `FIN`，该会话只能等空闲超时（默认 60s）回收；关闭存活检测时保留到 `Listener.Close`/进程退出。建议服务端 `Accept` 循环持续运行并让 `drpcserver` 处理短命会话。
  - NATS `MaxReconnects=-1` 且 NATS server 长时间不可达时，连接停留在 `RECONNECTING`：会话已全部失败，但 listener 不会自动关闭（它等待重连以继续服务）。需要上界时设置有界的 `MaxReconnects`（耗尽后连接进入 `CLOSED`，listener 自动关闭），或由 supervisor 主动关闭。
  - core NATS 只保证 at-most-once：重连/NATS 重启期间丢失的帧无法恢复，`drpc-nats` 选择立即失败会话而不是续传；已取消/失败调用是否可重试由调用方按业务幂等性决定。
  - 自动关闭后的 `Listener` 不能恢复（`StopAccepting`/`ResumeAccepting` 返回 `ErrClosed`，`Accept` 返回 `net.ErrClosed`）；必须重新 `Listen`。
- **回归覆盖**：`TestClientProcessCrashReapsServerSession` 用真实子进程（`Kill()`）验证服务端在无 `FIN` 时按空闲超时回收会话、释放 `WithMaxSessions` 名额并取消数据/控制订阅（测试用 20ms/120ms 心跳/空闲加速，机制同默认 20s/60s）；`TestVanishedServerReapedByClientIdleTimeout`、`TestNATSDisconnectFailsSessionsAndClosesListener`、`TestNATSDrainFailsSessionsAndClosesListener`、`TestNATSConnectionCloseFailsSessions` 覆盖 NATS 连接断开/关闭/排空；`TestListenerSurvivesNATSReconnectAfterServerRestart` 覆盖 NATS server 重启与重连；`TestControlSubscriptionCloseFailsSession` 与 `TestOpenSubscriptionCloseShutsDownListener` 覆盖会话控制订阅与 listener open 订阅的 watcher。故障注入测试进一步在每类故障后核对资源回收（ADR-021）：`TestSlowConsumerSessionSubscription`、`TestSlowConsumerOpenSubscriptionShutsDownListener`、`TestProtocolViolationReleasesSessionResources`、`TestClientProtocolViolationReleasesSubscriptions`（白盒精确注入慢消费者与协议违规）；`TestAbandonedHandshakeSessionReapedByServerIdleTimeout`、`TestDialHandshakeFailureReleasesClientSubscriptions`、`TestDRPCServerNATSConnectionLossMidRPC`、`TestDRPCPoolRedialsAfterCanceledCall`、`TestLeafLinkLossReapsSessionsAndClosesListener`（黑盒握手放弃、握手失败、RPC 在途连接丢失、取消后连接池重建、leaf 链路断开）。

## 9. 部署层面的非目标与限制

- 不与 TCP drpc 或其他 drpc 传输互通；两端都必须使用 `drpc-nats`。
- 不提供跨断线续传、重传、会话迁移、exactly-once 或持久化（仅 core NATS at-most-once，不使用 JetStream）。
- 不做按 RPC 方法的 subject 路由、ACL 或负载均衡；NATS 在这里只是字节管道。
- 不内建服务注册中心、最少连接/加权调度、自动溢出、按版本/区域路由或自动故障转移；queue group 只负责分摊新会话，已有会话固定在原 listener。需要灰度/分流时通过不同 service/prefix/queue group 与独立部署实现。
- `StopAccepting`/`ResumeAccepting` 只是摘流原语，不自动感知业务健康、不主动迁移已有会话；readiness 探针、排空等待与进程退出顺序由部署方编排。
- `drpc-nats` 不提供 TLS、认证或密钥管理，全部依赖 NATS 部署；`sid` 不是认证机制。
- 不提供强制终止 handler goroutine 或跨进程清理：进程崩溃后本进程资源由操作系统回收，对端会话依赖 NATS 连接状态变化（`ErrClosed`）或默认 60s 心跳/空闲超时（`ErrIdleTimeout`）回收；关闭存活检测、收到对端 `FIN` 后不本地关闭、握手阶段被放弃且服务端未 `Accept` 的会话存在保留到本地关闭的残余边界，详见 §8.1 与 [protocol.md](protocol.md) §9。
- 进程内测试覆盖协议、摘流、leaf node 拓扑、subject ACL 与异常终止回收（含真实子进程 `Kill()`、NATS server 关闭/重启、NATS 连接关闭/排空与订阅 watcher、慢消费者与协议违规精确注入、握手放弃/失败、RPC 在途服务端连接丢失、取消后连接池重建与 leaf 链路断开；`go test ./...`），但不覆盖真实跨主机网络、TLS/mTLS、多跳 leaf 或容量上限；上线前请在目标拓扑做连通性与容量验证。
