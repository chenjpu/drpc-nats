# 架构决策记录（ADR）

| 项目 | 内容 |
|---|---|
| 状态 | 开发中（未发布），ADR-001 ~ ADR-021 |
| 格式 | 每条记录：状态、背景、决策、后果、已否决的备选 |
| 相关文档 | [protocol.md](protocol.md)、[deployment.md](deployment.md)、[benchmarks.md](benchmarks.md)、[dev-environment.md](dev-environment.md)、[README](../README.md) |

编号规则：`ADR-0NN`；只追加不修改。推翻旧决策时新增一条，并在旧条目注明 `Superseded by ADR-0NN`。

---

## ADR-001 以 NATS 字节流 + `net.Listener`/`net.Conn` 适配承载 drpc（路线 A）

**状态**：采纳。

**背景**：希望在不改 drpc、不发明新 RPC 线协议的前提下让 drpc 的服务跑在 NATS 上。可选的形态有两种：

- 路线 A：NATS 只作为可靠有序的字节管道，drpc 全部逻辑（帧、流、多路复用、元数据、错误码、生成代码）通过一个 `net.Conn` 适配层复用；
- 路线 B：为每条 RPC 建立独立 subject，把 drpc 帧拆到按方法/调用区分的 NATS subject 上，从而获得 per-RPC 的路由、ACL 与负载均衡。

**决策**：采用路线 A，新增独立项目 `drpc-nats`（模块 `github.com/chenjpu/drpc-nats`，包名 `drpcnats`）。以 `Listen(nc, service, opts...) (net.Listener, error)` 与 `Dial(ctx, nc, service, opts...) (net.Conn, error)` 作为全部对外入口；服务端 `drpcserver.New(mux).Serve(ctx, lis)`、客户端 `drpcconn.New(conn)`、并发用 `drpcpool`。

**后果**：

- drpc 的生成代码、`drpcmux`、`drpcmetadata`、`drpcerr`、`drpcpool` 原样可用；风险集中在一个可独立测试的字节流传输层。
- drpc 的 `drpcmanager` 用信号量保证一个 `Conn` 同一时刻只有一个 RPC/Stream，隧道化不损失任何多路复用能力；并发本来就要靠 `drpcpool` 开多条会话。
- NATS 退化为管道：没有 per-RPC subject 路由、ACL 与负载均衡；需要这些能力时应另做路线 B 的传输。
- 代价是服务端会话粘性与整会话失败语义（见 ADR-004、ADR-007、ADR-012）。

**已否决**：

- 路线 B：在核心 RPC 语义上不能复用 drpc 的 `drpcmanager`/`drpcstream`，需要重写调用状态机；当前没有 per-RPC ACL/路由的硬需求。
- 修改 drpc 增加 NATS transport：drpc 是外部依赖，维护分叉成本高，且 `net.Conn` 已足够表达所需抽象。

---

## ADR-002 每个会话使用固定五个 subject，`sid` 由客户端随机生成

**状态**：采纳。

**背景**：会话内的字节流需要双向数据通道与双向控制通道；drpc 需要同一会话的帧严格有序。NATS 只保证同一发布者、同一 subject 上的消息顺序。

**决策**：

- `open = <prefix>.<service>`；
- 数据：`c2s`/`s2c = <prefix>.<service>.{c2s,s2c}.<sid>`；
- 控制：`ctrl.c2s`/`ctrl.s2c = <prefix>.<service>.ctrl.{c2s,s2c}.<sid>`；
- `sid` 由客户端用 `crypto/rand` 生成 16 字节并编码为 32 位小写十六进制；`<prefix>` 为点分 token，默认 `drpc`；`<service>` 为单段 token。

**后果**：

- 数据与控制分离，控制帧（credit/ping/pong）不会排在阻塞的数据帧后面。
- 每个方向只有一个发布者（客户端发 `c2s` 与 `ctrl.c2s`，服务端发 `s2c` 与 `ctrl.s2c`），NATS 对同一连接同一 subject 的顺序保证足以支撑序号协议。
- subject 带随机 `sid`，不同会话互不干扰，客户端可以复用同一个 `*nats.Conn` 承载多个会话。
- `service`/`prefix` 在入口做严格字符集校验，派生 subject 不会包含通配符或跨越 token 边界。

**已否决**：

- 每个会话共用一个 subject 承载控制帧：控制帧会被排在大量 DATA 之后，credit 归还和心跳被队头阻塞。
- `sid` 用递增计数器或 NATS 请求的 `_INBOX`：可预测，易被其他客户端抢答或注入。

---

## ADR-003 `OPEN` 走 NATS 请求/回复，回复 subject 必须等于由 `sid` 派生的 `s2c`

**状态**：采纳。

**背景**：listener 需要从共享的 open subject 上区分不同客户端的会话，并把 `ACCEPT`/`REFUSE` 与初始 credit 只发给对应会话。若信任 `OPEN` 消息自带的 reply subject，任何客户端都能伪造 `OPEN` 让 listener 向任意 subject（包括其他会话）发消息。

**决策**：客户端先订阅自己的 `s2c` 与 `ctrl.s2c` 并 `Flush`，再用 `PublishRequest(open, s2c, OPEN)` 发布 `OPEN`。listener 校验 `msg.Reply == <prefix>.<service>.s2c.<sid>`（`sid` 取自 `OPEN` 内），不匹配则**丢弃且不回复**并报告 `ErrProtocol`；只有在通过校验后才向该派生 subject 发布 `REFUSE`、`ACCEPT` 与初始 `CREDIT`。NATS 自身在无订阅者时返回的 503 “no responders” 状态消息（空负载 + Status 头）被客户端映射为 `nats.ErrNoResponders`。

**后果**：

- 伪造 `OPEN` 无法把 listener 当作反射源，也无法向其他会话的 subject 注入拒绝帧。
- listener 无需维护“临时回复 subject”状态，`OPEN` 处理是无状态解析加派生。
- 客户端在发布 `OPEN` 前多一次 `Flush`（约 0.5 RTT），换来握手回复与初始 credit 不会丢失。
- `OPEN` 的 reply 必须在客户端和 listener 之间保持同一派生规则；任何派生逻辑改动都是线格式变更。

**已否决**：

- 使用独立 `_INBOX` 作为回复 subject：无法验证归属，且 inbox 与会话 subject 分裂，多一次映射。
- listener 在拒绝时向客户端未验证的 reply 发布 `REFUSE`：构成反射面。

---

## ADR-004 数据帧带连续序号，缺口/重复/乱序即令会话失败，不重传

**状态**：采纳。

**背景**：drpc 的流依赖字节流不丢、不重、有序。core NATS 是 at-most-once，正常情况下同一连接同一 subject 保持发布顺序；但慢消费者丢消息、连接中断、重连或恶意帧都可能破坏这一前提。

**决策**：每个数据 subject 上的帧为 `type(1) + seq(8 BE) + payload`，序号从 0 开始逐帧加 1，`FIN` 也占一个序号。接收方严格校验：`seq` 不等于期望值、`FIN` 之后再来帧、未知类型、空 DATA、带负载的 FIN、截断帧，全部以 `ErrProtocol` 使会话失败。不实现重传、确认或重放缓冲。

**后果**：

- 任何数据丢失或乱序都不会被静默地当作有效字节流交给 drpc；失败语义等同 TCP reset。
- 不引入额外 RTT 级确认；流控由 credit 负责（ADR-005），序号只负责完整性。
- core NATS 无法做到跨连接续传；NATS 连接一断，会话即失败（`ErrClosed`）。
- 慢消费者由 `nats.go` 的订阅状态事件显式感知并映射为 `ErrSlowConsumer`，而不是等序号缺口。

**已否决**：

- 缺口时等待补发/重传：core NATS 不保存历史，重传需要 JetStream 或应用层缓冲，超出“字节管道”的范围。
- 不编号、仅依赖 NATS 顺序：慢消费者或重连丢包时无法察觉，drpc 会读到被静默截断/拼接的流。

---

## ADR-005 基于 credit 的字节级流控，发送方初始 credit 为 0

**状态**：采纳（credit 归还时机由 ADR-018 修订为按 `max(W/4, 1)` 批量归还；其余不变）。

**背景**：NATS 订阅缓冲不是无界的；如果发送方不受限制地发布，`nats.go` 会把订阅判为慢消费者并丢消息，而丢消息在 ADR-004 下等于会话失败。需要端到端背压。

**决策**：

- 每个方向独立：接收方窗口 `W`（`WithWindow`，默认 4 MiB，最大 1 GiB）；发送方初始 credit 为 0，只由对端 `CREDIT(amount)` 帧增长。
- 发送方仅在 `credit > 0` 时发送 DATA，每帧取 `min(待发字节, chunk_eff, credit)`，并等量扣减 credit。
- 接收方保证未读缓冲 `<= W`，超过即 `ErrProtocol`；应用 `Read` 消费后累计 `consumed`，当缓冲清空或 `consumed >= max(W/4, 1)` 时发 `CREDIT(consumed)` 并清零。
- `credit + amount > 1 GiB` 为协议错误（`credit overflow`）；`amount` 范围 `[1, 1 GiB]`。
- 分片大小 `chunk_eff` 取配置、对端提议、NATS `MaxPayload - 9`、16 MiB 上限的最小值；`ACCEPT` 只能收紧客户端的提议。

**后果**：

- 接收方的应用不读时，发送方 `Write` 阻塞在 credit 上，NATS 订阅队列不会堆积到被判定为慢消费者。
- 缓冲清空即归还的设计避免小窗口（例如 16 字节）配合小 `Read` 时的永久阻塞；`W/4` 阈值避免每读一次就发一条控制消息。
- 与 drpc 的消息级流控叠加：drpc 自己在写消息时会分片，drpc-nats 提供的是字节级背压，两者不冲突。
- 两个方向的窗口可以不同，握手各自告知；发送上限由接收方的窗口决定。

**已否决**：

- 只靠 NATS 订阅缓冲与 `PendingLimits` 背压：满时是丢消息或慢消费者错误，而不是阻塞发送方，无法作为可靠流控。
- 停止等待（stop-and-wait）逐帧确认：每帧一个 RTT，吞吐不可接受。

---

## ADR-006 心跳由客户端发送，空闲超时双向生效

**状态**：采纳。

**背景**：NATS 连接可能半开或对端进程静默消失；drpc 在连接上阻塞读写时需要最终失败，而不是永久挂起。服务端不应为每个会话主动轮询客户端，因为客户端知道何时需要保活。

**决策**：

- 客户端每 `heartbeat`（默认 20s）在 `ctrl.c2s` 发送 1 字节 `PING`（不论是否空闲）；对端收到 `PING` 在相反方向的控制 subject 上回 `PONG`。服务端不主动发 PING。
- 收到任何入站帧（DATA、FIN、CREDIT、PING、PONG）都刷新 `lastRecv`；空闲定时器到期后复核 `lastRecv`，确实超过 `idleTimeout`（默认 60s）才以 `ErrIdleTimeout` 失败。
- `heartbeat` 与 `idleTimeout` 必须同时为 0（关闭存活检测）或同时为正且 `heartbeat < idleTimeout`；在选项校验阶段强制。
- 收到对端 FIN 后停止两种定时器。

**后果**：

- 空闲会话由客户端 PING/服务端 PONG 双向维持，两端的空闲定时器都能刷新。
- 客户端若不发心跳（例如显式关闭存活检测）而服务端开启，服务端会在 `idleTimeout` 后回收该会话；这是有意的单边强制。
- 心跳开销是每会话每 20 秒两条 1 字节消息，可忽略。
- 半开连接最迟在 `idleTimeout` 后被本地清理。

**已否决**：

- 服务端主动 PING 客户端：服务端需要为每个空闲会话维护额外的发送定时器，且客户端同样要回 PONG，不比客户端发起更省。
- 依赖 NATS 连接级 ping：NATS 自己的 ping 只检测客户端到服务器，不覆盖“NATS 正常但 drpc 对端消失或卡死”的情况。

---

## ADR-007 FIN 半关闭、本地 Close 保序，失败即整条会话

**状态**：采纳（`Close` 先刷出写合并挂起字节再发 `FIN` 的细节由 ADR-018 补充；其余不变）。

**背景**：`drpcserver`/`drpcconn` 依赖 `io.EOF` 判断对端正常结束，依赖错误判断异常。`net.Conn.Close` 必须幂等，且不能在仍有 DATA 分片在发送时把 FIN 插到前面。

**决策**：

- 本地 `Close` 幂等返回 `nil`：先置 `localClosed` 唤醒阻塞的 `Write`/`Read`，再取发送串行锁等待进行中的分片发完，然后发布 `FIN`（尽力而为），最后 `terminate()` 释放订阅与定时器。从不关闭共享的 `*nats.Conn`。
- 收到对端 `FIN` 后，已缓冲数据仍可读完再返回 `io.EOF`；此后 `Write` 返回 `ErrClosed`。
- `fail(err)` 记录首个失败且不覆盖本地已正常关闭；唤醒所有等待者，停止定时器，释放订阅，调用一次 `WithErrorHandler`。
- 错误映射：本地关闭/NATS 连接关闭或排空/订阅关闭 → `ErrClosed`（包装 `net.ErrClosed`）；慢消费者 → `ErrSlowConsumer`；空闲超时 → `ErrIdleTimeout`；畸形帧、序号、窗口、credit 违规 → `ErrProtocol`；发布失败保留底层 NATS 错误。
- 每个会话用一个 `watch` goroutine 监听数据订阅的 `SubscriptionClosed`/`SubscriptionSlowConsumer` 状态事件以及 NATS 连接的 `CLOSED` 状态。

**后果**：

- 正常关闭时对端能读到完整字节流并以 `io.EOF` 结束。
- 任何异常都使整条会话（即该 drpc 连接）失败；`drpcpool` 通过 `Unblocked()`/`Closed()` 跳过失效连接并重新拨号。
- `nats.go` 关闭连接时不会给异步订阅调用关闭回调，`watch` 必须同时监听连接级 `CLOSED` 状态，否则会话会阻塞到空闲超时。

**已否决**：

- 失败后尝试半关闭保留读方向：失败意味着字节流完整性已不可信，继续读只会把错误数据交给 drpc。

---

## ADR-008 监听限额、accept backlog 与会话注册表

**状态**：采纳。

**背景**：listener 在 NATS 回调 goroutine 中处理 `OPEN`，不能阻塞；`Accept` 由应用（`drpcserver.Serve`）在另一 goroutine 调用。需要在两者之间安全地传递已建立会话，并限制资源占用。

**决策**：

- listener 在互斥锁下维护 `active`、`sessions`、`accepted`、`acceptQ`（切片队列）与 `closed`。`acceptQ` 用有缓冲 1 的 `acceptWake` 唤醒 `Accept`，而不是无缓冲 channel，避免死会话占满队列造成死锁。
- `onOpen` 通过校验后检查：已关闭 → `REFUSE closed`；`active >= maxSessions` → `REFUSE busy`（`too many sessions`）；`len(acceptQ) >= acceptBacklog` → `REFUSE busy`（`accept backlog is full`）。通过后 `active++` 并登记会话，再订阅入站 subject、发布 `ACCEPT`/初始 `CREDIT`、入队。
- 会话在 `onOpen` 时即标记 `established`（在订阅入站 subject 之后），因为它比客户端更早完成建立。
- `remove(s)` 是会话 `onClose` 钩子，恰好调用一次：从 `sessions` 删除、`active--`，若会话尚未被 `Accept` 则从 `acceptQ` 摘除。错误路径统一调用 `s.terminate()` 走该钩子。
- `Accept` 在队列为空时等待 `acceptWake` 或 `closeCh`；关闭后返回 `net.ErrClosed`。`Close` 幂等，取消订阅 open subject 并关闭所有已登记会话（包括未取走的），但不关闭 `nc`。

**后果**：

- 未被 `Accept` 的会话若提前终止（对端关闭、协议错误），不会永久占用名额或卡住队列。
- `WithMaxSessions` 限制的是 listener 上的全部会话；`WithAcceptBacklog` 只限制已建立未取走的部分，便于诊断应用 `Accept` 过慢。
- `Close` 同时关闭所有会话，正是 `drpcserver.Serve` 在 ctx 取消时依赖的行为：`Serve` 关闭 listener，`ServeOne` 的读循环随会话关闭退出，`tracker.Wait()` 才能返回。

**已否决**：

- 用无缓冲 `chan *session` 作为 accept 队列：会话在入队前终止时无人接收，回调 goroutine 阻塞或名额泄漏。
- 后台 goroutine 逐个处理 `OPEN`：需要额外的生命周期管理，且 `onOpen` 只做有界本地操作，无必要。

---

## ADR-009 open subject 使用 queue group，默认取服务名

**状态**：采纳。

**背景**：同一服务的多个 listener（多进程或多实例）都能接收 `OPEN` 才具备水平扩展能力；但一条 `OPEN` 只能由一个 listener 应答，否则同一 `sid` 会被建立两次。

**决策**：listener 用 `QueueSubscribe(<prefix>.<service>, queue, onOpen)`，`queue` 默认等于 `service`，可用 `WithQueueGroup` 覆盖（字符集限 `[A-Za-z0-9._-]`）。`Listen` 在返回前 `Flush` 订阅，保证随后立即 `Dial` 时订阅已生效。

**后果**：

- 同服务同组的多个 listener 由 NATS 分摊 `OPEN`，每个会话只属于一个 listener，之后的所有帧都只到该 listener 的会话 subject。
- 会话不迁移：listener 退出时其会话全部关闭，客户端需要重新 `Dial`（由 `drpcpool` 等上层重试）。
- 若不同应用误用相同前缀与服务名但不同 queue group，同一 `OPEN` 会被多个 listener 应答；因此前缀/服务名应视为部署级命名空间。

**已否决**：

- 普通 `Subscribe`：多个 listener 会同时应答同一 `OPEN`，产生重复 `ACCEPT` 与会话冲突。
- 默认 queue group 用随机值：多个 listener 之间无法自动分摊。

---

## ADR-010 默认参数与硬边界

**状态**：采纳（握手/心跳/空闲超时的上限与入站 `REFUSE` 长度校验由 ADR-019 补充；其余不变）。

**背景**：需要一组对中小规模 RPC 合理、同时不会让单个错误或恶意帧耗尽内存的默认值。

**决策**：

| 项 | 默认 | 硬边界 |
|---|---|---|
| 前缀 | `drpc` | 点分 token，`[A-Za-z0-9_-]` |
| 分片 `chunk` | 64 KiB | `[1, 16 MiB]`，且不超过 `NATS MaxPayload - 9` |
| 窗口 | 4 MiB | `[1, 1 GiB]` |
| `maxSessions` | 1024 | `>= 1` |
| `acceptBacklog` | 64 | `>= 1` |
| 握手超时 | 5s | `> 0` |
| 心跳 / 空闲超时 | 20s / 60s | 同时为 0 或同时 `> 0` 且心跳更短 |
| queue group | 服务名 | `[A-Za-z0-9._-]` |
| `REFUSE` 原因 | — | 最多 256 字节 |

非法选项在 `Listen`/`Dial` 入口返回错误，不产生任何 NATS 流量。

**后果**：

- 默认窗口允许单个大消息无需等待 credit 往返，同时把每会话每方向的未读缓冲上限定在 4 MiB。
- 16 MiB 的 `chunk` 上限与 NATS 默认 `max_payload`（1 MiB）相容：默认实际值是 64 KiB，用户调大 NATS 负载上限后才能用到更大分片。
- credit 累加上限与窗口上限都为 1 GiB，避免 32 位平台溢出并为实现提供统一的越界判断。

**已否决**：

- 窗口不设上限：单个慢消费者会话可占用任意内存。
- 允许只配置心跳或只配置空闲超时：两种定时器相互依赖，单独配置只会造成难以解释的半开检测行为。

---

## ADR-011 Go 版本策略：`go 1.27.0` + `toolchain go1.27.5`

**状态**：采纳。

**背景**：沿用 `connectnats-go` 的版本策略：`go` 行写当前最低支持版本（n-1 与依赖最高要求取较大者），`toolchain` 固定到已验证补丁版；`vuln` 扫描需使用包含标准库安全修复的工具链。

**决策**：

- `go.mod`：`go 1.27.0`，`toolchain go1.27.5`。`nats.go v1.56.0` 要求 `go 1.26.0`，`nats-server/v2 v2.15.4`（仅测试依赖）要求 `go 1.27.0`，`storj.io/drpc v1.1.1` 要求 `go 1.19`；取 n-1（1.27.0）与依赖最高要求的较大值仍为 1.27.0。
- CI `vuln` job 不先跑 `actions/setup-go`，直接给 `govulncheck-action` 指定 `go-version-input: '1.27.5'`，避免 `setup-go` 导出 `GOTOOLCHAIN=local` 让扫描落到 1.27.0 而报告已修复的标准库漏洞。
- CI `build` job 额外执行 `CGO_ENABLED=0 GOARCH=386 go vet .`，以 32 位 `int` 编译库与测试，抓出 `int` 溢出常量（例如窗口/credit 边界相关代码）。
- 本地验证使用 go1.27.5 工具链；Windows 上默认 `go` 为更新版本时需 prepend 1.27.5 的 `bin` 目录并设置 `GOTOOLCHAIN=local`，否则 `goleak` 会对新版 `internal/poll` 的 goroutine 误报。

**后果**：

- 使用 1.27.0–1.27.4 的用户会被 `toolchain` 指令自动拉取 1.27.5；`go` 行不强制补丁版本。
- 当依赖或 n-1 策略变化时只需提升 `go` 行并追加新 ADR。

**已否决**：

- `go 1.27.5`：会不必要地提高最低要求，违背 n-1 策略。
- 不写 `toolchain`：CI 可能用最低版本构建，无法固定已修补的标准库。

---

## ADR-012 不改 drpc；并发交给 `drpcpool`，接受“取消拆整条会话”

**状态**：采纳。

**背景**：drpc 的 `drpcmanager` 用一个信号量保证一个 `drpc.Conn` 同时只有一个进行中的 RPC/Stream，并在客户端取消进行中的调用时终止整个 manager。这是 drpc 自身的语义，不是传输层引入的。

**决策**：

- 不 fork、不修改 drpc；`drpc-nats` 只依赖其公开包 `drpcconn`、`drpcserver`、`drpcmux`、`drpcpool`、`drpcmetadata`、`drpcerr`。
- 并发 RPC 通过 `drpcpool` 打开多条会话；`Dial` 每次调用建立独立会话。`drpcpool` 的 dial 函数返回 `drpcconn.New(conn)`。
- 文档明确说明：取消一个进行中的调用会关闭该客户端 drpc 连接，重试或后续调用应通过 `drpcpool` 取得新连接；传输层不尝试在 drpc 之外保留被取消的连接。

**后果**：

- 升级 drpc 只需更新 `go.mod`，无分叉补丁负担。
- 被取消的调用会让该会话上的其他等待者失败并由连接池重建连接；这是 drpc 的既定行为，与 TCP 传输下完全一致。
- 端到端测试 `TestDRPCCancelPropagates` 验证服务端 handler 的 ctx 被取消、客户端及时返回、新会话不受影响。

**已否决**：

- 在 `drpc-nats` 内部对 `net.Conn` 做多路复用以绕过 drpc 的单调用限制：会重复 `drpcmanager` 的职责并与 drpc 的流状态机冲突；drpc 生成代码和 `drpcpool` 已提供正确的并发路径。

---

## ADR-013 测试基建、白盒协议注入、fuzz 与分配预算

**状态**：采纳（安全/鲁棒性测试、fuzz 种子与 CI/nightly 门禁由 ADR-019 扩充；其余不变）。

**背景**：传输层的错误大多只在竞态、畸形输入或资源泄漏时出现；仅靠正常路径的往返测试不足以支撑可靠性声明。

**决策**：

- 所有测试在进程内启动真实 `nats-server`（`internal/natstest`），不依赖外部进程或固定端口；`TestMain` 在所有测试后运行 `goleak`、NATS 清理检查与 `internal/testgate` 资源门禁。
- 外部测试（`package drpcnats_test`）覆盖 `net.Conn` 语义、生命周期、握手超时/拒绝、限额、心跳/空闲、queue group 与端到端 drpc（一元、三种流、元数据、`drpcerr`、取消、`drpcpool`）。
- 白盒测试（`protocol_test.go`、`internal_test.go`）通过真实 NATS 向会话的数据/控制 subject 直接注入缺口、重复、乱序、超窗、空 DATA、截断帧、未知类型、FIN 后帧、越界 credit、畸形控制帧，以及用假服务端回复坏 `ACCEPT`/`REFUSE`，断言 `ErrProtocol` 与资源释放。
- 所有帧解析入口（`FuzzParseDataFrame`、`FuzzParseOpen`、`FuzzParseHandshakeReply`、`FuzzParseCredit`）有 fuzz 目标，校验“要么拒绝、要么重新编码与输入一致”；CI 不跑长 fuzz，本地按 README 命令短跑。
- 基准（`bench_test.go`）测往返延迟、单向流吞吐与完整 drpc 一元调用；`TestBenchmarkBudgets` 对分配次数与字节数设闸，`-race` 下跳过；时间指标只记录不设硬闸，另设宽松的延迟/吞吐下限以捕捉数量级回退。
- 文档一致性由 `TestDocumentationConsistency` 检查 ADR 编号、文档相对链接与 CHANGELOG 的 `[Unreleased]`。

**后果**：

- 测试不依赖机器上的 `nats-server` 可执行文件，Windows 与 Linux 行为一致。
- 白盒测试与内部字段（subject 名、会话结构）耦合；内部重构时需要同步更新，换来的是对每个协议错误分支的直接覆盖。
- 分配预算在非 `-race` 的 linux/amd64 CI 步骤中先跑，再跑 `-race` 全套。

**已否决**：

- 仅用 mock NATS：无法验证真实 `nats.go` 的订阅状态事件、MaxPayload、no-responders 行为与消息复制规则。
- 只测 `net.Conn` 往返：无法证明序号、credit、握手回复的错误路径会按协议终止会话。

---

## ADR-014 默认参数核对 drpc 自有默认值：分片 64 KiB 与窗口 4 MiB 沿用 `drpcwire`，其余按本项目建议值

**状态**：采纳（补充 ADR-010；不修改 ADR-010 的记录）。

**背景**：默认参数应尽量参考 drpc 库；drpc 中没有对应定义的就按本项目的建议值处理。drpc 是外部依赖，它的可配置项分布在 `drpcstream`、`drpcwire`、`drpcmanager`，需要逐项核对，不能凭名称猜测对应关系。

**核对结果**：

| drpc-nats 参数 | 当前默认 | drpc 对应定义 | 结论 |
|---|---|---|---|
| 分片 `chunk` | 64 KiB | `drpcstream.Options.SplitSize` 为 0 时传给 `drpcwire.SplitData(buf, 0)`，后者在 `n == 0` 时取 `64 * 1024`（`drpcwire/split.go`） | 保留，与 drpc 默认分帧大小一致 |
| 窗口 `window` | 4 MiB | `drpcwire.NewReaderWithOptions` 在 `ReaderOptions.MaximumBufferSize == 0` 时设为 `4 << 20`（4 MiB，`drpcwire/reader.go`），即 drpc 默认允许缓冲的最大包数据；本会话窗口就是每个方向的接收缓冲上限 | 保留，与 drpc 默认缓冲上限一致 |
| drpc 写缓冲 | 无对应选项 | `drpcwire.NewWriter(w, 0)` 默认 `4 * 1024`（`drpcwire/writer.go`） | 不映射：这是 drpc 在 `net.Conn` 之上攒批的写缓冲，不是线协议分片大小；把它当 chunk 会让每条 NATS 消息缩小 16 倍 |
| 空闲/心跳 | 20s / 60s | `drpcmanager.Options.InactivityTimeout` 默认为 0（关闭），只约束服务端 `NewServerStream` 等待客户端发起调用的时间，不检测已建立连接的半开或对端消失 | 不映射，保留本项目建议值 20s / 60s |
| 握手超时 | 5s | drpc 没有默认值，由调用方的 `ctx` / `net.Dialer` 决定 | 保留建议值 5s |
| 前缀、最大会话数、accept backlog、queue group | `drpc` / 1024 / 64 / 服务名 | drpc 没有 NATS subject 命名空间或 listener 限额，`drpcpool` 的 `Capacity: 0` 也只表示不缓存 | 保留建议值 |

**决策**：运行时不改变任何默认值，`DefaultChunkSize` 与 `DefaultWindow` 在文档中明确标注为沿用 drpc 的 `drpcwire` 默认值，其余参数标注为本项目建议值；新增 `TestDefaults`（`frame_test.go`）锁定导出的默认常量、`defaultConfig` 的解析结果，并验证 `drpcwire.SplitData(..., 0)` 仍以 `DefaultChunkSize` 分片。4 MiB 的 reader 默认值在 drpc 中未导出，按上游文档记录值在测试注释中说明。

**后果**：

- 对熟悉 drpc 的用户，默认分片与缓冲上限与 drpc 自身一致，不会因为传输层默认值过小或过大而改变 drpc 的分帧/缓冲行为预期；两个值都可通过 `WithChunkSize`/`WithWindow` 覆盖。
- 如果 drpc 升级后改变 `SplitData` 的默认分片或 reader 的默认缓冲（后者需靠人工复核），`TestDefaults` 或核对流程会暴露漂移，届时新增 ADR 决定是否跟随。
- 存活检测与 listener 限额是本项目自己的策略，不冒充 drpc 语义；用户仍可按 ADR-006 同时关闭心跳/空闲检测。

**已否决**：

- 把 `drpcwire.NewWriter` 的 4 KiB 当作分片默认值：语义不同，且会把 NATS 消息数放大约 16 倍。
- 把 `InactivityTimeout` 的默认 0 当作空闲超时默认值：那会让半开连接永远挂起；本项目的空闲检测默认开启，并允许用户显式同时设为 0 关闭。
- 把 `drpcwire.Reader` 的初始缓冲 `4096` 当作窗口默认值：它只是按需增长的起始容量，不是上限；4 KiB 窗口会让稍大的 drpc 包反复等待 credit 往返。

---

## ADR-015 Listener 提供 `StopAccepting`/`ResumeAccepting` 优雅摘流，`Listen` 返回 `Listener` 接口

**状态**：采纳（补充 ADR-009 的 queue group 负载分摊；不修改 ADR-009 的记录）。

**背景**：在 TCP/Kubernetes 部署里，readiness 探针失败会让 Service 端点摘除该实例，新连接不再进入，而已有连接可以继续跑完；`drpc-nats` 原先只有 `Close`，它会同时关闭所有已有会话，无法表达“还在服务、但别再给我新会话”。由于 NATS queue group 的成员资格完全由 open subject 的订阅决定，外部探针失败对订阅没有任何影响，读就绪与优雅下线缺少库层面的落点。另一方面，`Listen` 原先返回 `net.Listener`，即使给具体类型加方法，调用方也只能通过匿名接口断言才能使用。

**决策**：

- 导出 `Listener` 接口，内嵌 `net.Listener` 并增加 `StopAccepting() error` 与 `ResumeAccepting() error`；`Listen` 的返回类型改为 `Listen(...) (Listener, error)`。由于 `Listener` 实现 `net.Listener`，现有的 `drpcserver.Serve(ctx, lis)` 与把结果赋给 `net.Listener` 的调用方不需要改动。项目尚未发布，按 README 的“v0.1.0 前 API 可能调整”处理。
- `StopAccepting` 幂等：置 draining 标记、取消 open subject 的 queue group 订阅并 `FlushTimeout`，返回后 NATS 不再把新 `OPEN` 路由到本 listener。同组其他 listener 继续接单；没有其他 listener 时 `Dial` 得到 `nats.ErrNoResponders`。它不关闭任何已有会话，包括已经建立但尚在 accept 队列中的会话。draining 标记生效后才被投递到 `onOpen` 的 `OPEN` 回 `REFUSE busy`（`listener is not accepting sessions`），不创建会话、不占名额。
- `ResumeAccepting` 幂等：以原 queue group 重新 `QueueSubscribe` 并等待 `Flush` 生效，再清除 draining 标记。`Close` 之后两个方法返回包装 `net.ErrClosed` 的 `ErrClosed`。
- `Close` 语义不变，且在 draining 状态下仍然关闭全部会话并释放订阅。
- 并发：新增 `ctlMu` 串行化 `StopAccepting`、`ResumeAccepting`、`Close` 对 open 订阅的修改，获取顺序固定为 `ctlMu` 在前、`mu` 在后；`onOpen` 仍只取 `mu`，不会与控制操作互相等待。`FlushTimeout` 复用 `handshakeTimeout`。

**后果**：

- 编排侧（或进程内健康检查）可以在实例不再接收新流量时调用 `StopAccepting`，让 NATS 负责把新会话路由到其他实例，同时让已有 drpc 会话和排队会话继续完成；恢复接收时调用 `ResumeAccepting`。
- 该能力是“停止接新会话”的原语，不会自动感知业务健康，也不主动迁移已有会话：把 readiness 探针与 `StopAccepting` 串起来仍是部署方的责任。
- `StopAccepting` 返回后新发起的 `Dial` 不会被路由到本 listener；但并发窗口内已被 NATS 路由、随后又在 `nats.go` 本地取消订阅时被丢弃的 `OPEN` 会表现为握手超时而非 `REFUSE`。这是 `Unsubscribe` 先本地移除订阅的固有窗口，摘流调用里的 `Flush` 把窗口限制在一次往返内。
- 摘流后若同组没有其他 listener，`Dial` 返回 `nats.ErrNoResponders`；客户端需要重试或由上层探活决定何时再拨号。
- 每次摘流/恢复各增加一次 NATS `Flush` 往返；摘流是低频控制操作，不影响数据路径。

**已否决**：

- 复用 `Close` 实现摘流：会直接切断全部已有会话，与优雅下线相反。
- 保留 open 订阅并在 `onOpen` 中一律回 `REFUSE`：queue group 会把 `OPEN` 投给该成员后拒绝，既抢走同组健康实例的流量，又让客户端收到失败而不是被路由到其他实例。
- 只给具体类型加方法但保持 `Listen` 返回 `net.Listener`：调用方必须依赖匿名接口断言，API 不可发现。
- 新增独立的 drain 超时、拒绝码或协议字段：摘流不改变线协议，`REFUSE busy` 已有语义足够；等待已有会话结束属于调用方（如 `Close` 或进程退出）的编排决策。

---

## ADR-016 以 TCP 对照基准、部署指南与 leaf node/ACL 测试验证部署形态

**状态**：采纳。

**背景**：P1 之后，库本身已具备传输、流控、生命周期与优雅摘流，但部署形态还没有可照做的指南，也没有测试为部署假设背书。具体有三个缺口：

- 性能：只有 `drpc-nats` 的绝对数字，无法区分 drpc 自身开销与 NATS 字节管道引入的开销；把 NATS 的额外成本误当成库的整体性能，或反过来在调优分片/窗口时只看单一数字，都缺少对照基线。
- 文档：私有云/混合云不出站的接法（出站 NATS 连接与 leaf node）、readiness 与 `StopAccepting`/`ResumeAccepting` 的编排、NATS subject ACL 最小权限表、账号/租户前缀隔离、TLS/认证与限额，散落在 ADR 与协议文档中，没有一份面向部署者的入口。
- 验证：leaf node 拓扑能否承载会话（含双向大载荷、drpc 端到端与摘流/恢复）、最小权限表是否真的足够且越权会被拒绝、权限配置错误如何暴露，都需要可执行测试，否则 subject 布局或 nats.go 行为变化时文档会悄悄失真。

**决策**：

- 新增 `bench_tcp_test.go`：提供 `BenchmarkTCPPingPong`、`BenchmarkTCPStream`、`BenchmarkTCPDRPCUnary`，与 `bench_test.go` 的三个 NATS 基准一一对应；使用 loopback TCP、复用 `benchServeDRPC`，连接与 goroutine 在基准结束时干净关闭。TCP 基准只作参考，不纳入 `TestBenchmarkBudgets` 分配预算。
- 新增 `docs/benchmarks.md`：记录六个基准的对应关系与运行命令、linux/amd64 实测参考表（含日期、环境与选项）、如何解读（一元 RPC、PingPong、Stream、分配来源）以及 caveat（进程内 NATS、loopback、无 TLS、平均值非尾延迟、非容量承诺）。数字来自真实运行，随负载波动，只作数量级对照。
- 新增 `docs/deployment.md`：覆盖角色与前置条件、同集群基线与私有云/混合云的两种接法（方案 A 出站 NATS 连接、方案 B 私有云内 leaf node，含 hub/leaf 配置骨架与安全边界）、readiness + 摘流编排顺序与应用内示例、NATS subject 最小权限表及权限错误暴露方式、账号与租户 prefix 隔离、TLS/认证、限额与容量、可观测性与故障处理、部署层面非目标。文档不含凭据、真实地址或开发环境地址；示例域名使用文档保留域。
- 新增 `leaf_test.go`：在进程内启动 hub 与 leaf 两个 `nats-server`（hub 的 `LeafNode.Port=-1` 由系统分配随机端口后回写，leaf 以 `nats-leaf://` remote 主动连接，等待两端 `NumLeafNodes()>0`），验证跨 leaf 的 `Dial`/`Accept` 与超过一个窗口的双向 roundtrip（DATA 与 CREDIT 都跨越 leaf 链路）、经 leaf 的完整 drpc 一元 RPC，以及 leaf 上 `StopAccepting` 后 hub 侧 `Dial` 最终得到 `nats.ErrNoResponders`、已有会话不受影响、`ResumeAccepting` 后可重新建立会话。测试对兴趣传播的异步窗口使用最终一致重试，只对 `ErrNoResponders` 与握手超时重试。
- 新增 `acl_test.go`：用 `server.Users` + `server.Permissions` 把部署文档的最小权限表写成测试。`TestACLMinimalPermissions` 验证 listener/client 仅持文档权限即可建立会话并完成触发双向 CREDIT 的大载荷往返；`TestACLEnforcesPermissions` 验证越权订阅（`PermissionErrOnSubscribe` 下 `NextMsg` 返回 `nats.ErrPermissionViolation`）与越权发布（经 `nats.ErrorHandler` 异步捕获）被拒；`TestACLMisconfiguredListenerReportsAsyncError` 固定“open 订阅被拒只经 NATS 异步错误通道上报、`Listen` 仍返回成功”的行为；`TestACLDeniedDialTimesOut` 与 `TestPrefixIsolationWithNATSPermissions` 验证无权限用户与跨租户前缀的 `Dial` 以握手超时失败并触发权限违规。测试凭据只是进程内测试服务器的占位值，不写入文档。
- 在 `internal/natstest` 抽出 `RunServerOnly`，供需要自定义用户/权限的测试启动不带默认客户端的进程内 server；`RunServerWithOptions` 行为不变并复用它。
- 追加本 ADR，`docs/decisions.md` 状态范围更新为 `ADR-001 ~ ADR-016`；同步更新 `README.md`、`docs/dev-environment.md`（基准说明、TCP 对照参考、过时的提交状态描述）与 `CHANGELOG.md`。

**后果**：

- 部署文档中的最小权限表与 leaf node 拓扑结论有测试背书；以后修改 subject 布局、队列订阅方式或权限需求，`acl_test.go` 与 `leaf_test.go` 会先失败，而不是等部署后才发现。
- TCP 对照给出了 drpc 自身基线：loopback 条件下，一元 RPC 的 drpc-nats 相对 TCP 的增量主要来自 NATS 往返、消息对象与投递路径的分配（约 56 µs、约 37 次分配、约 3.2 KB/RPC）；PingPong 约 10 倍、Stream 约 1/5 吞吐的差异来自 NATS 分帧、路由拷贝与 credit 流控。调优分片/窗口/心跳后应同时重跑两组基准，避免把 drpc 成本误判为传输成本。
- 基准与拓扑/ACL 测试都跑在进程内与 loopback 上，不能替代真实跨主机、TLS/mTLS、多跳 leaf 或生产负载下的容量验证；`docs/benchmarks.md` 与 `docs/deployment.md` 已明确写出这一边界，并要求部署前在目标拓扑复测。
- leaf node 的订阅兴趣传播是异步的：leaf 上 `StopAccepting` 后，hub 侧 `Dial` 在传播窗口内仍可能被路由到正在摘流的 listener，得到 `REFUSE busy` 或握手超时；文档要求客户端把 `ErrRefused`（busy）、`nats.ErrNoResponders` 与握手超时视为可重试错误。
- 权限违规主要通过异步错误通道暴露，`Listen` 与 `Dial` 的返回值可能只是成功或超时；部署指南据此要求两侧必须配置 `nats.ErrorHandler` 并监控权限违规。
- 新增的 leaf/ACL 测试会多启动内嵌 NATS server 与若干连接，仍通过 `natstest` 纳入 `CheckClean`、`goleak` 与 `testgate` 资源门禁。

**已否决**：

- 把 TCP 基准也纳入 `TestBenchmarkBudgets`：TCP 数字受内核缓冲与调度影响，且测的是 drpc/内核行为，不适合作为本库的分配 ratchet；预算继续只锁 NATS 路径。
- 只写部署文档、不为权限表与 leaf 拓扑加测试：无法自动发现文档漂移，尤其是 `QueueSubscribe` 权限失败只走异步通道、leaf 兴趣传播异步这类容易写错的行为。
- 在默认测试里依赖外部 NATS 集群、真实证书或跨主机网络：破坏“测试只用进程内真实 nats-server、不依赖外部服务”的基线，也引入密钥管理负担；TLS/mTLS 与多主机验证留给部署前环境验证。
- 新增独立的基准工具或外部依赖：`go test -bench` 与现有 `bench_test.go` 已足够，TCP 基准直接放在同包测试中复用 `benchServeDRPC` 与清理设施。

---

## ADR-017 可运行 echo 示例、分时长 soak 与 v0.1.0 发布门禁

**状态**：采纳。

**背景**：P0–P2 之后库、协议、部署文档、leaf/ACL 测试与基准已就位，但还缺两项发布前工作：

- 示例：README 与 `e2e_test.go` 只有片段和测试，用户无法用一条命令直接体验完整链路；示例如果依赖 `internal/testpb` 或外部 NATS，既不可复制也不适合作为入门入口。
- 稳定性验证：常规测试都是毫秒到秒级的短用例，无法暴露“每会话泄漏一个 goroutine/定时器/对象”这类随运行时长累积的问题；首个版本发布前需要可重复的 soak 负载与明确的资源判据。

**决策**：

- 新增 `examples/echo` 独立示例包（`package main`）：自带的 `echopb/echo.proto` 与生成的 `echo.pb.go`、`echo_drpc.pb.go` 不依赖 `internal/testpb`，用户可以直接复制为自己的服务模板；`service.go` 实现 Echo（回显、`meta` 元数据、`fail` 返回 `drpcerr` 42、三种流），`main.go`/`demo.go` 实现 `demo`、`server`、`client` 三种模式与 `-url`、`-service` 参数。
  - `demo`（默认）在进程内启动随机 loopback 端口的 `nats-server`，随后起服务端与客户端演示一元、元数据、`drpcerr`、三种流、`drpcpool` 并发和 `StopAccepting`/`ResumeAccepting`；`-url` 连接外部 NATS；`server`/`client` 分别只跑一侧，`server` 收到 `Ctrl+C`/`SIGTERM` 时先 `StopAccepting` 再退出。
  - 进程内 NATS 只存在于示例的 demo 模式，生产代码应连接真实 NATS 部署并按 `docs/deployment.md` 配置 TLS、认证与 ACL；示例不含任何凭据或真实地址，默认值只用 `127.0.0.1` 随机端口与 `nats://<host>:4222` 占位符。
  - `examples/echo/main_test.go` 覆盖完整 demo 输出（含摘流期间 `nats.ErrNoResponders`、已有会话继续可用、恢复后新会话）、非法参数/未知模式，以及 `server`+`client` 分进程模式。示例包随 `go build ./...`、`go vet ./...`、`golangci-lint run ./...` 与 `go test ./...` 一起检查；`examples/echo/README.md` 说明运行方式与重新生成命令。
- 新增 `soak_test.go` 的 `TestSoak`：
  - 时长由 `DRPCNATS_SOAK_DURATION` 决定，未设置默认 `3s`（使短 soak 随每次 `go test ./...` 执行），`0` 跳过，可设 `10m` 等用于发布前 soak；并发由 `DRPCNATS_SOAK_WORKERS` 决定，默认 4、范围 1–32。
  - 每个工作协程每次迭代先用 `Dial` 新建一条会话执行一种操作并关闭（会话 churn），再在 `drpcpool` 连接上执行一种操作（复用、取消后重拨）；9 种操作循环覆盖小/中/大一元（大载荷 320 KiB 超过 soak 监听器与拨号方的 256 KiB 窗口，配合 16 KiB 分片强制 credit 往返）、元数据、客户端流、服务端流、双向流、`drpcerr` 应用错误（并验证会话仍可用）与 20ms 取消（经 `echoServer` 的 `hold` 命令阻塞在 handler 上下文，取消关闭会话并由连接池重拨）。
  - 单独的摘流协程每约 100ms 周期执行 `StopAccepting`（40ms 窗口）再 `ResumeAccepting`；`soakDial` 仅对 `nats.ErrNoResponders`、`ErrRefused` 与握手超时（包装 `context.DeadlineExceeded`）重试，其余错误立即失败。
  - 负载开始前记录堆与 goroutine 基线；运行中每隔 `duration/5` 采样一次并记录检查点；结束后取消负载、等待工作协程、关闭连接池与客户端 NATS 连接，再检查 goroutine 数不超过基线 +8、两次 GC 后堆增长不超过 8 MiB，并断言每类操作计数均大于 0。
  - 阈值只用于捕捉随会话/迭代累积的泄漏，不用于衡量内存上限；soak 使用 loopback 进程内 NATS，不替代目标拓扑下带 TLS/多主机的容量与尾延迟验证。
- 发布门禁与文档：`docs/dev-environment.md` 记录默认短 soak、发布前加长 soak 的命令（含 PowerShell 与 WSL）、实测结果与 v0.1.0 发布清单；`README.md` 与 `CHANGELOG.md` 同步示例入口、`TestSoak` 说明与 ADR 范围；ADR 状态范围更新为 `ADR-001 ~ ADR-017`。v0.1.0 的 CHANGELOG 定稿、tag 与发布需在 soak 实测通过后另行确认，不在测试或脚本中自动打 tag。

**后果**：

- 用户可以用 `go run ./examples/echo` 在无外部依赖的情况下看到完整能力；示例与测试真正编译并运行，README 不再只引用测试代码。
- 默认 `go test ./...` 增加约 3 秒（`-race` 下相应变长）；短 soak 的 GC 采样与 3 秒负载使本地全套测试时间增加，但远低于 CI 的 30 分钟测试预算。
- 长 soak 能暴露会话/订阅/定时器/连接池条目的累积泄漏；若未来修改负载或阈值，应重跑非 race 与 `-race` 的长 soak 并记录新结果。泄漏判据以“回到基线”为目标；改变阈值需要新的 ADR 说明理由。
- soak 中发现错误时测试立即取消其余工作协程并报告首个错误，资源清理仍通过 defer 执行；`TestMain` 的 `goleak`、`natstest.CheckClean` 与 `testgate` 继续作为最后兜底。
- 示例的 demo 模式让 `nats-server/v2` 从仅测试依赖变为示例可执行文件也导入的依赖（`go.mod` 中原本已是直接依赖）；只导入库的消费者不受影响，但构建 `./...` 会编译示例与进程内 NATS。

**已否决**：

- 示例直接复用 `internal/testpb`：`internal/` 对外部使用者不可导入，无法作为可复制模板，也不利于把示例当作公开用法。
- 示例只连接外部 NATS、不提供进程内模式：`go run` 需要用户先准备并配置 NATS，入门成本高；现有依赖已包含 `nats-server/v2`，进程内 loopback 模式成本低且测试可完全离线。
- 只写一次性 shell 压力脚本、不纳入 `go test`：脚本容易与 API 漂移且 CI 不会执行；`TestSoak` 复用测试基建、清理设施与资源门禁，既能默认短跑也能加长。
- 把 soak 时长写死为只由 `-short`/构建标签控制：环境变量更直接，默认短跑保证代码路径常被覆盖，`0` 又可按需完全跳过。
- 用绝对值断言堆/goroutine 上限：不同平台和 `-race` 下基线不同；相对负载前基线的增长判据在 Windows、Linux 与 race 模式下都更稳定。

---

## ADR-018 数据路径调优：批量归还 credit、写合并、零拷贝接收与调参扫描

**状态**：采纳（修订 ADR-005 的 credit 归还时机与 ADR-007 的待发布字节刷出细节；不改变线协议版本、默认参数与公开 API）。

**背景**：P2 基准显示 `drpc-nats` 的一元 RPC 约 88 µs（TCP 对照约 32 µs）、流式 8 MiB 约 1.4–2.0 GB/s（TCP 对照 7–12 GB/s），分配次数与字节数明显偏高。目标是在不 fork `nats-server`/`nats.go`、不改变原版 NATS 兼容性、不修改 drpc、不定义新 RPC 线协议的前提下，先用调参扫描与库实现层优化回收性能，量化前后对比，并把结论写入文档：流式与 TCP 的差距尽量从约 5 倍压到 2–3 倍，一元 RPC 保持在 TCP 的 2 倍左右。

前期评估已否决 fork NATS 或改用 NATS 流原语：fork 服务端需同时 fork 客户端并失去 ACL/集群/leaf node 兼容，而且字节经过 NATS 的那一跳无法消除。nats.go v1.56.0 的事实是：`Subscribe` 回调每条消息分配新 `Msg` 并复制载荷（官方允许回调返回后保留 `Msg`/`Data`）；`Publish`/`PublishMsg` 都把负载复制进内部写缓冲，发送端公开 API 没有零拷贝路径。因此库内能回收的是多余的 credit 控制消息、多余的载荷复制、每帧分配与等待机制，而不是 NATS 自身的每条消息成本。

**决策**：

1. **CREDIT 批量归还**（修订 ADR-005）：`accountReadLocked` 仅当 `consumed >= max(window/4, 1)` 时返回 `consumed` 并清零，不再在“未读缓冲清空”时立即归还。正确性不变量为 `发送方 credit + 接收方 consumed + 接收方未读缓冲 = window`；发送方只有在 `credit == 0` 时阻塞，此时 `consumed + 未读缓冲 = window`，只要应用继续读取，最终必然达到阈值并触发一次 `CREDIT`；应用不读则发送方按设计阻塞在背压上。
2. **写合并**：会话维护 `wbuf`，`wbuf[:frameHeaderSize]` 预留 9 字节帧头，`wbuf[frameHeaderSize:]` 累积尚未发布的负载。`Write` 在 `pending > 0 || len(p) >= 1 KiB` 时把字节追加进 `wbuf`，填满协商分片（`chunk_eff`）立即发布为一条 DATA 帧；单独小于 1 KiB 的写入同步发布，保持请求/响应与小帧的零额外延迟。未填满的挂起帧在以下时机刷新：100 µs 定时器到期、本会话 `Read` 即将阻塞前、下一次达到分片大小、本地 `Close`（先发布挂起帧再发 `FIN`）。`flushPending` 用 `sendMu` 与 `Close` 及所有 DATA 发布串行化，序号与 `FIN` 顺序不变。发布使用 `wspare` 双缓冲复用，稳态流式发送每帧零分配。DATA 帧负载是不透明字节流，帧格式与线协议 v1 不变。**语义变化**：`Write` 返回时接受的字节可能仍在挂起缓冲中；异步刷新（定时器/阻塞前 `Read`/`Close`）发现的发布失败会令会话失败，通过 `WithErrorHandler` 与后续 `Read`/`Write` 报告。
3. **零拷贝接收队列**：`rq [][]byte` 按到达顺序直接持有 `nats.go` 为每条投递分配的 `Msg.Data` 切片（该切片在本会话读尽前不会被复用），`Read` 从队首切片直接拷贝到调用方缓冲，读尽即置 `nil` 释放引用；`terminate` 清空队列。接收窗口仍按 `rqBytes` 严格限制未读总量。
4. **等待与握手路径**：阻塞读写改用 `sync.Cond`（`readCond`/`writeCond`），deadline 用 `time.AfterFunc` 唤醒；`established` 改为 `atomic.Bool`，去掉每条入站消息检查握手状态的加锁路径。`touchLocked` 仍记录接收时间并重排空闲定时器。`onDataMsg` 中客户端握手回复的注释修正：nats.go 不复用 `Msg.Data`，但仍复制一份作为握手路径自己的切片以明确所有权。
5. **默认值保持不变**：`DefaultChunkSize=64 KiB`、`DefaultWindow=4 MiB` 继续遵循 ADR-014（`TestDefaults` 不变）。调参扫描表明 128–512 KiB 分片能把流式吞吐从约 2.0 提升到约 2.1–2.5 GB/s、分配从约 925 降到约 250–570 allocs/op，窗口增大到 4 MiB 以上没有可测收益；因此在文档中给出“批量流式可设 `WithChunkSize(256 KiB)`”的建议，但不由库静默改默认值。
6. **可量化、可复现的工具与测试**：
   - `bench_tuning_test.go`：`DRPCNATS_BENCH_SWEEP=1` 门控的 `BenchmarkTuningStream`、`BenchmarkTuningPingPong`、`BenchmarkTuningUnary` 与 `BenchmarkTuningRawNATS`（纯 core NATS 8 MiB 发布/回调接收，作为 NATS 管道上限参照）；普通 `go test -bench .` 只跑原有六个基准。
   - `coalesce_test.go`/`coalesce_internal_test.go`：挂起帧经定时器/`Close`/阻塞前 `Read` 刷出、并发写完整不交错、部分分片写超时行为、多个小写合并进一条 DATA 帧、小于阈值的单写同步发布、CREDIT 按阈值批量归还。
   - `bench_budget_test.go` 收紧为 PingPong 13 allocs/800 B、Stream 1200 allocs/21 MiB、DRPCUnary 32 allocs/3800 B。
   - `docs/protocol.md` §5 更新发送/写合并/批量归还语义；`docs/benchmarks.md` 更新优化前后 A/B、调参扫描与裸 NATS 上限；`docs/dev-environment.md` 更新预算表。

**实测**（2026-12-21；WSL2 Ubuntu，Go 1.27.5 linux/amd64，i7-13700F，`taskset -c 0-3`，进程内 `nats-server/v2 v2.15.4`，`-benchtime=3s -count=3 -benchmem`，中位数，括号为范围）：

| 基准 | 优化前 `4eda1d9` | 优化后 | 相对变化 |
|---|---:|---:|---|
| `BenchmarkTCPPingPong` | 4,523 ns（4,517–4,524） | 4,459 ns（4,427–4,477） | 对照 |
| `BenchmarkPingPong` | 46,143 ns（44,745–47,637）；1,812 B / 24 allocs | 61,865 ns（61,634–62,446）；721 B / 12 allocs | 延迟 +34%；分配 -50%/-60% |
| `BenchmarkTCPStream` | 9,913 MB/s（6,956–11,355） | 11,385 MB/s（11,365–12,619） | 对照（波动大） |
| `BenchmarkStream` | 2,066 MB/s（1,836–2,139）；26.49 MB / 1,935 allocs | 2,006 MB/s（1,974–2,141）；19.69 MB / 925 allocs | 吞吐持平（噪声内）；分配 -52%/-26% |
| `BenchmarkTCPDRPCUnary` | 31,790 ns（30,274–33,811）；1,896 B / 10 allocs | 29,955 ns（29,928–30,084）；1,897 B / 10 allocs | 对照 |
| `BenchmarkDRPCUnary` | 79,062 ns（76,164–83,177）；5,112 B / 47 allocs | 47,383 ns（47,229–47,774）；3,385 B / 30 allocs | 延迟 -40%（TCP 的 2.49 → 1.58 倍）；分配 -36%/-34% |

调参扫描（`-benchtime=2s -count=2`，Stream，8 MiB 单向）：

- `window=4 MiB` 时 chunk 16/32/64/128/256/512 KiB/1 MiB 的吞吐分别约 2.49/2.18/1.88/2.12/2.35/2.41/2.09 GB/s，分配分别约 2,404/1,392/923/566/364/245/210 allocs/op；16 KiB 的吞吐峰值伴随 2.4 倍分配，复测波动大，不作为推荐。256 KiB 分片的 window 8/16/32 MiB 与 4 MiB 吞吐相近（约 2.1–2.4 GB/s），窗口增大无收益。
- PingPong 与 Unary 在扫描范围内基本不变：PingPong 约 59–62 µs、721 B/12 allocs；Unary 约 46–48 µs、3,383 B/30 allocs。
- `BenchmarkTuningRawNATS`（纯 core NATS，8 MiB）：64 KiB 消息 1,280–1,866 MB/s（约 18.5 MB/910 allocs）、256 KiB 2,024–2,196 MB/s、1 MiB 1,854–1,902 MB/s。**即 NATS 管道自身的天花板就是约 1.3–2.2 GB/s**，而 `drpc-nats` 默认配置已达约 2.0–2.1 GB/s、256 KiB 约 2.3–2.4 GB/s，分配（925 allocs/op）与裸 NATS 的 911 allocs/op 相当。
- 额外实验（临时测试，未入库）：把发送端 `*nats.Conn` 的 `nats.WriteBufferSize` 从默认 32 KiB 调大，64 KiB 分片下 32 KiB/256 KiB/1 MiB/4 MiB 分别约 2.07/1.98/2.22/2.43 GB/s（3 次中位）；256 KiB 分片下各档约 2.3–2.4 GB/s。属于调用方可选的 NATS 连接调优，已记入 `docs/benchmarks.md`。

**后果**：

- **一元 RPC 达标**：由约 79 µs 降到约 47 µs，分配 47 → 30 次，与 loopback TCP 的差距由约 2.5 倍降到约 1.6 倍，满足“一元保持在 2 倍左右”的目标。
- **流式差距无法压到 TCP 的 2–3 倍**：同机裸 NATS 的回调发布/订阅只有约 1.3–2.2 GB/s，而 loopback TCP 为 7–12.6 GB/s（自身波动 ±30%）；`drpc-nats` 的会话层已经贴住 NATS 管道上限，差距主体是 NATS server 解析/路由与 `nats.go` 的每消息分配拷贝，不 fork NATS 无法消除。优化实际把流式分配减半（1,935 → 925 allocs/op、26.5 → 19.7 MB/op），吞吐在默认 64 KiB 分片下与优化前持平；采用 `WithChunkSize(256 KiB)` 可到约 2.3–2.4 GB/s（相对默认约 +15%），但仍约为 TCP 的 4–5 倍。需要更高吞吐应按多会话/多连接并行扩展。
- **PingPong 权衡**：批量归还 credit 使 8 字节回显由约 46 µs 退化到约 62 µs，分配减半（24 → 12 allocs、1.8 KB → 0.7 KB）。A/B 实验表明“读空即归还”能让 PingPong 回到约 45–62 µs 区间（client-only 约 49 µs、both 约 44–47 µs），但会让一元 RPC 从约 47 µs 升到约 68–70 µs（server 侧每条小 RPC 多一条独立 NATS 控制消息）、流式分配大增；PingPong 非本次目标且其绝对延迟仍由 NATS 往返主导，故保留批量归还。
- **语义边界**：使用 `Write` 的代码必须接受“返回时字节可能尚在挂起缓冲”的语义；通过 `net.Conn`/drpc 使用时字节流不变。`Close` 保证挂起字节先于 `FIN` 发布；异步发布失败通过 `WithErrorHandler` 与后续调用报告，正常关闭不触发错误回调。
- **内存行为**：接收队列在读完前持有每条 NATS 消息的负载切片，未读总量仍由窗口严格限制，读尽后立即释放；`terminate` 清空队列与双缓冲，避免会话对象保留大块 NATS 消息内存。
- **测试覆盖**：新增写合并/刷出/并发/批量 credit 用例；既有 `TestSmallReadsGrantCredit`、`TestWindowViolation`、`TestWriteDeadline`、`TestConcurrentFullDuplex`、`TestDocumentationConsistency` 在批量 CREDIT 下继续通过（`TestSmallReadsGrantCredit` 断言小窗口下以窗口读数仍能触发归还）。

**已否决**：

- 读空缓冲即归还 credit（原 ADR-005 行为）：PingPong 快约 15 µs，但每次小 RPC 多 2 条 NATS 控制消息使 Unary 慢约 22 µs、流式分配增加且吞吐不升；以非目标指标换取 Unary 回归不划算。
- fork `nats-server`/`nats.go` 或绕过公开 API 复用 NATS 内部缓冲：破坏原版兼容、维护成本高，且最多省掉每条消息的拷贝，无法省掉 NATS server 解析/路由一跳；不采纳。
- 用 NATS header 携带帧头或 `PublishMsg` 试图零拷贝：DATA 帧保持纯 PUB（无 NATS header）是协议约束，且 `PublishMsg` 与 `Publish` 同样复制负载，不能消除发送端复制。
- 把默认分片改成 256 KiB 或更大窗口：默认值对齐 drpc `drpcwire`（ADR-014）；扫描收益有限且增加帧粒度对大包的等待/重排成本，按需通过选项启用即可。
- 在 `Write` 中固定等满一个分片才发布：会让小帧等待 100 µs 或更久，破坏一元 RPC 延迟；改为“小写入同步发布、大写入/已有挂起时合并”的双路径。

---

## ADR-019 非功能需求对齐 connectnats-go：安全、性能、GC 与鲁棒性

**状态**：采纳（补充 ADR-010 的数值上限与入站 `REFUSE` 长度校验，扩充 ADR-013 的测试、fuzz 与 CI/nightly 门禁；不改变线协议版本、默认参数与公开 API 语义）。

**背景**：功能与数据路径优化（ADR-018）完成后，对照同作者的 `connectnats-go`（1.0.3 / 1.1.0）复核安全、性能、GC、鲁棒性四类非功能需求。逐项对照后确认：数据路径预算、默认值、分配闸门与 soak 已具备；缺口集中在错误回调的 panic 隔离、入站 `REFUSE` 长度上限、超时选项的数值上限、发布失败的可观测性、安全策略文档与 nightly/供应链门禁。

**决策**：

1. **安全**
   - 新增根 `SECURITY.md`：支持范围、私密报告渠道（GitHub Security Advisories 与 `[drpc-nats security]` 邮件前缀）、3 个工作日确认、已知边界与供应链说明；纳入 `TestDocumentationConsistency` 的链接与 ADR 引用检查。
   - `WithErrorHandler` 回调 panic 隔离：`reportError` 在回调边界 `defer recover()` 并递增内部计数 `errorHandlerPanics`（仅测试可读），`listener.report` 与 `session.report` 共用；只保护用户回调，库自身的 panic 不被吞掉。
   - `parseRefuse` 拒绝长度超过 `maxRefuseBytes`（259）的入站 `REFUSE`，返回 `ErrProtocol`，避免对端用超长 reason 放大错误字符串与解析成本。
   - `REFUSE` 发布失败与 `Close` 时 `FIN` 发布失败不再静默忽略：经 `WithErrorHandler` 以 `publishError` 报告；`Close` 仍返回 `nil`（对端可能已消失）。
   - 数值选项上限：握手超时、心跳、空闲超时不得超过 `maxTimeout`（`MaxInt64` 纳秒取整到毫秒，约 292 年），在 `Listen`/`Dial` 入口拒绝，避免与 `time.Now()` 相加时溢出。
   - 会话 ID 抽为 `newSessionID()`：`crypto/rand.Read` 失败时 `Dial` 返回错误且不发布任何 NATS 消息。与 `connectnats-go` 对路由标识“随机源失败直接 panic”的策略不同：这里已有 error 返回路径，且 `crypto/rand.Read` 文档上不失败，保留 error 更符合 Go 习惯，并写入 `SECURITY.md`。
   - 既有的入站上限保持不变：窗口 ≤ 1 GiB、分片 ≤ 16 MiB、credit 累计 ≤ 1 GiB、序号溢出检查、`OPEN` 的 reply subject 必须等于派生的 `s2c`。`connectnats-go` 的“micro 回复拒绝 `$SYS` 等系统命名空间”在本项目不适用：drpc-nats 从不向调用方提供的 reply subject 发布，只向由 `sid` 派生的 subject 发布。
2. **性能与 GC**
   - 默认值（64 KiB / 4 MiB）与分配预算（PingPong 13/800 B、Stream 1200/21 MiB、DRPCUnary 32/3800 B）保持 ADR-018 的结论；`TestBenchmarkBudgets` 继续只断言 allocs 与 bytes、在 `-race` 下跳过，ns/op 只记录。
   - `terminate` 释放 `rq`、`wbuf`、`wspare`，由新增的 `TestTerminateReleasesBuffers` 固定。
   - 不池化帧/编解码缓冲：单帧上限 16 MiB，跨会话池化会引入保留与泄漏面；每会话 `wspare` 双缓冲已在稳态做到零分配（与 `connectnats-go` 的“编解码缓冲不池化”结论一致）。
   - 发送端 `nats.WriteBufferSize` 调优（4 MiB 时默认分片流式约 2.07 → 2.43 GB/s）仍只作为部署侧可选调优记录在 [`benchmarks.md`](benchmarks.md)，不改变库默认。
3. **鲁棒性**
   - 扩展 `TestOptionValidation`：负值、上限边界（chunk 64 MiB、window 2^30+1、超时 `MaxInt64`）、心跳/空闲组合，确认非法选项在产生任何 NATS 流量前被拒绝。
   - fuzz：`FuzzParseHandshakeReply` 增加 257 字节 `REFUSE` 种子，并断言被接受的 `REFUSE` 长度不超过 `maxRefuseBytes`。
   - 新增 `security_internal_test.go`：`TestSessionIDRandom`（形状与唯一性）、`TestErrorHandlerPanicContainedOnOpen`/`OnSession`（回调 panic 被隔离后调度器与会话仍正常）、`TestRefusePublishFailureReported`、`TestCloseFINPublishFailureReported`、`TestTerminateReleasesBuffers`。
   - 供应链与定时门禁：新增 `.github/dependabot.yml`（GitHub Actions 与 Go 模块每周更新）；新增 `.github/workflows/nightly.yml`（schedule、`workflow_dispatch` 与 `nightly.yml` 变更触发；校验 soak 时长 `0 < d ≤ 75m`，以 `-race` 运行 `TestSoak`，结束后 `pgrep -x nats-server` 检查泄漏）。本仓库测试全部在进程内启动 `nats-server`，没有外部 cluster/WAN 用例，因此 nightly 不设 cluster/WAN job，并在工作流注释中写明。

**后果**：

- 错误的错误回调不会击穿 NATS 调度 goroutine；恶意或错误的对端无法用超长 `REFUSE` 或超大超时选项放大资源。
- 库仍不引入日志依赖、不导出 metrics API；panic 计数仅内部测试可见，日志记录、脱敏与限流仍是部署侧职责。
- nightly 默认运行 10 分钟 `-race` soak，手动触发可到 75 分钟；更长的 soak 在长驻机器上手动执行。发布前仍需按 [`dev-environment.md`](dev-environment.md) §5.2 重跑长 soak 并更新实测表。
- `SECURITY.md` 与 `docs/protocol.md` §9、`docs/deployment.md` 的已知边界保持一致，由文档一致性测试兜底链接与 ADR 引用。

**已否决**：

- 回调 panic 时让进程崩溃或把 panic 重新抛到 NATS goroutine：与回调边界隔离的目标相反。
- 引入日志库或导出 metrics 计数器：违背当前零日志依赖的设计；需要时由部署侧在回调里自行计数与限流。
- `sid` 随机源失败时 panic：`Dial` 已有 error 返回路径，panic 只会让可返回的错误变成进程崩溃。
- 在 nightly 里照搬三节点 docker cluster 与 WAN 延迟代理 job：本仓库没有对应测试，空跑只会制造虚假覆盖；等有跨节点用例再补。
- 池化帧/编解码缓冲：单帧最大 16 MiB，池化带来的保留与复杂度超过其收益。

---

## ADR-020 异常终止下的资源回收：双订阅与连接状态监听、listener 自动关闭、重连即失败

**状态**：采纳（补充 ADR-007 的会话 watcher 范围与 ADR-015 的 listener 生命周期；不改变线协议版本、公开 API 与默认参数）。

**背景**：功能与安全门禁完成后，排查客户端、服务端与 `nats-server` 异常（含进程崩溃/被 `kill`、NATS 断线重连/关闭/排空、订阅意外关闭/慢消费者）下的资源泄露。逐项核对 `nats.go` v1.56.0 源码后确认：

- 会话 `watch` 只监听 dataSub 的 `SubscriptionClosed`/`SubscriptionSlowConsumer` 与连接 `CLOSED`，未监听 ctrlSub 与 `DISCONNECTED`/`RECONNECTING`。控制订阅丢失会静默停滞；NATS 短暂断线重连时丢失的 DATA/FIN/CREDIT 无法补齐，但两端心跳/PONG 仍会刷新空闲定时器，形成“连接活着但流停滞”的僵尸会话。
- `nc.close` 不向订阅监听者发送 `SubscriptionClosed`，只有连接 watcher 才能覆盖 `nc.Close()`；`nc.Drain()` 则先排空订阅再关闭连接。
- listener 不监听 open 订阅或连接关闭：`nc.Close()`/`Drain()` 之后 `Accept` 永远阻塞，`StopAccepting`/`ResumeAccepting` 语义失真。
- 对端进程被 `kill` 时，崩溃进程自身的资源由 OS 回收；存活端依赖默认心跳/空闲超时或 NATS 连接状态回收。关闭存活检测、未 `Accept` 的握手会话等场景存在残余边界，需要文档明确。

**决策**：

1. **会话 watcher 覆盖双订阅与连接失联**：`watch()` 同时注册 dataSub、ctrlSub 的 `StatusChanged(SubscriptionClosed, SubscriptionSlowConsumer)` 与 `nc.StatusChanged(DISCONNECTED, RECONNECTING, CLOSED)`；任一订阅关闭→`ErrClosed`、慢消费者→`ErrSlowConsumer`；任一断连/重连/关闭状态→`ErrClosed`（nats.go 不向订阅监听者通知连接关闭，必须单独监听连接）。watcher 退出时用 `RemoveStatusListener` 注销连接监听。失败不发送 FIN，对端由自身空闲超时或 NATS 连接状态发现。
2. **listener watcher 与自动关闭**：`openSubscription` 保存 open 订阅及 watcher 的 `stop`/`done` 信号。`watchOpen` 在 open 订阅意外 `SubscriptionClosed` 或 `SubscriptionSlowConsumer` 时关闭 listener；`watchConn` 在借用连接 `DISCONNECTED`/`CLOSED`（含 `Drain`）时关闭 listener。关闭逻辑统一为 `beginShutdown`：只有一个调用者能置 `closed` 并执行收尾，其他调用者（包括 `Close`）等待 `shutdownDone`；`Accept` 被唤醒返回 `net.ErrClosed`，open 订阅被取消，`StopAccepting`/`ResumeAccepting` 返回 `ErrClosed`。连接已死或排空时以 `ErrClosed` 失败已有会话（不再向死连接发布 `FIN`）；仅 open 订阅慢消费者而连接健康时优雅 `Close` 会话（发送 `FIN`）。`StopAccepting` 在 `Unsubscribe` 前先关闭 `o.stop` 并等待 watcher 退出，因此主动退订产生的 `SubscriptionClosed` 不会误触发自动关闭。
3. **重连语义**：`RECONNECTING` 不关闭 listener（open 订阅无在途状态，`nats.go` 重连后自动重发，新 `Dial` 可继续）；但已有会话必须在 `RECONNECTING` 时立即失败并取消订阅，不保留、不续传，避免僵尸会话，也停止心跳/发布在断线期间继续累积。
4. **Dial 握手竞态**：flush reply 订阅后若 watcher 已把会话失败（例如连接在握手期间断线），不再发布 `OPEN`，直接 `terminate` 并返回该失败。
5. **验证与文档**：新增 `TestClientProcessCrashReapsServerSession`（真实子进程 `Kill()` 后验证空闲超时回收会话、释放 `WithMaxSessions` 名额、订阅数回到仅 open=1）、`TestVanishedServerReapedByClientIdleTimeout`、`TestNATSDisconnectFailsSessionsAndClosesListener`、`TestListenerSurvivesNATSReconnectAfterServerRestart`（同端口重启 NATS server，旧会话失败，listener 与重连后的新会话可用）、`TestNATSDrainFailsSessionsAndClosesListener`，以及白盒 `TestControlSubscriptionCloseFailsSession`、`TestOpenSubscriptionCloseShutsDownListener`。文档新增 `docs/deployment.md` §8.1（异常终止标准用法与残余边界），更新 `docs/protocol.md` §6/§7/§9、`README.md`、`SECURITY.md`、`CHANGELOG.md`；ADR 状态范围更新为 `ADR-001 ~ ADR-020`。

**后果**：

- NATS 瞬间抖动（触发 `RECONNECTING`）也会使该连接上全部 drpc 会话失败并触发 `ErrClosed` 回调；这是 core NATS at-most-once 下避免僵尸会话的必然代价，上层通过重试与 `drpcpool` 重建。
- listener 的生命周期现在与借用 NATS 连接、open 订阅绑定：连接永久关闭后 `Accept` 不再永久阻塞；supervisor 重建连接与 listener 即可恢复。无限重连（`MaxReconnects=-1`）期间 listener 保持打开等待重连，需要上界时由部署侧设置有界重连或主动关闭。
- 残余边界（存活检测关闭、收到 FIN 后不本地关闭、握手被放弃且服务端未 `Accept`、无限重连等待）写入部署文档 §8.1 与 `SECURITY.md`；进程被强杀无法执行本进程清理，只能依赖 OS 回收与对端检测。

**已否决**：

- 在 `RECONNECTING` 后保留会话并续传：core NATS 不重传，断线期间丢失的帧无法补齐；补序号/重传协议会改变线协议且超出非目标。
- 把 `DRAINING_SUBS`/`DRAINING_PUBS` 也映射为会话立即失败：`Drain` 的语义是排空在途消息，现有订阅关闭/连接关闭事件已足以在排空结束时收尾。
- 握手超时/取消时由客户端向服务端补发 `FIN` 以立即回收未 `Accept` 的服务端会话：服务端收到 `FIN` 会停止空闲/心跳定时器，未被 `Accept` 的会话反而会永久滞留，且客户端未收到 `ACCEPT` 时无法确认服务端是否已建立会话。
- 在 `nc.Close()` 的 listener 关闭路径仍逐个 `Close` 会话发送 `FIN`：连接已死，发布必然失败并经 `WithErrorHandler` 产生噪音；直接以 `ErrClosed` 失败会话。
- 订阅关闭事件由 `Unsubscribe` 回调触发时自动重连或重建 listener：`StopAccepting` 的主动退订不应触发；意外关闭由部署侧重建连接与 listener，库不隐式重建。

---

## ADR-021 故障注入测试：精确注入慢消费者、握手放弃、协议违规、连接丢失与 leaf 链路断开，并断言资源回收

**状态**：采纳（仅新增测试与文档，不改变生产代码、线协议、公开 API 或默认参数；不引入生产故障注入开关）。

**背景**：ADR-020 修复了异常终止下的资源回收，但原有测试分散在 `protocol_test.go`、`lifecycle_test.go`、`lifecycle_internal_test.go`、`security_internal_test.go`、`leaf_test.go` 与 `e2e_test.go`，且多数只断言终态错误，未在每个故障后统一核对会话状态、订阅数、缓冲、listener 名额与共享 NATS 连接的可用性。需要一组专门的故障注入测试，以脚本化对端或精确的订阅/连接状态制造故障，验证资源确实被回收，而不是依赖不确定的洪泛丢帧。生产代码不增加故障注入开关或测试后门。

**决策**：

1. **白盒精确注入（`fault_internal_test.go`）**：
   - `TestSlowConsumerSessionSubscription`（data/control 两个子用例）：对会话订阅 `SetPendingLimits(1, 1<<20)` 并短暂持有会话锁让首个回调停滞，再发布第二条消息触发 `nats.go` 的 `SubscriptionSlowConsumer`。断言会话以 `ErrSlowConsumer` 失败并仅上报一次，`Read` 返回同一错误，订阅、定时器、收发缓冲与接收队列全部释放，服务端 `NumSubscriptions()` 回落到仅 open=1，listener 名额释放且同一 listener 可接受新会话并完成往返。
   - `TestSlowConsumerOpenSubscriptionShutsDownListener`：对 listener 的 open 订阅注入慢消费者（持有 listener 锁后发送两个合法 `OPEN`）。断言 listener 自动关闭、`Accept` 返回 `net.ErrClosed`、`StopAccepting`/`ResumeAccepting` 返回 `ErrClosed`、已有会话被优雅 `Close` 使客户端读到 `io.EOF`（`FIN`），且 open 与会话订阅全部释放。
   - `TestProtocolViolationReleasesSessionResources`：在服务端会话已排队未读数据后注入序号缺口，断言 `ErrProtocol` 仅上报一次、接收队列/缓冲/订阅/定时器释放、listener 名额回收，新会话可用。
   - `TestClientProtocolViolationReleasesSubscriptions`：向客户端会话注入非法控制帧，断言客户端以 `ErrProtocol` 失败并释放两个回复订阅与缓冲，共享 `*nats.Conn` 仍可建立新会话。
2. **黑盒故障场景（`fault_test.go`）**：
   - `TestAbandonedHandshakeSessionReapedByServerIdleTimeout`：伪造合法 `OPEN` 后消失且不 `Accept`，断言服务端会话按空闲超时回收、上报 `ErrIdleTimeout`、订阅数回落到 1、从 `acceptQ` 移除（`Accept` 不会返回死会话）、`WithMaxSessions(1)` 名额释放且新会话可用。
   - `TestDialHandshakeFailureReleasesClientSubscriptions`：脚本化对端吞掉 `OPEN`，覆盖握手超时与调用方 context 到期；断言客户端回复订阅清零，迟到的 `ACCEPT` 无订阅者接收且不会复活资源。
   - `TestDRPCServerNATSConnectionLossMidRPC`：drpc 一元 handler 阻塞期间关闭服务端 NATS 连接，断言 handler context 被取消、调用方通过空闲超时及时失败而非永久挂起、listener 自动关闭且 `drpcserver.Serve` 返回、客户端回复订阅释放。
   - `TestDRPCPoolRedialsAfterCanceledCall`：通过 `drpcpool` 发起会被取消的一元调用，断言 drpc 拆除旧会话后连接池重新拨号（拨号计数为 2）并完成下一次调用；`pool.Close()` 后两端订阅回落（服务端仅剩 open=1，客户端为 0）。
   - `TestLeafLinkLossReapsSessionsAndClosesListener`：关闭 leaf `nats-server` 切断 hub+leaf 链路，断言 leaf 侧 listener 自动关闭、会话以 `ErrClosed` 失败，hub 侧客户端无 `FIN` 时按空闲超时以 `ErrIdleTimeout` 回收并释放订阅，且摘流后的 `Dial` 得到 `nats.ErrNoResponders`。
3. **通用断言**：每个用例都核对终态错误类型、`WithErrorHandler` 上报（相关路径）、`nats.Conn.NumSubscriptions()` 回落、`WithMaxSessions` 名额释放或 listener 关闭语义；`TestMain` 的 `goleak`、`natstest.CheckClean` 与 `internal/testgate` 继续在包级兜底 goroutine、进程内 NATS server、堆与描述符泄露。测试使用进程内 `nats-server` 与 20ms/120ms 的心跳/空闲超时加速默认 20s/60s 机制，不依赖外部环境。
4. **文档同步**：更新 `docs/deployment.md` §8.1 回归覆盖与 §9 测试覆盖说明、`README.md` 测试与门禁、`CHANGELOG.md` `[Unreleased]`；ADR 状态范围更新为 `ADR-001 ~ ADR-021`。

**后果**：

- 资源回收从“单个异常路径有测试”提升为“每类故障后统一核对订阅、缓冲、名额与连接可用性”，后续改动若遗漏清理会被专门用例捕获。
- 白盒慢消费者用例依赖 `nats.go` 的 `SetPendingLimits` 与 `Dropped` 行为，升级 `nats.go` 时若该行为变化需要同步调整；慢消费者是真实 `nats.go` 事件，不是伪造状态。
- 故障注入测试仍在进程内 NATS 上运行，不覆盖真实跨主机网络、TLS/mTLS、多跳 leaf 或长时间稳定性；这些仍由部署前验证与长 soak 承担。
- 不增加生产代码分支或故障注入开关，发布产物不携带测试逻辑。

**已否决**：

- 在 `session`/`listener` 中加入可导出的故障注入钩子或构建标签开关：污染公开 API 与生产代码路径，且测试应验证真实 `nats.go` 与 NATS 行为。
- 用大量消息洪泛触发慢消费者或丢帧：结果取决于调度与缓冲大小，不稳定且无法精确断言终态。
- 只用错误断言、不检查订阅与缓冲释放：无法证明异常路径真正回收资源，ADR-020 的修复缺少回归保护。
