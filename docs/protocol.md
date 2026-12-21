# drpc-nats 线协议规范（v1）

本文档是 drpc-nats 在 NATS 上传输字节流的规范。实现见 `frame.go`、`session.go`、`listener.go`、`dial.go`。协议版本号为 `1`；不兼容的线格式变更必须提升版本号并在 [decisions.md](decisions.md) 记录新的 ADR。

drpc 自身（`drpcwire` 的帧、流、调用多路复用）完全运行在本协议提供的字节流之上，本文不重复描述。

## 1. 术语

- **会话（session）**：`Dial` 与 `Listen` 之间建立的一条双向、有序、带流控的字节流，对应一个 `net.Conn`。drpc 的一个连接恰好使用一个会话。
- **客户端 / 服务端**：发起 `OPEN` 的一方为客户端；在 open subject 上监听并接受会话的一方为服务端。
- **帧**：一条 NATS 消息负载中的全部字节。一条 NATS 消息恰好携带一帧；帧不会跨消息拆分，也不会有多条帧共用一条消息。
- **方向**：每个方向独立编号、独立流控：`c2s`（客户端发送）与 `s2c`（服务端发送）。
- **MUST / MUST NOT / SHOULD**：按 RFC 2119 理解。

## 2. Subject 布局与命名

```text
open      = <prefix>.<service>
c2s       = <prefix>.<service>.c2s.<sid>
s2c       = <prefix>.<service>.s2c.<sid>
ctrl.c2s  = <prefix>.<service>.ctrl.c2s.<sid>
ctrl.s2c  = <prefix>.<service>.ctrl.s2c.<sid>
```

- `<prefix>` 默认 `drpc`，为一个或多个以 `.` 分隔的 token；每个 token 非空且只含 ASCII 字母、数字、`_`、`-`。不允许通配符、空白、`/`，不允许空 token。
- `<service>` 是单段 subject token，字符集同上。它使 `<prefix>.<service>` 恰好是三个（或更多）NATS token，且不会与 `c2s`/`s2c`/`ctrl` 等会话子 subject 冲突。
- `<sid>` 是 16 字节会话标识的 32 位小写十六进制编码（`[0-9a-f]{32}`）。客户端 MUST 用密码学随机源生成 `sid`（实现使用 `crypto/rand`），并在发布 `OPEN` 前完成订阅等所有操作。
- 监听方在 open subject 上以 NATS **queue group** 订阅。队列组名默认等于 `<service>`，可用 `WithQueueGroup` 覆盖；同服务同组的多个 listener 分摊 `OPEN`，同一条 `OPEN` 只会投递给其中一个。
- 所有会话 subject 都不含 NATS 通配符。客户端订阅自己的 `s2c` 与 `ctrl.s2c`，服务端订阅该会话的 `c2s` 与 `ctrl.c2s`。

## 3. 握手

### 3.1 流程

1. 客户端（在同一个 `*nats.Conn` 上）订阅 `s2c` 与 `ctrl.s2c`，然后 `Flush`，确保两个订阅在 NATS 服务器上生效。
2. 客户端向 `open` 发布一条带 reply subject 的请求：payload 为 `OPEN` 帧，reply subject 为 `s2c`（`PublishRequest(open, s2c, OPEN)`）。
3. listener 收到 `OPEN` 后依次校验（见 3.4）。通过后：
   - 订阅 `c2s` 与 `ctrl.c2s`（在同一条 NATS 连接上，这两个 `SUB` 先于后续 `PUB` 到达服务器，因此客户端读到 `ACCEPT` 时服务端的两条订阅已经生效）；
   - 在 `s2c` 上发布 `ACCEPT`；
   - 在 `ctrl.s2c` 上发布一条 `CREDIT`，金额为服务端的接收窗口，作为客户端发送方向的初始 credit；
   - 把会话排入 accept 队列，等待 `Accept` 取走。
4. 客户端收到 `ACCEPT` 后，协商出最终分片大小，会话进入已建立状态；随后在 `ctrl.c2s` 上发布一条 `CREDIT`，金额为客户端的接收窗口，作为服务端发送方向的初始 credit。
5. 服务端在发布 `ACCEPT` 之前即视为已建立（它已经订阅了入站 subject）。

双方发送方向的 credit 初始都为 0，只有收到对端 `CREDIT` 后才可能发送数据。因此握手结束时两条方向各有一条初始 `CREDIT`，顺序无关紧要。

### 3.2 OPEN（客户端 → open subject）

固定 29 字节：

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 4 | magic | ASCII `DRPN` |
| 4 | 1 | version | `0x01` |
| 5 | 16 | sid | 会话标识的原始 16 字节 |
| 21 | 4 | chunk | 客户端提议的最大分片负载，大端 `uint32`，范围 `[1, 16777216]`（16 MiB） |
| 25 | 4 | window | 客户端接收窗口，大端 `uint32`，范围 `[1, 1073741824]`（1 GiB） |

客户端提议的 `chunk` MUST 不超过 `NATS MaxPayload - 9`（见第 4 节帧头长度）。长度不是 29、magic 或版本错误、`chunk`/`window` 越界的 `OPEN` 均被丢弃，并通过 `WithErrorHandler` 报告 `ErrProtocol`。

### 3.3 ACCEPT / REFUSE（服务端 → s2c）

`ACCEPT` 固定 6 字节：

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 1 | type | `0x03` |
| 1 | 1 | version | `0x01` |
| 2 | 4 | chunk | 服务端接受的最大分片负载，大端 `uint32`，范围 `[1, 16777216]` |

最终协商分片大小 `chunk_eff` 取双方各自约束的最小值：

```text
chunk_eff = min(client OPEN.chunk, server 配置的 chunk 上限, client 收到 ACCEPT 时的自身提议)
```

服务端在 `ACCEPT` 中给出 `min(服务端配置 chunk 上限, OPEN.chunk)`；客户端若收到比自身提议更大的值，MUST 收敛到自身提议。有效分片大小在会话期间不变。任何一方发送的 DATA 负载 MUST NOT 超过 `chunk_eff`。

`REFUSE` 长度可变，最少 3 字节、最多 259 字节（3 + 256）：

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 1 | type | `0x04` |
| 1 | 1 | version | `0x01` |
| 2 | 1 | code | 拒绝码 |
| 3 | 0..256 | reason | UTF-8 原因文本，超长截断到 256 字节 |

拒绝码：

| code | 名称 | 含义 |
|---|---|---|
| 1 | `closed` | listener 已关闭 |
| 2 | `busy` | 会话数达到上限（原因 `too many sessions`）、accept backlog 已满（原因 `accept backlog is full`），或 listener 正在摘流（原因 `listener is not accepting sessions`） |
| 3 | `bad request` | 请求本身有问题（保留；listener 当前不发送） |
| 4 | `internal` | 服务端内部错误（如订阅失败） |

未知拒绝码按 `unknown(<n>)` 展示，不影响按 `ErrRefused` 识别。收到 `REFUSE` 后客户端 MUST 释放本次握手创建的全部订阅并返回包装 `ErrRefused` 的错误。

### 3.4 服务端校验与防反射

listener 对每条投递到 open subject 的消息按顺序检查：

1. 必须有非空 reply subject，否则丢弃并报告 `ErrProtocol`。
2. payload 必须能按 3.2 解析为合法 `OPEN`，否则丢弃并报告 `ErrProtocol`。
3. reply subject MUST 等于由 `prefix`、`service` 与该 `OPEN` 中的 `sid` 计算出的 `s2c`。不相等时**丢弃且不向任何 subject 发布回复**，并报告 `ErrProtocol`。这保证伪造 `OPEN` 无法诱使 listener 向任意 subject 发消息。
4. 通过上述校验后才检查 listener 状态：已关闭回 `REFUSE closed`；正在摘流（`StopAccepting` 已生效但 `OPEN` 在此前已投递）回 `REFUSE busy`（`listener is not accepting sessions`）；活动会话数达到 `maxSessions` 回 `REFUSE busy`（`too many sessions`）；accept 队列长度达到 `acceptBacklog` 回 `REFUSE busy`（`accept backlog is full`）。被拒绝的请求不创建会话、不占用会话名额。
5. 创建会话并订阅其 `c2s` 与 `ctrl.c2s`；订阅失败时向 `s2c` 回 `REFUSE internal` 并释放已分配的资源。

### 3.5 客户端等待与超时

- 客户端等待 `ACCEPT`/`REFUSE` 的时间同时受调用方 `ctx` 与 `handshakeTimeout` 约束，先到者生效：`ctx` 先结束返回 `ctx.Err()`；握手超时返回包装 `context.DeadlineExceeded` 的错误。
- NATS 服务器在 open subject 上没有任何订阅者时，会向 reply subject 返回带 `Status: 503` 头、空负载的“no responders”状态消息。客户端把它识别为无人监听（负载为 `nil`）并返回包装 `nats.ErrNoResponders` 的错误，而不是协议错误。空负载但**不带** Status 头的回复仍是协议错误（`empty handshake reply`）。
- 握手期间到达 `s2c` 的回复帧只允许是 `ACCEPT` 或 `REFUSE`。其他类型、截断、版本错误、越界或超长（`REFUSE` 超过 259 字节）的回复都是协议错误并终止本次握手。
- 握手失败或超时的客户端 MUST 释放已建立的订阅并取消定时器，不留下后台 goroutine。

## 4. 数据帧（c2s / s2c）

会话建立后，`c2s` 上只承载客户端发出的数据帧，`s2c` 上只承载服务端发出的数据帧（`ACCEPT`/`REFUSE` 之后不会再出现握手帧）。每个方向有独立的序号空间：第一条数据帧序号为 0，此后每条帧递增 1；**`FIN` 也占用一个序号**。

帧头固定 9 字节，随后是负载：

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 1 | type | `0x01` DATA，`0x02` FIN |
| 1 | 8 | seq | 大端 `uint64`，从 0 开始逐帧加 1 |
| 9 | n | payload | DATA：`1 <= n <= chunk_eff`；FIN：`n == 0` |

- DATA 帧负载 MUST 非空（空负载是协议错误）。FIN 帧 MUST 不带负载。
- DATA 帧的负载是字节流的一段，帧边界与上层 `Write` 调用边界无关：发送方可以把多次 `Write` 的字节合并进同一帧，也可以把一次 `Write` 拆到多帧；接收方按字节流顺序还原，不依赖帧与调用的对应关系。
- 发送方每发出一个 DATA 帧，消耗等于负载字节数的 credit（见第 5 节）。FIN 不消耗 credit，也不等待 credit。
- FIN 之后发送方 MUST NOT 再发送任何数据帧。
- 发送方 MUST 按序号递增顺序发布帧，并依赖同一条 NATS 连接上同一 subject 的发布顺序由 NATS 保持。
- 接收方对每条数据帧的校验顺序：
  1. 帧至少 9 字节，类型只能是 DATA 或 FIN，负载约束满足（否则 `ErrProtocol`）。
  2. 会话已终止、本地已关闭或已有失败时忽略该帧。
  3. 已收到过对端 FIN：任何后续帧（包括第二个 FIN）都是协议错误（`frame type ... received after FIN`）。
  4. `seq` 必须等于期望值（初始 0）。不相等——缺口、重复或乱序——立即以 `ErrProtocol`（`sequence mismatch`）失败。
  5. 序号匹配后 `seq` 加 1，并刷新该会话的最近接收时间（空闲定时器）。
  6. 若为 FIN：记录对端已关闭，停止心跳与空闲定时器，保留已缓冲数据；不再有后续帧。FIN 本身不检查窗口。
  7. 若为 DATA：若 `未读缓冲字节数 + len(payload) > 本端接收窗口`，以 `ErrProtocol`（`peer exceeded receive window`）失败；否则追加到接收缓冲并唤醒阻塞的 `Read`。

core NATS 不重传，因此出现序号缺口时流已不可信，接收方 MUST 让整条会话失败，而不是等待补发或跳过。

## 5. 流控

流控以字节为单位，每个方向独立。设发送方针对某方向维护 `credit`，接收方宣告的接收窗口为 `W`（`WithWindow`，握手时由各自的 `OPEN.window` / 初始 `CREDIT` 告知对端）。

### 5.1 CREDIT 帧（ctrl.c2s / ctrl.s2c）

固定 9 字节：type `0x10`（1 字节）+ amount（大端 `uint64`，8 字节），`amount` 范围 `[1, 1073741824]`。

- 发送方的 `credit` 初值为 0。
- 收到 `CREDIT(amount)`：若 `credit + amount > 1073741824`（1 GiB），以 `ErrProtocol`（`credit overflow`）失败；否则 `credit += amount`，唤醒阻塞的 `Write`，并刷新最近接收时间。
- `amount == 0`、超过 1 GiB、长度不是 9、类型不是 `0x10` 都是协议错误。
- CREDIT 不携带序号；重复授予的信用会累加，因此实现 MUST NOT 重发旧的 CREDIT，只授予新消费掉的字节数。

### 5.2 发送

`Write(p)` 循环直到 `p` 全部被会话接收（已发布，或已进入待发布缓冲）或出错：

1. 若 `credit == 0`：若还有待发布字节则先尝试发布，否则阻塞等待 credit 增长、deadline 到期（`os.ErrDeadlineExceeded`）或会话失败/关闭。
2. 否则取 `n = min(len(p), chunk_eff - 待发布字节, credit)`，把 `p[:n]` 追加到待发布缓冲并等量扣减 `credit`。
3. 当待发布缓冲达到 `chunk_eff` 时立即发布为一个 DATA 帧（`sseq` 递增）；否则：
   - 若本次 `Write` 剩余数据长度小于 1 KiB 且缓冲原本为空（典型的小请求/响应），立即发布，不引入额外延迟；
   - 其他情况（本次 `Write` ≥ 1 KiB，或缓冲已有数据）留在待发布缓冲中等待后续 `Write` 填满或下列刷新触发之一：
     - 待发布缓冲在 credit 耗尽前被填满；
     - 应用在本会话上调用 `Read` 且即将阻塞（因此请求/响应模式无需等待定时器）；
     - 100 µs 的刷新定时器到期（应用写完大块后不再调用 `Read` 时兜底）；
     - 本地 `Close`（先发布待发布字节，再发送 `FIN`）。
4. 因为有 credit 才发送且 `credit <= 1 GiB`，发送窗口天然受限；接收方因此从不会收到超过 `W` 的未读数据。

写合并只改变 DATA 帧的切分时机，不改变线格式：每帧负载仍是 `1..chunk_eff` 字节的不透明字节流，序号与 credit 规则不变。待发布缓冲在会话内复用（双缓冲），稳态流式发送不产生每帧分配。

NATS 发布失败会以包装后的 NATS 错误使会话失败。同步发布的帧在 `Write` 中返回错误；异步刷新（定时器、`Read` 前刷新或 `Close`）发现的发布失败通过会话失败状态与 `WithErrorHandler` 报告，后续 `Read`/`Write` 返回该错误。同一方向的并发 `Write` 由会话锁串行化，一条 DATA 帧不会与另一帧交错。

### 5.3 接收与归还 credit

- 接收方保证 `len(未读缓冲) <= W`；违反即 `ErrProtocol`（见 4）。
- 应用 `Read` 从缓冲取走 `n` 字节后累计 `consumed += n`。仅当 `consumed >= max(W/4, 1)` 时，接收方在 `ctrl` 的对应方向发布 `CREDIT(consumed)` 并清零 `consumed`；低于阈值的小读取不逐次发控制帧。
- 批量归还不会让发送方永久阻塞：不变量为 `发送方 credit + 接收方 consumed + 接收方未读缓冲 = W`。发送方只有在 `credit == 0` 时才等待，此时 `consumed + 未读缓冲 = W`；只要应用继续读取，当未读缓冲被读空时 `consumed == W >= max(W/4, 1)`，必然触发一次 `CREDIT`。
- 初始 credit：服务端在 `ACCEPT` 之后立即在 `ctrl.s2c` 发布 `CREDIT(W_server)`；客户端在进入已建立状态后立即在 `ctrl.c2s` 发布 `CREDIT(W_client)`。
- 双方窗口可以不同；每个方向的发送上限由接收方窗口决定。接收方只在应用真正消费数据后才归还相应信用，且只归还到自身窗口允许的额度，因此未读缓冲不会超过 `W`。
- 实现上接收队列按到达顺序持有每条 DATA 帧的负载切片，`Read` 直接从队首切片拷贝，不再把负载复制进会话自己的接收缓冲；被读尽的切片立即释放引用。

## 6. 心跳、PONG 与空闲超时

控制 subject 上除 `CREDIT` 外还有两种 1 字节控制帧：

| type | 名称 | 长度 | 语义 |
|---|---|---|---|
| `0x11` | PING | 1 | 请求对端回 PONG |
| `0x12` | PONG | 1 | 对 PING 的应答 |

- 任何带负载或长度不为 1 的 PING/PONG 都是协议错误；空的控制消息、未知控制类型同样是协议错误。
- 收到 `PING`：刷新最近接收时间，并在**本端发送方向**的控制 subject 上发布 `PONG`（对端订阅的是 `ctrl.s2c`/`ctrl.c2s` 中指向自己的那一个，即同一会话控制 subject 的对侧）。`PONG` 不触发回复。
- 收到 `PONG`：只刷新最近接收时间。
- 心跳定时器只在客户端运行（`roleClient`）：每经过 `heartbeat` 间隔，若会话未终止且仍已建立，就在 `ctrl.c2s` 发布 `PING` 并重排下一次。服务端不主动发 PING，只被动回 PONG。因此空闲时是客户端持续发 PING、服务端回 PONG，双向都有入站流量，两端的空闲定时器都会被刷新。
- 心跳与空闲定时器在会话进入已建立状态时启动（服务端先启动，因为它先宣布建立），在收到对端 FIN、本地关闭或失败时停止。
- 空闲定时器（两端都运行）：最近一次收到**任何**入站帧（DATA、FIN、CREDIT、PING、PONG；握手期间的状态更新不计）起经过 `idleTimeout` 仍无入站流量，则以 `ErrIdleTimeout` 使会话失败。定时器到期时会复核最近接收时间，若期间有消息到达（`Reset` 竞争）则按剩余时间重排。
- `heartbeat` 与 `idleTimeout` 必须同时为 0（关闭存活检测）或同时为正且 `heartbeat < idleTimeout`；只设置其中一个、负数、`heartbeat >= idleTimeout` 均在 `Listen`/`Dial` 参数校验阶段被拒绝。
- 对端进程异常退出（崩溃、被 `kill`）而本端进程与 NATS 连接仍正常时，对端不会再发任何帧：默认 `heartbeat`/`idleTimeout` 下，客户端的 `PING` 得不到 `PONG`，两端都会在 `idleTimeout`（默认 60s）内以 `ErrIdleTimeout` 回收会话并取消订阅。心跳与空闲超时同时设为 0 时这条兜底路径不存在，只能依赖上层超时、`net.Conn` deadline 或本地 `Close`（见 [deployment.md](deployment.md) §8.1）。

## 7. 生命周期

### 7.1 本地 Close

`Close` 幂等，后续调用返回 `nil`；从不关闭借用的 `*nats.Conn`。

1. 在锁内置 `localClosed` 并唤醒所有等待者（阻塞在 credit 上的 `Write`、阻塞的 `Read`、deadline 等待者）。
2. 取得发送串行锁，等待已经开始排版的 `Write` 把当前分片发布完；若仍有待发布字节，先将其发布为 DATA 帧，保证 `FIN` 不会越过仍在发送的数据。
3. 若会话已建立、尚未发送过 FIN 且没有失败，分配下一个 `sseq` 并尽力在数据 subject 上发布 `FIN`（发布失败不使 `Close` 失败——对端可能已经消失——但会经 `WithErrorHandler` 报告）。失败或从未建立的会话不发 FIN。
4. `terminate`：幂等释放订阅（取消订阅并关闭状态 watcher）、停止定时器、关闭 `done`、调用 listener 的移除钩子（服务端会话）。正常关闭不触发错误处理回调。

`Close` 之后本地 `Read`/`Write` 返回 `ErrClosed`。

### 7.2 收到对端 FIN

- 对端 FIN 只会停止接收方向：已缓冲数据仍可被 `Read` 读完；缓冲清空后 `Read` 返回 `io.EOF`。
- 停止心跳/空闲定时器，此后本地 `Write` 返回 `ErrClosed`。
- 对端 FIN 不自动关闭本地会话或释放本地订阅；释放发生在本地 `Close`、会话失败或 listener 关闭时。使用 `drpcserver` 时，对端 FIN 会让读循环退出并由 `ServeOne` 关闭本地会话。
- 因此，收到对端 FIN 后空闲/心跳定时器停止，若本地应用一直不读、不关（或会话尚未被 `Accept`），会话对象与其数据/控制订阅会保留到本地 `Close`、listener 关闭或进程退出；正常使用 `drpcserver` 或 `drpcconn` 时会由读循环的 EOF 触发本地关闭，不会长期滞留。

### 7.3 失败与错误映射

- `fail(err)` 记录首个失败；若本地已正常关闭或已有失败则不覆盖。失败会置终止状态、唤醒全部等待者、停止定时器并释放订阅。`Read`/`Write` 返回该失败；`WithErrorHandler` 恰好收到一次该失败（没有设置回调则忽略）。
- `ErrProtocol`：任何违反第 3–6 节的行为（握手回复非法、序号错误、FIN 后帧、超窗、credit 越界/溢出、畸形控制帧、空数据帧等）。
- `ErrIdleTimeout`：第 6 节的空闲超时。
- `ErrClosed`：本地 `Close`；NATS 连接进入 `DISCONNECTED`、`RECONNECTING`（主动重连）或 `CLOSED`/被排空；会话的数据订阅或控制订阅任一个被关闭（`SubscriptionClosed`）。任一订阅被 NATS 判为慢消费者（`SubscriptionSlowConsumer`）时映射为 `ErrSlowConsumer`。会话用一个 `watch` goroutine 同时监听数据订阅与控制订阅的状态事件，以及 NATS 连接的 `DISCONNECTED`、`RECONNECTING`、`CLOSED` 状态；会话终止时退出并注销连接状态监听。
- **重连不保留会话**：`nats.go` 在可重连的断线时进入 `RECONNECTING` 并自动重连、重发订阅，但断线期间任何一端发布的消息都已丢失，重连后无法补齐丢失的 DATA、FIN 或 CREDIT。若继续保留会话，心跳与 PONG 仍会刷新两端空闲定时器，形成“连接活着但流已停滞”的僵尸会话；因此一端观察到 `RECONNECTING`/`DISCONNECTED` 就立即以 `ErrClosed` 失败该端上的全部会话并取消订阅。重连完成后 listener 仍然有效（open 订阅无在途状态，NATS 会自动重发），新 `Dial` 建立新会话；旧 `drpc.Conn` 不可复用。
- `ErrRefused` / `nats.ErrNoResponders` / `context.DeadlineExceeded`：仅由 `Dial` 握手返回，不进入已建立会话。
- 发布失败（例如 NATS 连接断开后的 `Publish`）以 `drpcnats: publish: <NATS 错误>` 包装并使会话失败；`errors.Is` 保留对底层 NATS 错误的匹配。`REFUSE` 与 `Close` 时的 `FIN` 发布失败不会使握手/`Close` 返回该错误，但同样经 `WithErrorHandler` 报告。`WithErrorHandler` 回调自身 panic 会被隔离在该回调边界（恢复并计数），不会拖垮 NATS 调度 goroutine。

### 7.4 Listener 生命周期

- `Listen` 在返回前 `Flush` open 订阅，确保调用者随后立即 `Dial` 时订阅已生效。
- `Accept` 返回队列中最旧的已建立会话；队列为空时阻塞。`Close` 或 listener 自动关闭之后 `Accept` 返回 `net.ErrClosed`。
- `StopAccepting` 幂等，用于优雅摘流：置 draining 标记、通知 open 订阅的 watcher 退出、取消 open subject 订阅并 `Flush`。返回后 NATS 不再把新 `OPEN` 路由到该 listener；同组其他 listener 照常接单，没有其他 listener 时 `Dial` 得到 no-responders。已有会话（含已建立但在 accept 队列中的会话）不受影响。置 draining 后才投递到本 listener 的 `OPEN` 回 `REFUSE busy`（`listener is not accepting sessions`）。由于 `Unsubscribe` 先在本地移除订阅，在 `Flush` 完成前与退出并发发布、已被服务器路由到本订阅的 `OPEN` 可能被本地丢弃，客户端表现为握手超时而非 `REFUSE`；摘流后新发起的 `Dial` 不受此窗口影响。
- `ResumeAccepting` 幂等：以原 queue group 重新订阅 open subject 并等待订阅在服务器生效，然后清除 draining 标记并为新订阅启动 watcher。`Close` 之后或 listener 自动关闭之后，`StopAccepting`/`ResumeAccepting` 返回包装 `net.ErrClosed` 的 `ErrClosed`。
- `Close` 幂等并返回 `nil`：标记关闭、关闭 `closeCh` 唤醒 `Accept`、取消订阅 open subject、对当前所有会话（已接受与队列中的）调用 `Close`。已排队但未被 `Accept` 的会话也会被关闭；会话终止时自动从队列与计数中移除。`Close` 在 draining 状态下同样有效，并会关闭全部已有会话。正常 `Close` 让会话先发完待发布数据与 `FIN` 再释放订阅；重复调用等待收尾完成后返回。
- **自动关闭**：listener 有两个 watcher。`watchConn` 监听借用 NATS 连接的 `DISCONNECTED`/`CLOSED`（不监听 `RECONNECTING`：open 订阅无在途会话状态，重连后 `nats.go` 会自动重发订阅，listener 继续接受新会话；旧会话已由会话 watcher 在 `RECONNECTING` 时失败）；`watchOpen` 监听 open 订阅的 `SubscriptionClosed` 与 `SubscriptionSlowConsumer`。连接永久断开/关闭/排空，或 open 订阅意外被关闭/成为慢消费者时，listener 自动进入关闭状态：唤醒 `Accept` 返回 `net.ErrClosed`，取消 open 订阅，并处理已有会话——连接已关闭或排空时以 `ErrClosed` 失败会话（不再向已死连接发布 `FIN`），连接仍健康（仅 open 订阅慢消费者）时优雅 `Close` 会话发送 `FIN`。`StopAccepting` 在 `Unsubscribe` 前先关闭对应 watcher 的停止信号，所以摘流触发的 `SubscriptionClosed` 不会误触发自动关闭。
- 会话计数在 `onOpen` 分配名额后递增，在会话终止钩子中恰好递减一次；因为会话在入队前就已计入名额，`Close`、`StopAccepting`、自动关闭与 `onOpen` 的竞争由 listener 互斥锁串行化。控制操作（`StopAccepting`、`ResumeAccepting`、`Close`）之间由单独的互斥锁串行化，且获取顺序固定为控制锁在前、状态锁在后；自动关闭只执行一次（先到者置 `closed` 并负责收尾，其他调用等待 `shutdownDone`）。

## 8. 上限与常量

| 常量 | 值 | 说明 |
|---|---|---|
| 协议版本 | 1 | `OPEN`、`ACCEPT`、`REFUSE` 中的版本字节 |
| `maxChunk` | 16 MiB（16777216） | `chunk` 字段上限 |
| `maxWindow` / 最大 credit 总量 | 1 GiB（1073741824） | `window` 字段与 `credit` 累加上限 |
| `REFUSE` 最大长度 | 259 字节 | 3 + 256 字节原因 |
| 默认前缀 | `drpc` | drpc 无对应定义，本项目建议值 |
| 默认分片 | 64 KiB | 与 `drpcwire.SplitData` 的默认分片（`n == 0`）一致；再被 `MaxPayload - 9` 与握手协商值收敛 |
| 默认窗口 | 4 MiB | 与 `drpcwire.ReaderOptions.MaximumBufferSize` 默认值（4 MiB）一致；每个方向独立 |
| 默认最大会话数 | 1024 | 每个 listener；本项目建议值 |
| 默认 accept backlog | 64 | 每个 listener；本项目建议值 |
| 默认握手超时 | 5s | 本项目建议值 |
| 默认心跳 / 空闲超时 | 20s / 60s | 客户端发心跳；双向空闲检测；本项目建议值 |
| 超时选项上限 | 约 292 年（`MaxInt64` 纳秒取整到毫秒） | 握手、心跳、空闲超时超过即在入口拒绝 |

默认值的来源核对见 [decisions.md](decisions.md) 的 ADR-014：分片与窗口沿用 drpc 的 `drpcwire` 默认值，其余参数在 drpc 中无对应定义，按本项目建议值处理。

## 9. 安全考虑

- **防反射**：listener 只向由 `sid` 派生的 `s2c` 发布回复；reply subject 不匹配的 `OPEN` 被静默丢弃。
- **会话 ID 不可预测**：`sid` 为 128 位随机数，降低他人猜测并注入/抢答会话 subject 的可能，但它**不是认证机制**。
- **subject 注入**：`service` 与 `prefix` 在入口按严格字符集校验，派生的 subject 不可能包含通配符或跨越 token。
- **边界检查**：所有帧先校验长度、类型与数值范围再使用；序号与 credit 运算在溢出前检查上限（`credit + amount > 1 GiB`）；入站 `REFUSE` 超过 259 字节（3 字节头 + 256 字节原因）按协议错误处理，避免对端用超长原因放大错误字符串。
- **会话 ID 的生成**：`sid` 由 `crypto/rand.Read` 生成 16 字节随机数；随机源失败时 `Dial` 返回错误且不发布任何 NATS 消息，不 panic。
- **拒绝服务面**：任何能向会话 subject 发布的客户端都能使会话失败或占用 listener 名额；需要隔离时用 NATS 账号/权限把不同服务的 subject 命名空间分开，并为 listener 设置合适的 `WithMaxSessions` 与 `WithAcceptBacklog`。`WithErrorHandler` 不得阻塞，因为它在 NATS 调度 goroutine 上调用；回调自身 panic 会在回调边界被恢复并计数，但库不做日志或限流，速率控制属于部署侧日志策略。
- **异常终止的资源回收与残余边界**：本端会话在本地 `Close`、失败、NATS 连接断线/关闭/排空、任一订阅关闭或 listener 关闭时释放定时器、订阅、发送/接收缓冲与 watcher；对端进程崩溃时本端依靠默认心跳/空闲超时（60s）或 NATS 连接状态变化回收。心跳与空闲超时同时为 0 时没有静默对端回收路径；收到对端 `FIN` 后若不本地关闭、客户端在握手阶段放弃或超时而服务端会话尚未被 `Accept`，该会话在服务端依赖空闲超时或 `Listener.Close` 回收。完整标准用法见 [deployment.md](deployment.md) §8.1。
- **超时选项**：握手、心跳与空闲超时在 `Listen`/`Dial` 入口校验为正且不超过 `MaxInt64` 纳秒取整到毫秒，防止与 `time.Now()` 相加时溢出。

漏洞报告渠道与完整已知边界见仓库根目录的 [SECURITY.md](../SECURITY.md)。
