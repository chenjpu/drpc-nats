# echo 示例

这个目录是一个可以直接 `go run` 的完整示例，包含：

- `echopb/`：示例自己的 protobuf/drpc 生成代码（`echo.proto` 的 `Echo` 服务，含一元、客户端流、服务端流、双向流）；
- `service.go`：服务端实现（回显、元数据、`drpcerr` 错误码）；
- `main.go`、`demo.go`：进程内 NATS 启动、服务端监听、客户端演示与摘流/恢复。

## 运行

默认 demo 模式会在进程内启动一个随机端口的 `nats-server`，无需外部依赖：

```bash
go run ./examples/echo
```

输出会依次展示：一元调用、元数据、`drpcerr` 错误码、三种流、`drpcpool` 并发，以及 `StopAccepting`/`ResumeAccepting` 摘流（新 `Dial` 得到 `nats.ErrNoResponders`，已有会话继续可用，恢复后可建立新会话）。

连接已有 NATS（把 `<host>` 换成实际地址；需要认证/TLS 时在代码里配置 `nats.Connect` 选项）：

```bash
# 单进程演示，使用外部 NATS
go run ./examples/echo -url nats://<host>:4222

# 分进程运行：终端 A 启动服务端，终端 B 运行客户端
go run ./examples/echo -mode=server -url nats://<host>:4222
go run ./examples/echo -mode=client -url nats://<host>:4222
```

参数：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `-mode` | `demo` | `demo`（服务端 + 客户端同进程）、`server`、`client` |
| `-url` | 空 | NATS 地址；`demo` 留空时启动进程内 NATS；`server`/`client` 必填 |
| `-service` | `echo` | drpc-nats 服务名，两侧需一致 |

`-mode=server` 在收到 `Ctrl+C`/`SIGTERM` 时会先调用 `StopAccepting()` 摘流，再退出。生产部署（TLS、账号、ACL、leaf node、readiness 探针）见 [`docs/deployment.md`](../../docs/deployment.md)。

## 测试

```bash
go test -count=1 ./examples/...
```

测试在进程内 NATS 上运行 `demo`（校验每一步输出，包括摘流期间 `nats.ErrNoResponders`、已有会话继续可用、恢复后可建立新会话）和 `server`+`client` 分进程模式，并检查空 `-url` 与未知 `-mode` 的报错；示例包同样随 `go vet ./...`、`golangci-lint run ./...` 与 `go build ./...` 一起检查。

## 重新生成 echopb

```bash
cd examples/echo/echopb
protoc --go_out=paths=source_relative:. --go-drpc_out=paths=source_relative:. echo.proto
```

生成后请确认两个生成文件都带有项目许可证头（`protoc-gen-go-drpc` 不会自动复制）。
