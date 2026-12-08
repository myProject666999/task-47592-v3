# 样本摄取服务（ingestd）

按行 JSON（NDJSON）摄取服务，Go 标准库实现，无第三方依赖。面向预训练数据管线：
上百个爬取/标注节点以 TCP 连接推送清洗后的样本，每行一个 JSON 对象。

## 结构

```
ingest/            核心库
  splitter.go      字节流切分状态机（定界、超限丢弃、行号/字节偏移）
  validate.go      记录校验（UTF-8 + JSON + 顶层对象）
  server.go        监听/连接管理/关停，每连接一个 goroutine
  sink.go          下游 Sink 接口与丢弃报告接口
cmd/ingestd/       服务端：记录写 stdout 或 -out 文件，丢弃报告写 stderr
cmd/selftest/      验收自测程序（见下文）
```

## 行为规定（与切分方式无关）

切分器是纯字节流状态机：结果只取决于字节序列，不取决于发包方式。
逐字节、随机块、一次全发，产出的记录序列、行号、字节偏移完全一致
（属性测试 + fuzz 验证，见 `ingest/splitter_test.go`）。

### 分帧

- 记录以 `\n` 结尾；`\n` 前恰好一个 `\r` 会被剥掉（CRLF 兼容）。行中间的 `\r` 保留。
- 连接正常关闭（收到 FIN）时，末尾没有换行的字节作为最后一条记录处理。
- 本地发起的关停不算正常关闭：未终结的残行不下发（它不是"完整记录"）。
- 行号从 1 开始，按连接内流计；字节偏移是该行第一个字节在整条流中的偏移（从 0 开始）。

### 校验与丢弃

每条记录独立校验，失败只丢这一条，报告行号、字节偏移和原因，后续记录照常：

| 情形 | 行为 | 报告原因 |
|---|---|---|
| 合法 JSON 对象 + 合法 UTF-8 | 原样下发（字节不动，含首尾空白） | — |
| 超过 100KB（不含 `\n`，含 `\r`） | 丢弃该行，丢弃到下一个 `\n` 为止，连接恢复 | `oversize` |
| 非法 UTF-8（字符串内或结构字符位置） | 丢弃 | `invalid_utf8` |
| 非法 JSON（截断、垃圾、一行两个对象等） | 丢弃 | `invalid_json` |
| 空行 / 纯空白行 | 丢弃 | `empty_record` |
| 合法 JSON 但顶层不是对象（数组/字符串/数字/布尔/null） | 丢弃 | `not_object` |

明确规定的边界语义（与 Go `encoding/json` 完全一致）：

- **重复字段名**：接受，原始字节原样下发。last-wins 语义是下游解析器的事。
- **孤立代理项转义**（`\uD800`、`\uDEAD` 等）：接受，**原样下发原始字节**。
  服务只做校验不做解码，因此不会发生 U+FFFD 替换，下游看到的与线上字节一致。
- **U+2028 / U+2029**（字符串内原始字节或 ` ` 转义）：接受，原样下发。
- **嵌套深度**：上限 10000 层（`encoding/json` 的 `maxNestingDepth`），超限按 `invalid_json` 丢弃。
- 100KB 上限按行内容计（不含 `\n` 终止符，含 `\r\n` 的 `\r`）；恰好 100KB 接受，100KB+1 丢弃。

### 背压

每连接恰好一个 goroutine，在读循环内**同步**调用下游 `Sink.WriteRecord`。
下游每条 1ms 时，该连接的读取被阻塞，TCP 流控自然让上游慢下来；
服务内部没有任何队列，不存在囤积。单连接内存上界 = 64KB 读缓冲 + 最多
100KB 行缓冲。跨连接不保证顺序，单连接内严格保序。

### 关停

收到 SIGINT/SIGTERM 后：停止 accept、关闭所有连接、等连接 goroutine 退出、
刷新下游，全程有 1.8s 宽限（`-grace`）。已读入进程的完整记录在 `Read` 返回时
就已同步交付，因此关停不丢已收到的完整记录。注意：关停瞬间仍留在内核接收
缓冲区、尚未被进程 `read` 的数据不在保证范围内（见"未覆盖"）。

## 运行

```sh
go build ./cmd/ingestd
./ingestd -addr :9000 -out samples.ndjson   # 丢弃报告在 stderr
```

## 自测

```sh
go test -race ./...          # 单元测试 + 属性测试 + 并发/泄漏/背压/关停，竞态零报告
go test -fuzz FuzzSplitter -fuzztime 60s ./ingest/   # 切分 fuzz
go run ./cmd/selftest        # 全量验收（约 40s）
go run ./cmd/selftest -fast  # 跳过吞吐/内存/风暴
go run -race ./cmd/selftest  # 竞态模式（吞吐/内存限值仅针对正常构建，自动跳过）
```

selftest 内含独立的**参考实现**（`referenceCut`：整流按行切开再逐条解析），
把同一条混合流以整发/随机块/逐字节三种方式过真实 TCP 连接，要求记录内容、
顺序、每条丢弃的行号/字节偏移/原因与参考实现完全一致。

## 实测结果（本机 8 核，Go 1.27.1）

正常构建：

```
PASS  framing-equivalence   stream=313148 bytes, 125 events identical for whole/random/bytewise
PASS  bad-data-classes      21/21 类坏数据行为符合规定（见下表）
PASS  oversize-recovery     200KB 无换行突发丢弃一次，后续 10 条记录完整
PASS  backpressure          1ms/条下游时交付速率 ~780 条/s，发送方被流控压住
PASS  shutdown              关停 <1ms，5000/5000 条已收记录全部交付
PASS  throughput            279 MB/s 单连接（要求 ≥150 MB/s）
PASS  memory100             100 连接峰值 RSS 15MB（要求 <64MB）
PASS  memory1000            1000 连接峰值 RSS 36MB（要求 <256MB）
PASS  reconnect-storm       20 万次断连重连 21.8s，goroutine 3 -> 2，记录 200000 条无损
```

`-race` 构建下全部正确性检查通过、竞态检测零报告（吞吐/内存限值不适用于
race 构建，自动跳过）。fuzz 45 秒 114 万 execs 无失败。

坏数据分类实测（每类独立过真实 TCP 连接验证）：

```
invalid JSON (truncated)         -> dropped (invalid_json)
invalid JSON (garbage)           -> dropped (invalid_json)
invalid JSON (two objects)       -> dropped (invalid_json)
invalid UTF-8 in string          -> dropped (invalid_utf8)
invalid UTF-8 structural         -> dropped (invalid_utf8)
top-level array                  -> dropped (not_object)
top-level string                 -> dropped (not_object)
top-level number                 -> dropped (not_object)
top-level null                   -> dropped (not_object)
top-level bool                   -> dropped (not_object)
empty line                       -> dropped (empty_record)
whitespace-only line             -> dropped (empty_record)
oversize (150KB)                 -> dropped (oversize)
duplicate keys                   -> accepted verbatim
lone high surrogate escape       -> accepted verbatim
lone low surrogate escape        -> accepted verbatim
raw U+2028 in string             -> accepted verbatim
raw U+2029 in string             -> accepted verbatim
escaped U+2028                   -> accepted verbatim
empty object                     -> accepted verbatim
deep nesting                     -> accepted verbatim
```

## 未覆盖 / 已知边界

- **关停时内核缓冲区中的数据**：保证范围是"已读入进程的完整记录"。关停瞬间
  仍在内核接收缓冲区（或对端已 send 但尚未到达）的数据会被丢弃。如需更强保证，
  需要应用层 ACK 协议，这超出当前需求。
- **下游永久阻塞**：单连接 goroutine 会卡在 `WriteRecord` 里，关停等到 `-grace`
  超时后进程照常退出，该连接未交付的残行丢失（目前未统计这类丢失的数量）。
- **背压验证在 loopback 上完成**：未模拟真实跨机网络的延迟/丢包/乱序；
  背压机制本身（同步写下游 + TCP 流控）与网络环境无关。
- **100KB 边界的 `\r\n` 组合**：上限按"含 `\r`"计，即 100KB 内容 + `\r\n` 会被判
  超限。恰好 100KB、100KB+1 有测试，`\r` 落在边界上的组合未逐一穷举。
- **嵌套深度 10000 层**（encoding/json 上限）附近的边界值未单独测试。
- **TLS / 认证 / 限流**未实现（需求未提及）；裸 TCP，假定内网可信节点。
- **IPv6 / Unix socket** 未测，仅 TCP/IPv4 loopback。
- **长时浸泡**：重连风暴覆盖 20 万次，未做小时级持续负载测试。
- **磁盘下游**：ingestd 的下游是 stdout/文件；真实管线下游（如 Kafka）需实现
  `ingest.Sink` 接口，其背压特性由实现方保证。
