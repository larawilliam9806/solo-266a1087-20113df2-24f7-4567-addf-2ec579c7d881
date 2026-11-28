# 故障日志 TCP 中继 · 联调台

门店通过 TCP 上传故障日志，**发完即关闭发送方向（half-close）**，等待中心回传
整包的 SHA-256 回执。本项目提供：

- 一个纯字节、支持 half-close 转达的 **TCP 中继**（`relay/`）
- 一个可调慢读、可模拟异常断开的**模拟中心接收端**（`center/`）
- 一个带 **Flask 联调页**的门店上传器（`webapp/`），可在网页经中继试传内置日志包
- 一套 **docker compose** 一键启动

## 快速开始

```bash
docker compose up --build
# 打开联调页
open http://localhost:8080
```

| 服务   | 端口                | 作用                          |
|--------|---------------------|-------------------------------|
| web    | 8080                | Flask 联调页 + 上传器子进程   |
| relay  | 9000 / 9090         | 中继数据面 / 观测 stats HTTP  |
| center | 9100（容器内）      | 模拟中心接收端                |

网页可调参数：日志包大小、中心每读一段的睡眠毫秒（**调慢本地接收端**）、
中心/门店在指定字节数后 RST（模拟异常断开）。页面实时显示发送端实收的
progress 与回执，并每秒刷新中继内部观测（会话状态、两方向队列峰值、背压状态）。

## 线协议（明文，仅用于联调）

```
门店 -> 中心:  FAULTLOG/1 <size> <slow_ms> <abort_after>\n
               <size> 字节日志包，随后 shutdown(SHUT_WR)
中心 -> 门店:  每行一个 JSON
               {"type":"progress","ack":<已读字节>}
               {"type":"receipt","sha256":"<整包摘要>","size":<字节数>}
               {"type":"error","message":"..."}
```

中继**不解析载荷**，只按字节双向搬运并正确转达 half-close。

## 关键语义与实现保证

1. **先转完已读数据，再转达关闭**
   某方向读到 EOF 后，pump 先把该方向队列排空，再向对端 `write_eof()`；
   另一方向不受影响，可继续传输（如中心在门店 half-close 后继续回回执）。

2. **每方向用户态缓存硬上限 64 KiB**（`RELAY_BUF_LIMIT` 可调）
   每条会话每个方向一个有界 `bytearray` 队列。目的端慢读、传输缓冲达到高水位时，
   新数据进入该队列；队列达上限即对源端 `pause_reading()` 形成 TCP 背压，
   pump 排空后再 `resume_reading()`。stats 中的 `max_buffered` 即队列历史峰值。
   受 asyncio “读入一批后才能暂停读取”的模型限制，单批读入上限被设为同量级
   （`transport.max_size`），稳态严格不超限，仅可能有一个读批的粒度性超出。
   **暂停只发生在队列非空时**：快路径写出即使令目的端越过高水位也不暂停读取，
   下一批数据走慢路径入队后才暂停——保证每次暂停都有 pump 排空路径与之配对，
   不会出现“空队列暂停后无人恢复”的死锁。

3. **中心慢读不影响反向进度**
   两个方向各有独立 pump 与 Event。中心慢读只会阻塞 `client->center`，
   `center->client` 的 progress 通道持续流动——上传因中心慢读而等待时，
   门店仍持续收到中心发出的进度（见慢读场景实测）。

4. **任一端异常断开即释放两侧并标记失败**
   未走完 FIN 流程的关闭（RST/重置）判为异常，会话置 `failed` 并记录根因侧，
   立即 `abort()` 两侧连接释放资源；联调页对应任务显示失败。中继主动拆除的
   对侧关闭被识别为连锁反应，不会误报根因。

5. **联调页事件流：500 条环形保留 + seq 游标 + 状态快照恢复**
   每次试传的每条事件带单调递增 seq，服务端只保留最近 500 条（环形淘汰），
   网页读得再慢也不反压上传器。SSE 按 seq 逐条投递、每条恰好一次
   （`id:` 即 seq，断线重连经 `Last-Event-ID` 续传）；网页落后到漏看已淘汰
   事件时，服务端先发一帧 `resync` 状态快照（已发送量、中心确认量、本地
   SHA-256、回执、错误、最终结果），网页据此恢复且进度只增不减；任务结束时
   先把保留事件（含回执/失败原因）全部交付，最后才发 `end` 停流，`end`
   同样携带最终状态快照。回执事件同时携带中心与本地两端 SHA-256 及核对结果，
   失败时 `done` 事件携带实际错误原因。

## 本地无 Docker 运行（开发）

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt

python -m center &
CENTER_HOST=127.0.0.1 python -m relay &
RELAY_HOST=127.0.0.1 RELAY_STATS_URL=http://127.0.0.1:9090 python -m webapp.app
```

也可直接用上传器命令行：

```bash
python -m webapp.uploader --relay-host 127.0.0.1 --size 1048576 --slow-ms 40
```

## 测试

```bash
python -m unittest tests.test_relay_e2e tests.test_webapp_stream -v
```

`test_relay_e2e`：7 个用例在同一事件循环内拉起真实 TCP 的 center/relay，覆盖：
正常上传 + half-close + 回执、慢读背压下反向进度持续、64 KiB 缓存上限、
EOF 在数据排空后才转达、中心异常、门店异常、中心不可达快速失败，
以及背压暂停/恢复配对（空队列不得暂停读取）的回归。

`test_webapp_stream`：事件流单元测试（seq 有序不重不漏、500 条保留、
resync 快照恢复、end 在最终结果之后停流）+ 拉起真实 center/relay 子进程
与 Flask 联调页的 4 MiB 端到端试传（含网页严重落后与中心异常断开场景）。

## 目录结构

```
common/protocol.py   线协议编解码
relay/core.py        中继核心：有界队列 + 每方向 pump + half-close/背压/故障处理
relay/__main__.py    中继进程：TCP 监听 + stats HTTP
center/server.py     模拟中心：慢读、progress、SHA-256 回执、异常 RST
webapp/uploader.py   门店上传器（half-close、收回执、事件 JSON 输出）
webapp/app.py        Flask 联调页（任务管理、SSE 事件流、stats 代理）
webapp/templates|static  前端页面
tests/               端到端测试
```
