# P2P 信令协议 v1（定稿）

> 本文档是 **Peer 端与 Java 信令服务器之间的唯一契约**（协议与实现语言无关；当前 Peer 为 Java 实现）。
> 修改任何字段必须同步改两边，并升 `proto` 版本。

## 1. 传输

| 项 | 约定 |
|---|---|
| 通道 | WebSocket 文本帧，端点 `ws://<host>:8080/ws` |
| 编码 | UTF-8 JSON |
| 单条消息上限 | 2 MB（超过连接可能被关闭） |
| 服务器推送 | 支持（`CANDIDATES` 由服务器主动推送） |

## 2. 信封

所有消息统一格式：

```json
{ "type": "SEARCH", "reqId": "可选", "payload": { } }
```

- `type`：大写下划线，服务器据此分发
- `reqId`：仅用于"请求 → 回复"配对；服务器回包原样带回；**服务器主动推送的消息不带 reqId**
- `payload`：消息体；无字段时为空对象 `{}`

## 3. 通用约定

| 项 | 约定 |
|---|---|
| `peerId` | UUID v4 小写字符串（36 字符），客户端生成，全局唯一 |
| `fileId` | 64 位小写 hex = `SHA-256(按序拼接的各块原始哈希值)`，内容寻址 |
| `sessionId` | 服务器生成的 UUID |
| 地址 | 仅 IPv4，字符串 `"ip:port"` |
| 时间 | epoch 毫秒（long） |
| 大小 | 字节（long） |
| 协议版本 | `REGISTER.payload.proto = 1` |

## 4. 共享类型

```jsonc
// FileEntry —— REGISTER / FILE_UPDATE.add / FILE_META_RESULT 共用
{
  "fileId": "3f2a...64hex",
  "name": "movie.mp4",          // 仅文件名，不含路径，≤255 字符
  "size": 104857600,            // ≥ 0
  "chunkSize": 262144,          // > 0
  "chunkCount": 400,            // = ceil(size / chunkSize)
  "chunkHashes": ["ab12...", "..."]   // 长度 == chunkCount，每项 64 hex
}

// FileSummary —— 检索结果用，不含清单
{
  "fileId": "...", "name": "movie.mp4", "size": 104857600, "chunkCount": 400,
  "holders": [ { "peerId": "...", "score": 12 } ]
}

// Holder
{ "peerId": "....", "score": 12 }
```

`fileId` 计算：逐块 SHA-256 → 把各块**原始哈希字节**按顺序拼接 → 再 SHA-256 → hex。

## 5. 消息定义

### 5.1 Peer → Server

#### REGISTER（连上 WS 后必须首先发送）
```json
{ "type": "REGISTER", "payload": {
    "proto": 1,
    "peerId": "11111111-1111-1111-1111-111111111111",
    "candidates": ["192.168.1.10:40001", "7.7.7.7:40001"],
    "files": [ /* FileEntry[]，可为空数组 */ ]
}}
```
`candidates`：1~10 个 `ip:port`（内网地址 + STUN 得到的公网映射）。

#### HEARTBEAT（建议每 10 秒）
```json
{ "type": "HEARTBEAT", "payload": {} }
```
服务器 30 秒内未收到任何消息即判离线（任何消息都会刷新计时）。

#### FILE_UPDATE（本地文件增删）
```json
{ "type": "FILE_UPDATE", "payload": {
    "add": [ /* FileEntry[] */ ],
    "remove": [ "fileId", "..." ]
}}
```
无成功回包；出错时回 `ERROR`。

#### SEARCH（请求-回复，必须带 reqId）
```json
{ "type": "SEARCH", "reqId": "r-1", "payload": { "keyword": "movie" } }
```
或精确检索：`"payload": { "fileId": "..." }`（二选一，fileId 优先）。

#### FILE_META（拉取完整分块清单）
```json
{ "type": "FILE_META", "reqId": "m-1", "payload": { "fileId": "..." } }
```

#### CONNECT_REQUEST（请求连接某持有者）
```json
{ "type": "CONNECT_REQUEST", "reqId": "c-1", "payload": {
    "targetPeerId": "2222...", "fileId": "可选" } }
```
服务器会向**双方**推送 `CANDIDATES`。

#### CONNECT_RESULT（仅发起方上报一次）
```json
{ "type": "CONNECT_RESULT", "payload": {
    "sessionId": "...", "result": "P2P", "costMs": 1200 } }
```
`result` 只能是 `"P2P"` 或 `"RELAY"`。

#### CREDIT_REPORT（接收方为上传者申报）
```json
{ "type": "CREDIT_REPORT", "payload": {
    "uploaderPeerId": "...", "fileId": "...", "chunks": 3, "bytes": 786432 } }
```
规则：`chunks > 0`；不能给自己申报；上传者必须是已知节点。可批量（每 N 块或传输结束时上报一次）。

### 5.2 Server → Peer

#### REGISTER_OK
```json
{ "type": "REGISTER_OK", "payload": {
    "peerId": "...", "serverTime": 1763580000000, "score": 0 } }
```

#### SEARCH_RESULT（回带 reqId）
```json
{ "type": "SEARCH_RESULT", "reqId": "r-1", "payload": {
    "files": [ /* FileSummary[]，按积分降序，每文件最多 20 个持有者 */ ] } }
```

#### FILE_META_RESULT
```json
{ "type": "FILE_META_RESULT", "reqId": "m-1", "payload": { "file": { /* FileEntry */ } } }
```

#### CANDIDATES（服务器推送，无 reqId）
```json
{ "type": "CANDIDATES", "payload": {
    "sessionId": "...",
    "peerId": "对端 peerId",
    "candidates": ["对端 ip:port", "..."],
    "relayAddr": "1.2.3.4:9000"
}}
```
双方各收一条：A 收到对端 B 的地址，B 收到对端 A 的地址。`relayAddr` 预埋：打洞失败后直接向它发中继包，不需要额外信令往返。

#### ERROR
```json
{ "type": "ERROR", "reqId": "可选", "payload": { "code": "PEER_NOT_FOUND", "message": "..." } }
```

## 6. 错误码

| code | 含义 |
|---|---|
| `BAD_REQUEST` | 缺字段 / 格式非法 / 内容校验失败（整条消息被拒绝） |
| `UNSUPPORTED_VERSION` | `proto != 1`，随后服务器关闭连接（4002） |
| `NOT_REGISTERED` | 首条消息不是 REGISTER |
| `PEER_NOT_FOUND` | 目标节点不在线 |
| `FILE_NOT_FOUND` | 索引中无此 fileId |
| `FILE_CONFLICT` | 同一 fileId 的清单不一致 |
| `SESSION_EXPIRED` | sessionId 不存在或已过期 |
| `UNKNOWN_TYPE` | 未知消息类型 |
| `INTERNAL` | 服务器内部错误 |

## 7. 服务器关闭码（WebSocket Close Code）

| code | 含义 |
|---|---|
| 4001 | 重复登录（同 peerId 新连接顶掉旧连接） |
| 4002 | 协议版本不支持 |
| 4003 | 连接建立后 10 秒内未发送 REGISTER |
| 4004 | 心跳超时（30 秒无任何消息） |

## 8. 关键约束

- 检索引擎：按 `name` 大小写不敏感模糊匹配；持有者按 `score` 降序、同分按 peerId 序；上限 20
- `REGISTER` 的 `files[]` 中同一 fileId 重复 → 去重；同 fileId 清单不一致 → `FILE_CONFLICT`
- 积分：断线保留；重连并重新 REGISTER 后 `REGISTER_OK.score` 会带回
- 服务器重启：索引清空，Peer 重连重注册后自动重建

## 9. 典型时序

```
Peer A                 Server S                 Peer B
  │──WS连接──────────────▶│                       │
  │──REGISTER────────────▶│                       │
  │◀────REGISTER_OK───────│                       │
  │──HEARTBEAT(每10s)────▶│                       │
  │──SEARCH("movie")─────▶│                       │
  │◀─SEARCH_RESULT[B]─────│                       │
  │──FILE_META───────────▶│                       │
  │◀─FILE_META_RESULT─────│                       │
  │──CONNECT_REQUEST(B)──▶│                       │
  │                       │──CANDIDATES(A地址)───▶│
  │◀──CANDIDATES(B地址)───│                       │
  │════ UDP 同时打洞（数据面，不经 S） ═════════════▶│
  │──CONNECT_RESULT(P2P)─▶│                       │
  │════ 文件块直连传输 ════════════════════════════│
  │──CREDIT_REPORT(B)────▶│                       │
```

## 10. 中继说明（供 Peer 实现）

- 中继是独立服务（独立 UDP 端口），信令只负责在 `CANDIDATES` 里告知 `relayAddr`
- 打洞超时（建议 30s）后双方各自向 `relayAddr` 发送 ATTACH，按 `sessionId` 加入双人房间
- 数据包经中继原样转发；传输协议必须**路径无关**（直连/中继同一套包头）
- 中继协议另行定义（随中继模块实现）

## 11. Peer 侧实现建议（语言无关）

- Java 参考实现：`java.net.http.WebSocket`（JDK 内置，零额外依赖），`HttpClient.newWebSocketBuilder()`
- 用 `reqId` + `CompletableFuture`（Java）/ `Future` 做请求-响应配对，统一超时（建议 5s）
- 断线重连：指数退避（1s→30s），重连成功后**必须重新 REGISTER**
- 收到 `4001` 说明同 peerId 在别处登录，不要立即重连以免互踢
- 任何消息到达即刷新本地"连接健康"状态；心跳建议 10s

## 12. mini-STUN 查询协议（地址观测）

**用途**：Peer 上线前发现自己在 NAT 后的公网映射地址（srflx 候选），写进 `REGISTER.candidates`。

**传输**：UDP，默认端口 **3478**（服务器配置项 `p2p.stun-port`，可 `p2p.stun-enabled=false` 关闭）。

> ★ 必须使用**与打洞/传数据相同的本地 UDP socket**（同一端口）发起查询。
> NAT 映射按 socket 记录，换 socket 查询得到的地址对打洞无效。

**协议**（UTF-8 文本，请求/响应各一个 UDP 包）：

```
请求:  PING <nonce>        →  响应: MAPPED <ip>:<port> <nonce>
请求:  PING                →  响应: MAPPED <ip>:<port>
```

规则：
- 服务器只回应以 `PING` 开头的报文；其他报文**静默丢弃**（防 UDP 放大攻击）
- `nonce` ≤64 字节、不含空白字符；响应原样回显，供客户端匹配答案
- 服务器无状态：不注册、不存储、不转发，仅回显观察到的源地址

**Java 示例**（与后续打洞/传输共用同一个 socket）：

```java
DatagramSocket socket = new DatagramSocket(0);        // 这个 socket 之后直接用于打洞/传输
socket.setSoTimeout(2000);

String nonce = "abc123";
byte[] req = ("PING " + nonce).getBytes(StandardCharsets.UTF_8);
socket.send(new DatagramPacket(req, req.length,
        InetAddress.getByName(stunHost), stunPort));

byte[] buf = new byte[512];
DatagramPacket resp = new DatagramPacket(buf, buf.length);
socket.receive(resp);
String reply = new String(resp.getData(), 0, resp.getLength(), StandardCharsets.UTF_8);
// "MAPPED 7.7.7.7:40001 abc123" → 解析出 publicAddr 放入 REGISTER.candidates
```

**上线流程**：

```
1. 绑定 UDP socket
2. PING mini-STUN（建议同时 PING 一个公共 STUN 做对照）
3. candidates = 本机各网卡地址 + MAPPED 地址
4. REGISTER 上报
```

**对称 NAT 检测**：同一 socket 分别向两个不同 STUN 服务器查询，若两次返回的端口不同 → 对称 NAT，打洞大概率失败，应尽早降级到中继。

