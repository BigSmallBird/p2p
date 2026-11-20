# Peer ↔ Peer 数据面协议 v1（定稿）

> 内层传输协议：直连与中继使用**同一套报文**（路径无关）。
> 中继只做不透明转发，见 `protocol-relay.md`。

## 1. 三条设计原则

1. **路径无关**：同一个内层报文，直连时发给对端地址，中继时作为 relay DATA 的负载原样转发。
2. **两级单位**：`chunkSize = 262144`（哈希校验/断点续传单位）→ 传输时切成 ≤1200 字节的 UDP 分片。
3. **端到端可靠**：重传、确认、重组全部由 Peer 完成，中继不参与。

## 2. 内层报文格式

大端（网络序），总长 ≤ 1200 字节：

```
偏移  长度  字段     说明
0     2     magic    ASCII "DP"
2     1     version  0x01
3     1     type     见下表
4     ..    body     按 type 解释
```

| type | 名称 | body |
|---|---|---|
| 1 | `PUNCH` | peerId（UTF-8，1~64B） |
| 2 | `PUNCH_ACK` | peerId（UTF-8） |
| 3 | `KEEPALIVE` | peerId（UTF-8） |
| 4 | `CHUNK_REQ` | fileId(32B 原始) + chunkIndex(u32) |
| 5 | `DATA` | fileId(32B) + chunkIndex(u32) + fragIndex(u16) + fragCount(u16) + payload |
| 6 | `CHUNK_ACK` | fileId(32B) + chunkIndex(u32) |
| 7 | `CHUNK_NACK` | fileId(32B) + chunkIndex(u32) + maskLen(u16) + missingBitmap |

- `fileId` 线上用 **32 字节原始 SHA-256**（不是 hex 字符串）
- `fragIndex`/`fragCount`：本块分片序号/总数；`fragCount = ceil(chunkActualSize / 1156)`，`1156 = 1200 - 44`（DATA 头长度）
- `missingBitmap`：第 i 位为 1 表示第 i 个分片缺失

## 3. 连接建立（打洞 → 中继降级）

```
收到 CANDIDATES（双方都会收到）：
1. 状态 PUNCHING：每 100ms 向所有候选地址发 PUNCH 包
2. 收到对端 PUNCH 或 PUNCH_ACK：
   · 回 PUNCH_ACK（收到 PUNCH 时）
   · 直接通道建立，对端地址 = 包的**实际来源地址**
   · 状态 DIRECT，开始每 5s 发 KEEPALIVE
3. 30s 内未建立 → 状态 RELAY_WAIT：
   · 每 300ms 向 relayAddr 发 ATTACH(room=sessionId, peerId)
   · 收到 ATTACH_ACK(READY) → 状态 RELAY
   · 15s 未 READY → FAILED
```

规则：

- **双方同时打洞**：B 收到 CANDIDATES 后同样立即开始 PUNCH（不能只由发起方打）
- 以实际来源地址为准（NAT 映射的端口可能和公告的不同）
- 中继模式下同样每 5s 发 KEEPALIVE（封装后经中继转发，同时刷新房间活跃时间）
- 发起方在连接建立后通过信令上报 `CONNECT_RESULT(mode, costMs)`

## 4. 中继封装

```
外层： [PR][01][02][roomId 16B][内层报文]
       relay DATA 包（见 protocol-relay.md）
```

- `roomId` = 信令 `sessionId` 的 16 字节原始 UUID
- 接收方看到 `PR` 魔数 → 按中继协议解析，取出负载后按本协议处理
- 多个 peer 共用一个中继地址时，用 `roomId` 区分来源连接

## 5. 分块传输流程

### 5.1 单块（发送方视角）

```
收到 CHUNK_REQ(fileId, chunkIndex)：
  1. 读取本地文件第 chunkIndex 块的字节（chunkSize）
  2. 按 1156 字节切分片，逐个发送 DATA
  3. 保存该块的发送状态（分片内容 + 已发位图），等待：
     · CHUNK_ACK → 清理状态
     · CHUNK_NACK(mask) → 只重发 mask 标记缺失的分片
     · 10s 无 ACK → 丢弃状态（接收方会重新 REQ）
```

### 5.2 单块（接收方视角）

```
收到 DATA → 按 fragIndex 写入块缓冲
  块收齐：
    1. 计算 SHA-256，与 FILE_META 清单中的该块哈希比对
    2. 一致 → 写入 .part 对应偏移，位图置位，回 CHUNK_ACK
    3. 不一致 → 丢弃缓冲，回 CHUNK_NACK(全 1)，并记录该源"坏块"
  500ms 内无新分片且未收齐 → 发 CHUNK_NACK(缺失位图)
  连续 3 次 NACK 仍未完成 → 放弃该源，改用其他源重发 CHUNK_REQ
  单块 10s 未完成 → 换源
```

### 5.3 参数

| 参数 | 值 |
|---|---|
| 分片负载上限 | 1156 B（整包 ≤1200） |
| 打洞间隔 / 超时 | 100ms / 30s |
| 中继 ATTACH 间隔 / 超时 | 300ms / 15s |
| KEEPALIVE | 5s |
| NACK 触发 | 500ms 无进展 |
| 单块超时 | 10s |

## 6. 断点续传

```
downloadDir/.parts/
├─ <fileId>.part     块按 chunkIndex × chunkSize 偏移写入
└─ <fileId>.bitmap   位图：第 i 位 = 第 i 块已校验通过
```

- 启动下载时先读 bitmap，跳过已完成块
- 每校验通过一块：写 .part → 置 bitmap 位 → 持久化 bitmap（整文件重写，几百字节）
- 全部完成：按 fileId 校验清单（重算哈希即取得 fileId）→ 原子 rename 到下载目录
- 重名：`name (1).ext`

## 7. 多源下载

- 每对 Peer 一条连接；下载任务可同时持有 N 条连接（建议 ≤3）
- 待下载块队列：每个源空闲时领取一块（自然形成多源并行）
- 单源失败/超时：块退回队列，换源重试；连续失败的源标记为 bad
- 每块只由一个源传输，避免重复写

## 8. 安全与限制

- 无加密、无认证（课程简化）；依赖信令下发的 sessionId 组织中继房间
- 包长超过 1200 字节直接丢弃（防异常流量）
- 单块缓冲内存：每源每块 ≤ chunkSize，建议限制并发块数（≤4/源）
