# Peer ↔ Relay 中继协议 v1（定稿）

> 中继服务部署在公网服务器（与信令同机、独立进程、独立 UDP 端口）。
> 本文档是 Peer 与 Java 中继服务之间的契约（与实现语言无关）。

## 1. 定位

中继是**不透明字节转发器**：只在打洞失败的双方之间双向转发 UDP 负载。
不解析负载、不校验、不存储、不重传、不参与信令、不主动连 Peer。

```
打洞超时后：

Peer A ══[PR|DATA|room|内层传输包]══▶ Relay ══原样转发══▶ Peer B
         （源地址即房间成员映射）          （源地址=relayAddr）
```

## 2. 传输

| 项 | 约定 |
|---|---|
| 协议 | UDP |
| 地址 | 信令 `CANDIDATES.payload.relayAddr`（如 `1.2.3.4:9000`） |
| 房间键 | `roomId` = 信令下发的 `sessionId`（UUID，线上为 **16 字节原始值**） |
| 单包上限 | 65507 字节（UDP 上限）；内层传输包建议 ≤1200 字节 |
| 编码 | 二进制；多字节整数为大端（网络序） |

## 3. 包格式

所有包 = **20 字节固定头 + 负载**：

```
偏移  长度  字段      说明
0     2      magic     ASCII "PR"
2     1      version   0x01
3     1      type      1=ATTACH 2=DATA 3=DETACH 4=ATTACH_ACK
4     16     roomId    UUID 原始 16 字节（RFC 4122 网络序）
20    N      payload   按 type 解释
```

Java 参考（与 `relay` 模块的 `RelayProtocol` 一致）：

```java
static byte[] packet(byte type, UUID roomId, byte[] payload) {
    ByteBuffer buf = ByteBuffer.allocate(20 + payload.length);
    buf.put((byte) 'P').put((byte) 'R').put((byte) 1).put(type);
    buf.putLong(roomId.getMostSignificantBits())
       .putLong(roomId.getLeastSignificantBits());
    buf.put(payload);
    return buf.array();
}
```

## 4. 消息类型

### 4.1 ATTACH（Peer → Relay）
- `type = 1`，payload = `peerId` 的 UTF-8 字节（UUID 字符串，1~64 字节）
- 语义：声明加入 `roomId` 房间；中继**以收到此包的源地址**作为该 Peer 的转发目标地址（无需上报地址）
- 幂等：同 `peerId` 重复 ATTACH → 更新其源地址（重连场景）
- 房间满（已有 2 个不同 peerId）→ 回 `ATTACH_ACK(REJECTED)`，不改变房间
- 非法 peerId（空 / 超长）→ 静默丢弃

### 4.2 DATA（Peer → Relay）
- `type = 2`，payload = **内层传输协议的完整数据包**（不透明字节）
- 中继将**整个原始报文（含 20 字节头）原样转发**给房间内的另一方
- 丢弃条件：房间不存在 / 源地址不是房间成员 / 另一方未到 / 房间已空闲回收
- 任何合法 DATA 都会刷新房间活跃时间（即天然保活）

### 4.3 DETACH（Peer → Relay）
- `type = 3`，无 payload
- 按源地址移除成员；房间空则立即销毁；无回包

### 4.4 ATTACH_ACK（Relay → Peer）
- `type = 4`，payload = 1 字节状态：

| 值 | 含义 |
|---|---|
| 0 `WAITING` | 已入房，等待另一方 |
| 1 `READY` | 双方到齐，可以开始转发 |
| 2 `REJECTED` | 房间已满（已有两个不同 peerId） |

Peer 可据此决定是否开始发送数据；不处理 ACK 也不影响转发本身。

## 5. 房间状态机

```
EMPTY ──ATTACH(1)──▶ HALF ──ATTACH(2)──▶ READY
  ▲                    │                   │
  │                  DETACH / 空闲超时      │
  └────────────────────┴───────────────────┘

规则：
- 成员以 peerId 区分，最多 2 个不同 peerId
- 同 peerId ATTACH = 更新地址（连接迁移，不占新名额）
- 任一方 DETACH → 回到 HALF；双方都走 → 删除房间
- 空闲超时（默认 120s 无任何成员包）→ 删除房间（统计日志输出）
```

## 6. 转发规则（实现约束）

1. 中继**只读 20 字节头**，payload 永远不解析、不修改、不重排
2. 转发目标 = 房间内**另一个成员**最近一次 ATTACH 的源地址
3. 只有房间成员的源地址才能发 DATA（防陌生人注入）
4. 不保证顺序性/不丢包——这些由 Peer 的端到端传输协议负责（路径无关原则）
5. 单实例即可；多实例/集群超纲

## 7. 与信令的关系

- 唯一耦合：`sessionId`（信令生成 → CANDIDATES 下发双方 → 双方在 ATTACH/DATA 中携带 → 中继开房）
- `relayAddr` 在 CANDIDATES 中预埋，打洞失败后双方直接 ATTACH，无需额外信令往返
- 信令与中继互不通信、可独立启停

## 8. 典型流程

```
A、B 收到 CANDIDATES（含 relayAddr + sessionId）
打洞 30s 超时
A：ATTACH(room=sessionId, peerId=A)   → ATTACH_ACK(WAITING)
B：ATTACH(room=sessionId, peerId=B)   → ATTACH_ACK(READY)
A：DATA[内层包...] ──▶ Relay ──▶ B
B：DATA[内层包...] ──▶ Relay ──▶ A
（内层包由 Peer 的传输协议定义，直连/中继同一套格式）
传输结束：DETACH 或依赖空闲回收
```

## 9. 安全与限制

- 课程版**无鉴权**：知道 sessionId 即可尝试入房（房间满则被拒绝）；生产需由信令下发 token
- 中继是可信转发者（不篡改）；课程不防恶意中继
- 带宽成本由公网服务器承担——默认空闲，仅失败路径使用
