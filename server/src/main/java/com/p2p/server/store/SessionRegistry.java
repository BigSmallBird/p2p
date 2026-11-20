package com.p2p.server.store;

import com.p2p.protocol.Messages.FileEntry;
import com.p2p.protocol.ProtocolCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.ConcurrentWebSocketSessionDecorator;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 服务器内存状态：五张业务表 + 两张连接辅助表。
 * 全部 ConcurrentHashMap；发送统一经 ConcurrentWebSocketSessionDecorator（线程安全）。
 */
@Component
public class SessionRegistry {

    private static final Logger log = LoggerFactory.getLogger(SessionRegistry.class);

    /** peerId → 在线会话 */
    public final Map<String, PeerSession> peers = new ConcurrentHashMap<>();

    /** peerId → 积分（断线保留） */
    public final Map<String, Integer> scores = new ConcurrentHashMap<>();

    /** fileId → 文件元数据 */
    public final Map<String, FileEntry> fileMetas = new ConcurrentHashMap<>();

    /** fileId → 持有者集合（倒排索引，检索核心） */
    public final Map<String, Set<String>> fileHolders = new ConcurrentHashMap<>();

    /** peerId → 它持有的 fileId 集合（反查，离线/更新清理用） */
    public final Map<String, Set<String>> peerFiles = new ConcurrentHashMap<>();

    /** sessionId → 打洞协商会话（统计 / TTL） */
    public final Map<String, ConnectSession> connSessions = new ConcurrentHashMap<>();

    /** 原始 ws → peerId（关闭回调用；装饰器会替换发送通道，原始对象用于身份比对） */
    private final Map<WebSocketSession, String> rawToPeer = new ConcurrentHashMap<>();

    /** 已建立但尚未注册的连接 → 建立时间 */
    private final Map<WebSocketSession, Long> pending = new ConcurrentHashMap<>();

    // ─────────── 连接辅助 ───────────

    public void addPending(WebSocketSession raw) {
        pending.put(raw, System.currentTimeMillis());
    }

    public void removePending(WebSocketSession raw) {
        pending.remove(raw);
    }

    public Map<WebSocketSession, Long> pending() {
        return pending;
    }

    public String peerIdOf(WebSocketSession raw) {
        return rawToPeer.get(raw);
    }

    public void forgetRaw(WebSocketSession raw) {
        rawToPeer.remove(raw);
    }

    /** 绑定会话，返回被替换的旧会话（重连/顶号时非 null）。 */
    public PeerSession attach(WebSocketSession raw, String peerId, List<String> candidates) {
        WebSocketSession decorated = new ConcurrentWebSocketSessionDecorator(raw, 5_000, 1_048_576);
        PeerSession session = new PeerSession(peerId, raw, decorated, List.copyOf(candidates),
                System.currentTimeMillis());
        PeerSession previous = peers.put(peerId, session);
        rawToPeer.put(raw, peerId);
        pending.remove(raw);
        return previous;
    }

    public void touch(String peerId) {
        PeerSession session = peers.get(peerId);
        if (session != null) {
            session.touch();
        }
    }

    // ─────────── 发送 ───────────

    public void send(String peerId, String type, String reqId, Object payload) {
        PeerSession session = peers.get(peerId);
        if (session == null || !session.ws().isOpen()) {
            return;
        }
        try {
            session.ws().sendMessage(new TextMessage(ProtocolCodec.encode(type, reqId, payload)));
        } catch (IOException e) {
            log.warn("send to {} failed: {}", peerId, e.toString());
        }
    }

    /** 尚未注册的会话也能收到 ERROR。 */
    public void sendRaw(WebSocketSession raw, String type, String reqId, Object payload) {
        try {
            synchronized (raw) {
                if (raw.isOpen()) {
                    raw.sendMessage(new TextMessage(ProtocolCodec.encode(type, reqId, payload)));
                }
            }
        } catch (IOException e) {
            log.warn("send raw failed: {}", e.toString());
        }
    }

    public static void closeQuietly(WebSocketSession ws, int code, String reason) {
        try {
            if (ws.isOpen()) {
                ws.close(new CloseStatus(code, reason));
            }
        } catch (IOException ignored) {
            // 对端已断开
        }
    }
}
