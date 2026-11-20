package com.p2p.server.store;

import org.springframework.web.socket.WebSocketSession;

import java.util.List;

/** 服务器侧的一个在线节点。 */
public final class PeerSession {

    private final String peerId;
    private final WebSocketSession raw;
    private final WebSocketSession ws;
    private final List<String> candidates;
    private final long registeredAt;
    private volatile long lastSeen;

    public PeerSession(String peerId, WebSocketSession raw, WebSocketSession ws,
                       List<String> candidates, long registeredAt) {
        this.peerId = peerId;
        this.raw = raw;
        this.ws = ws;
        this.candidates = candidates;
        this.registeredAt = registeredAt;
        this.lastSeen = registeredAt;
    }

    public String peerId() {
        return peerId;
    }

    public WebSocketSession raw() {
        return raw;
    }

    public WebSocketSession ws() {
        return ws;
    }

    public List<String> candidates() {
        return candidates;
    }

    public long registeredAt() {
        return registeredAt;
    }

    public long lastSeen() {
        return lastSeen;
    }

    public void touch() {
        lastSeen = System.currentTimeMillis();
    }
}
