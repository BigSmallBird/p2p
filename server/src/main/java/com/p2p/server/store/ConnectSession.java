package com.p2p.server.store;

/** 一次打洞协商会话（服务器只用于统计与 TTL 清理）。 */
public final class ConnectSession {

    private final String sessionId;
    private final String requesterId;
    private final String targetId;
    private final long createdAt;
    private volatile String result;
    private volatile int costMs;

    public ConnectSession(String sessionId, String requesterId, String targetId) {
        this.sessionId = sessionId;
        this.requesterId = requesterId;
        this.targetId = targetId;
        this.createdAt = System.currentTimeMillis();
    }

    public String sessionId() {
        return sessionId;
    }

    public String requesterId() {
        return requesterId;
    }

    public String targetId() {
        return targetId;
    }

    public long createdAt() {
        return createdAt;
    }

    public String result() {
        return result;
    }

    public int costMs() {
        return costMs;
    }

    public void record(String result, int costMs) {
        this.result = result;
        this.costMs = costMs;
    }
}
