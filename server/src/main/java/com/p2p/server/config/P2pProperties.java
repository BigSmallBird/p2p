package com.p2p.server.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** 信令服务可调参数，见 application.yml 的 p2p.*。 */
@ConfigurationProperties(prefix = "p2p")
public class P2pProperties {

    /** 中继服务地址（随 CANDIDATES 预埋给双方）。 */
    private String relayAddr = "127.0.0.1:9000";

    /** 超过该时长无任何消息即判离线。 */
    private long heartbeatTimeoutMs = 30_000;

    /** 离线扫描周期。 */
    private long heartbeatScanMs = 5_000;

    /** 建立连接后必须在该时长内发送 REGISTER。 */
    private long registerTimeoutMs = 10_000;

    /** 检索返回上限（文件数 / 每文件持有者数）。 */
    private int searchLimit = 20;

    /** 单节点最多报告的候选地址数。 */
    private int maxCandidates = 10;

    /** connSession 保留时长（统计用）。 */
    private long connectSessionTtlMs = 600_000;

    /** 是否启用 mini-STUN（地址观测 UDP 服务）。 */
    private boolean stunEnabled = true;

    /** mini-STUN UDP 端口。 */
    private int stunPort = 3478;

    public String getRelayAddr() {
        return relayAddr;
    }

    public void setRelayAddr(String relayAddr) {
        this.relayAddr = relayAddr;
    }

    public long getHeartbeatTimeoutMs() {
        return heartbeatTimeoutMs;
    }

    public void setHeartbeatTimeoutMs(long heartbeatTimeoutMs) {
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
    }

    public long getHeartbeatScanMs() {
        return heartbeatScanMs;
    }

    public void setHeartbeatScanMs(long heartbeatScanMs) {
        this.heartbeatScanMs = heartbeatScanMs;
    }

    public long getRegisterTimeoutMs() {
        return registerTimeoutMs;
    }

    public void setRegisterTimeoutMs(long registerTimeoutMs) {
        this.registerTimeoutMs = registerTimeoutMs;
    }

    public int getSearchLimit() {
        return searchLimit;
    }

    public void setSearchLimit(int searchLimit) {
        this.searchLimit = searchLimit;
    }

    public int getMaxCandidates() {
        return maxCandidates;
    }

    public void setMaxCandidates(int maxCandidates) {
        this.maxCandidates = maxCandidates;
    }

    public long getConnectSessionTtlMs() {
        return connectSessionTtlMs;
    }

    public void setConnectSessionTtlMs(long connectSessionTtlMs) {
        this.connectSessionTtlMs = connectSessionTtlMs;
    }

    public boolean isStunEnabled() {
        return stunEnabled;
    }

    public void setStunEnabled(boolean stunEnabled) {
        this.stunEnabled = stunEnabled;
    }

    public int getStunPort() {
        return stunPort;
    }

    public void setStunPort(int stunPort) {
        this.stunPort = stunPort;
    }
}
