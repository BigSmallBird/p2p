package com.p2p.peer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.List;

/** Peer 客户端配置，见 application.yml 的 peer.*（可用 --peer.xxx 命令行覆盖）。 */
@ConfigurationProperties(prefix = "peer")
public class PeerProperties {

    /** 为空则启动时生成随机 UUID。 */
    private String id = "";

    private String signalingUrl = "ws://127.0.0.1:8080/ws";

    /** 共享目录列表。 */
    private List<String> sharedDirs = new ArrayList<>();

    private String downloadDir = "./downloads";

    /** mini-STUN 地址（host:port），为空则不查询（只上报内网候选地址）。 */
    private String stunServer = "";

    /** 0 = 随机端口。 */
    private int udpPort = 0;

    private long heartbeatMs = 10_000;

    /** 分块大小（字节），同一文件在不同节点必须一致。 */
    private int chunkSize = 256 * 1024;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getSignalingUrl() {
        return signalingUrl;
    }

    public void setSignalingUrl(String signalingUrl) {
        this.signalingUrl = signalingUrl;
    }

    public List<String> getSharedDirs() {
        return sharedDirs;
    }

    public void setSharedDirs(List<String> sharedDirs) {
        this.sharedDirs = sharedDirs;
    }

    public String getDownloadDir() {
        return downloadDir;
    }

    public void setDownloadDir(String downloadDir) {
        this.downloadDir = downloadDir;
    }

    public String getStunServer() {
        return stunServer;
    }

    public void setStunServer(String stunServer) {
        this.stunServer = stunServer;
    }

    public int getUdpPort() {
        return udpPort;
    }

    public void setUdpPort(int udpPort) {
        this.udpPort = udpPort;
    }

    public long getHeartbeatMs() {
        return heartbeatMs;
    }

    public void setHeartbeatMs(long heartbeatMs) {
        this.heartbeatMs = heartbeatMs;
    }

    public int getChunkSize() {
        return chunkSize;
    }

    public void setChunkSize(int chunkSize) {
        this.chunkSize = chunkSize;
    }
}
