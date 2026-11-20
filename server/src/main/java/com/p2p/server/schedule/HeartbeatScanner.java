package com.p2p.server.schedule;

import com.p2p.server.config.P2pProperties;
import com.p2p.server.service.RegisterService;
import com.p2p.server.store.SessionRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * 心跳超时扫描 + 注册超时扫描。
 * 任何消息都会刷新 lastSeen（在 ws 层完成），这里只负责判死。
 */
@Component
public class HeartbeatScanner {

    private final SessionRegistry registry;
    private final RegisterService registerService;
    private final P2pProperties props;

    public HeartbeatScanner(SessionRegistry registry, RegisterService registerService, P2pProperties props) {
        this.registry = registry;
        this.registerService = registerService;
        this.props = props;
    }

    @Scheduled(fixedDelayString = "${p2p.heartbeat-scan-ms:5000}")
    public void scan() {
        long now = System.currentTimeMillis();

        registry.peers.forEach((peerId, session) -> {
            if (now - session.lastSeen() > props.getHeartbeatTimeoutMs()) {
                registerService.offline(peerId);
                SessionRegistry.closeQuietly(session.raw(), 4004, "heartbeat timeout");
            }
        });

        registry.pending().forEach((raw, since) -> {
            if (now - since > props.getRegisterTimeoutMs()) {
                registry.removePending(raw);
                SessionRegistry.closeQuietly(raw, 4003, "register timeout");
            }
        });
    }
}
