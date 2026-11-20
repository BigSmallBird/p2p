package com.p2p.server.api;

import com.p2p.server.store.SessionRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.LinkedHashMap;
import java.util.Map;

/** 可观测性：在线节点 / 文件 / 会话统计（报告实验数据来源之一）。 */
@RestController
public class StatsController {

    private final SessionRegistry registry;

    public StatsController(SessionRegistry registry) {
        this.registry = registry;
    }

    @GetMapping("/api/stats")
    public Map<String, Object> stats() {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("onlinePeers", registry.peers.size());
        out.put("files", registry.fileMetas.size());
        out.put("sessions", registry.connSessions.size());
        out.put("p2pSessions", registry.connSessions.values().stream()
                .filter(s -> "P2P".equals(s.result())).count());
        out.put("relaySessions", registry.connSessions.values().stream()
                .filter(s -> "RELAY".equals(s.result())).count());
        return out;
    }
}
