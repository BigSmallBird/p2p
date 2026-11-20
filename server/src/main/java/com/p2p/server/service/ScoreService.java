package com.p2p.server.service;

import com.p2p.protocol.ErrorCode;
import com.p2p.protocol.Messages.CreditReport;
import com.p2p.server.ProtocolException;
import com.p2p.server.store.SessionRegistry;
import org.springframework.stereotype.Service;

/**
 * 积分记账：由接收方（已校验哈希的一方）为上传者申报。
 * 信任模型简化为"接收方如实上报"，报告里需注明。
 */
@Service
public class ScoreService {

    private final SessionRegistry registry;

    public ScoreService(SessionRegistry registry) {
        this.registry = registry;
    }

    public void credit(String reporterId, CreditReport m) {
        if (m == null || m.uploaderPeerId() == null) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "uploaderPeerId required");
        }
        if (m.chunks() <= 0 || m.bytes() < 0) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "invalid chunks/bytes");
        }
        if (m.uploaderPeerId().equals(reporterId)) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "cannot credit yourself");
        }
        if (!registry.scores.containsKey(m.uploaderPeerId())
                && !registry.peers.containsKey(m.uploaderPeerId())) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "unknown uploader: " + m.uploaderPeerId());
        }
        registry.scores.merge(m.uploaderPeerId(), m.chunks(), Integer::sum);
    }
}
