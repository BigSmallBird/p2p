package com.p2p.server.service;

import com.p2p.protocol.ErrorCode;
import com.p2p.protocol.Messages.Candidates;
import com.p2p.protocol.Messages.ConnectRequest;
import com.p2p.protocol.Messages.ConnectResult;
import com.p2p.protocol.MsgType;
import com.p2p.server.ProtocolException;
import com.p2p.server.config.P2pProperties;
import com.p2p.server.store.ConnectSession;
import com.p2p.server.store.PeerSession;
import com.p2p.server.store.SessionRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.UUID;

/**
 * 连接撮合：只下发候选地址（含预埋的 relayAddr），不执行打洞。
 */
@Service
public class SessionService {

    private final SessionRegistry registry;
    private final P2pProperties props;

    public SessionService(SessionRegistry registry, P2pProperties props) {
        this.registry = registry;
        this.props = props;
    }

    public void connectRequest(String requesterId, ConnectRequest m) {
        if (m == null || m.targetPeerId() == null) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "targetPeerId required");
        }
        if (m.targetPeerId().equals(requesterId)) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "cannot connect to self");
        }
        PeerSession target = registry.peers.get(m.targetPeerId());
        if (target == null) {
            throw new ProtocolException(ErrorCode.PEER_NOT_FOUND, "target offline: " + m.targetPeerId());
        }
        PeerSession requester = registry.peers.get(requesterId);
        if (requester == null) {
            throw new ProtocolException(ErrorCode.NOT_REGISTERED, "requester offline");
        }

        String sessionId = UUID.randomUUID().toString();
        registry.connSessions.put(sessionId, new ConnectSession(sessionId, requesterId, m.targetPeerId()));

        registry.send(requesterId, MsgType.CANDIDATES, null,
                new Candidates(sessionId, m.targetPeerId(), target.candidates(), props.getRelayAddr()));
        registry.send(m.targetPeerId(), MsgType.CANDIDATES, null,
                new Candidates(sessionId, requesterId, requester.candidates(), props.getRelayAddr()));
    }

    public void connectResult(String peerId, ConnectResult m) {
        if (m == null || m.sessionId() == null) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "sessionId required");
        }
        if (!"P2P".equals(m.result()) && !"RELAY".equals(m.result())) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "result must be P2P or RELAY");
        }
        ConnectSession session = registry.connSessions.get(m.sessionId());
        if (session == null) {
            throw new ProtocolException(ErrorCode.SESSION_EXPIRED, "unknown session: " + m.sessionId());
        }
        if (!session.requesterId().equals(peerId)) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "only requester reports result");
        }
        session.record(m.result(), m.costMs());
    }

    @Scheduled(fixedDelay = 60_000)
    public void cleanupExpiredSessions() {
        long now = System.currentTimeMillis();
        registry.connSessions.values()
                .removeIf(s -> now - s.createdAt() > props.getConnectSessionTtlMs());
    }
}
