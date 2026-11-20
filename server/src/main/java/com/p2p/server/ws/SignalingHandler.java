package com.p2p.server.ws;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.p2p.protocol.ErrorCode;
import com.p2p.protocol.Messages.ConnectRequest;
import com.p2p.protocol.Messages.ConnectResult;
import com.p2p.protocol.Messages.CreditReport;
import com.p2p.protocol.Messages.ErrorMsg;
import com.p2p.protocol.Messages.FileMeta;
import com.p2p.protocol.Messages.FileUpdate;
import com.p2p.protocol.Messages.Register;
import com.p2p.protocol.Messages.Search;
import com.p2p.protocol.MsgType;
import com.p2p.server.ProtocolException;
import com.p2p.server.service.IndexService;
import com.p2p.server.service.RegisterService;
import com.p2p.server.service.ScoreService;
import com.p2p.server.service.SessionService;
import com.p2p.server.store.SessionRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.handler.TextWebSocketHandler;

/**
 * WS 端点：解析信封、按 type 分发、统一 ERROR 回包。
 */
@Component
public class SignalingHandler extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(SignalingHandler.class);

    private final ObjectMapper mapper;
    private final SessionRegistry registry;
    private final RegisterService registerService;
    private final IndexService indexService;
    private final SessionService sessionService;
    private final ScoreService scoreService;

    public SignalingHandler(ObjectMapper mapper,
                            SessionRegistry registry,
                            RegisterService registerService,
                            IndexService indexService,
                            SessionService sessionService,
                            ScoreService scoreService) {
        this.mapper = mapper;
        this.registry = registry;
        this.registerService = registerService;
        this.indexService = indexService;
        this.sessionService = sessionService;
        this.scoreService = scoreService;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        registry.addPending(session);
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message) {
        String reqId = null;
        try {
            JsonNode root = mapper.readTree(message.getPayload());
            String type = root.path("type").asText("");
            if (root.hasNonNull("reqId")) {
                reqId = root.get("reqId").asText();
            }
            JsonNode p = root.has("payload") ? root.get("payload") : mapper.createObjectNode();

            switch (type) {
                case MsgType.REGISTER ->
                        registerService.register(session, mapper.treeToValue(p, Register.class));
                case MsgType.HEARTBEAT -> requirePeer(session);
                case MsgType.FILE_UPDATE ->
                        registerService.fileUpdate(requirePeer(session), mapper.treeToValue(p, FileUpdate.class));
                case MsgType.SEARCH -> {
                    String peerId = requirePeer(session);
                    registry.send(peerId, MsgType.SEARCH_RESULT, reqId,
                            indexService.search(mapper.treeToValue(p, Search.class)));
                }
                case MsgType.FILE_META -> {
                    String peerId = requirePeer(session);
                    registry.send(peerId, MsgType.FILE_META_RESULT, reqId,
                            indexService.fileMeta(mapper.treeToValue(p, FileMeta.class)));
                }
                case MsgType.CONNECT_REQUEST ->
                        sessionService.connectRequest(requirePeer(session),
                                mapper.treeToValue(p, ConnectRequest.class));
                case MsgType.CONNECT_RESULT ->
                        sessionService.connectResult(requirePeer(session),
                                mapper.treeToValue(p, ConnectResult.class));
                case MsgType.CREDIT_REPORT ->
                        scoreService.credit(requirePeer(session),
                                mapper.treeToValue(p, CreditReport.class));
                case "" -> throw new ProtocolException(ErrorCode.BAD_REQUEST, "missing type");
                default -> throw new ProtocolException(ErrorCode.UNKNOWN_TYPE, "unknown type: " + type);
            }
        } catch (ProtocolException e) {
            sendError(session, reqId, e.code(), e.getMessage());
            if (ErrorCode.UNSUPPORTED_VERSION.equals(e.code())) {
                SessionRegistry.closeQuietly(session, 4002, "unsupported proto");
            }
        } catch (JsonProcessingException | IllegalArgumentException e) {
            sendError(session, reqId, ErrorCode.BAD_REQUEST, "malformed message");
        } catch (Exception e) {
            log.error("handler error", e);
            sendError(session, reqId, ErrorCode.INTERNAL, "server error");
        }
    }

    /** 任何已注册会话的消息都会刷新 lastSeen。 */
    private String requirePeer(WebSocketSession session) {
        String peerId = registry.peerIdOf(session);
        if (peerId == null) {
            throw new ProtocolException(ErrorCode.NOT_REGISTERED, "send REGISTER first");
        }
        registry.touch(peerId);
        return peerId;
    }

    private void sendError(WebSocketSession session, String reqId, String code, String message) {
        registry.sendRaw(session, MsgType.ERROR, reqId, new ErrorMsg(code, message));
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        registerService.onClose(session);
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        registerService.onClose(session);
    }
}
