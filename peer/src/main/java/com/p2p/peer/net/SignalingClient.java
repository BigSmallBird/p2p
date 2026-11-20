package com.p2p.peer.net;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.p2p.protocol.Messages.Candidates;
import com.p2p.protocol.Messages.ConnectRequest;
import com.p2p.protocol.Messages.ConnectResult;
import com.p2p.protocol.Messages.CreditReport;
import com.p2p.protocol.Messages.ErrorMsg;
import com.p2p.protocol.Messages.FileEntry;
import com.p2p.protocol.Messages.FileMeta;
import com.p2p.protocol.Messages.FileMetaResult;
import com.p2p.protocol.Messages.FileUpdate;
import com.p2p.protocol.Messages.Register;
import com.p2p.protocol.Messages.RegisterOk;
import com.p2p.protocol.Messages.Search;
import com.p2p.protocol.Messages.SearchResult;
import com.p2p.protocol.MsgType;
import com.p2p.protocol.ProtocolCodec;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Peer 侧信令客户端。
 *
 * - JDK WebSocket 长连接（零额外依赖）
 * - 连上即 REGISTER；断线指数退避重连（1s→30s）并自动重新注册
 * - 定时 HEARTBEAT 保活（任何消息都会刷新服务器侧 lastSeen）
 * - SEARCH / FILE_META 用 reqId 配对请求-响应；ERROR 转成异常
 */
public class SignalingClient implements AutoCloseable {

    private final String url;
    private final String peerId;
    private final Supplier<List<String>> candidatesSupplier;
    private final Supplier<List<FileEntry>> filesSupplier;
    private final long heartbeatMs;

    private final HttpClient http = HttpClient.newHttpClient();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "signaling-client");
        thread.setDaemon(true);
        return thread;
    });
    private final ObjectMapper mapper = ProtocolCodec.mapper();
    private final Map<String, CompletableFuture<JsonNode>> pending = new ConcurrentHashMap<>();
    private final AtomicBoolean connecting = new AtomicBoolean();
    private final AtomicBoolean reconnectScheduled = new AtomicBoolean();
    private final Object sendLock = new Object();

    private volatile WebSocket ws;
    private volatile boolean running;
    private volatile long backoffMs = 500;
    private volatile int score;
    private volatile CompletableFuture<RegisterOk> registeredFuture = new CompletableFuture<>();
    private volatile Consumer<Candidates> candidatesListener = candidates -> {
    };

    public SignalingClient(String url, String peerId,
                           Supplier<List<String>> candidatesSupplier,
                           Supplier<List<FileEntry>> filesSupplier,
                           long heartbeatMs) {
        this.url = url;
        this.peerId = peerId;
        this.candidatesSupplier = candidatesSupplier;
        this.filesSupplier = filesSupplier;
        this.heartbeatMs = heartbeatMs;
    }

    // ─────────── 生命周期 ───────────

    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        scheduler.scheduleWithFixedDelay(this::heartbeat, heartbeatMs, heartbeatMs, TimeUnit.MILLISECONDS);
        connectAsync();
    }

    @Override
    public synchronized void close() {
        running = false;
        scheduler.shutdownNow();
        WebSocket socket = ws;
        ws = null;
        if (socket != null) {
            try {
                socket.sendClose(WebSocket.NORMAL_CLOSURE, "bye").join();
            } catch (RuntimeException ignored) {
                // 已断开
            }
        }
        failPending("client closed");
    }

    private void connectAsync() {
        if (!running || !connecting.compareAndSet(false, true)) {
            return;
        }
        http.newWebSocketBuilder()
                .buildAsync(URI.create(url), new Listener())
                .whenComplete((socket, error) -> {
                    connecting.set(false);
                    if (error != null) {
                        scheduleReconnect();
                    }
                });
    }

    private void scheduleReconnect() {
        if (!running || !reconnectScheduled.compareAndSet(false, true)) {
            return;
        }
        long delay = backoffMs;
        backoffMs = Math.min(backoffMs * 2, 30_000);
        scheduler.schedule(() -> {
            reconnectScheduled.set(false);
            connectAsync();
        }, delay, TimeUnit.MILLISECONDS);
    }

    private void heartbeat() {
        if (ws == null) {
            return;
        }
        try {
            sendRaw(MsgType.HEARTBEAT, null, null);
        } catch (RuntimeException ignored) {
            // 断线由 onClose/onError 驱动重连
        }
    }

    // ─────────── 业务 API ───────────

    public CompletableFuture<SearchResult> search(String keyword, String fileId) {
        return request(MsgType.SEARCH, new Search(keyword, fileId), SearchResult.class);
    }

    public CompletableFuture<FileMetaResult> fileMeta(String fileId) {
        return request(MsgType.FILE_META, new FileMeta(fileId), FileMetaResult.class);
    }

    public void connectRequest(String targetPeerId, String fileId) {
        sendRaw(MsgType.CONNECT_REQUEST, null, new ConnectRequest(targetPeerId, fileId));
    }

    public void connectResult(String sessionId, String result, int costMs) {
        sendRaw(MsgType.CONNECT_RESULT, null, new ConnectResult(sessionId, result, costMs));
    }

    public void creditReport(String uploaderPeerId, String fileId, int chunks, long bytes) {
        sendRaw(MsgType.CREDIT_REPORT, null, new CreditReport(uploaderPeerId, fileId, chunks, bytes));
    }

    public void fileUpdate(List<FileEntry> add, List<String> remove) {
        sendRaw(MsgType.FILE_UPDATE, null, new FileUpdate(add, remove));
    }

    public void setCandidatesListener(Consumer<Candidates> listener) {
        this.candidatesListener = listener;
    }

    public int score() {
        return score;
    }

    public String peerId() {
        return peerId;
    }

    public boolean isConnected() {
        return ws != null;
    }

    /** 当前连接上的注册结果；断线后会被替换为新 future。 */
    public CompletableFuture<RegisterOk> whenRegistered() {
        return registeredFuture;
    }

    // ─────────── 收发 ───────────

    private <T> CompletableFuture<T> request(String type, Object payload, Class<T> resultType) {
        String reqId = UUID.randomUUID().toString();
        CompletableFuture<JsonNode> raw = new CompletableFuture<>();
        pending.put(reqId, raw);
        raw.orTimeout(5, TimeUnit.SECONDS).whenComplete((node, error) -> pending.remove(reqId));
        try {
            sendRaw(type, reqId, payload);
        } catch (RuntimeException e) {
            pending.remove(reqId);
            raw.completeExceptionally(e);
        }
        return raw.thenApply(node -> decode(node, resultType));
    }

    private <T> T decode(JsonNode node, Class<T> resultType) {
        try {
            return mapper.treeToValue(node, resultType);
        } catch (JsonProcessingException e) {
            throw new CompletionException(e);
        }
    }

    private void sendRaw(String type, String reqId, Object payload) {
        WebSocket socket = ws;
        if (socket == null) {
            throw new SignalingException("NOT_CONNECTED", "signaling not connected");
        }
        String text = ProtocolCodec.encode(type, reqId, payload);
        synchronized (sendLock) {
            try {
                // java.net.http.WebSocket 同一时刻只允许一个未完成的发送
                socket.sendText(text, true).join();
            } catch (RuntimeException e) {
                throw new SignalingException("SEND_FAILED", String.valueOf(e.getMessage()));
            }
        }
    }

    private void sendRegister() {
        try {
            sendRaw(MsgType.REGISTER, null,
                    new Register(1, peerId, candidatesSupplier.get(), filesSupplier.get()));
        } catch (RuntimeException ignored) {
            // 连接已断则等重连
        }
    }

    private void handleMessage(String json) {
        try {
            JsonNode root = mapper.readTree(json);
            String type = root.path("type").asText("");
            JsonNode payload = root.path("payload");
            String reqId = root.hasNonNull("reqId") ? root.get("reqId").asText() : null;

            switch (type) {
                case MsgType.REGISTER_OK -> {
                    RegisterOk ok = mapper.treeToValue(payload, RegisterOk.class);
                    score = ok.score();
                    registeredFuture.complete(ok);
                }
                case MsgType.CANDIDATES ->
                        candidatesListener.accept(mapper.treeToValue(payload, Candidates.class));
                case MsgType.ERROR -> {
                    ErrorMsg error = mapper.treeToValue(payload, ErrorMsg.class);
                    if (reqId != null) {
                        CompletableFuture<JsonNode> future = pending.remove(reqId);
                        if (future != null) {
                            future.completeExceptionally(
                                    new SignalingException(error.code(), error.message()));
                        }
                    }
                }
                case MsgType.SEARCH_RESULT, MsgType.FILE_META_RESULT -> {
                    if (reqId != null) {
                        CompletableFuture<JsonNode> future = pending.remove(reqId);
                        if (future != null) {
                            future.complete(payload);
                        }
                    }
                }
                default -> {
                    // 其他推送由上层按需订阅
                }
            }
        } catch (JsonProcessingException ignored) {
            // 畸形消息丢弃
        }
    }

    private void failPending(String reason) {
        SignalingException error = new SignalingException("NOT_CONNECTED", reason);
        for (String reqId : List.copyOf(pending.keySet())) {
            CompletableFuture<JsonNode> future = pending.remove(reqId);
            if (future != null) {
                future.completeExceptionally(error);
            }
        }
    }

    /** 每个连接一个 Listener；断线时重置注册 future 并调度重连。 */
    private final class Listener implements WebSocket.Listener {

        private final StringBuilder partial = new StringBuilder();

        @Override
        public void onOpen(WebSocket socket) {
            ws = socket;
            backoffMs = 500;
            socket.request(1);
            // 不在回调线程里阻塞发送，交给调度器
            scheduler.schedule(SignalingClient.this::sendRegister, 0, TimeUnit.MILLISECONDS);
        }

        @Override
        public CompletionStage<?> onText(WebSocket socket, CharSequence data, boolean last) {
            partial.append(data);
            if (last) {
                String message = partial.toString();
                partial.setLength(0);
                handleMessage(message);
            }
            socket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket socket, int statusCode, String reason) {
            ws = null;
            registeredFuture = new CompletableFuture<>();
            failPending("connection closed");
            scheduleReconnect();
            return null;
        }

        @Override
        public void onError(WebSocket socket, Throwable error) {
            ws = null;
            registeredFuture = new CompletableFuture<>();
            failPending("connection error");
            scheduleReconnect();
        }
    }
}
