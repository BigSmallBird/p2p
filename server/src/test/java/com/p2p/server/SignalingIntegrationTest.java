package com.p2p.server;

import com.fasterxml.jackson.databind.JsonNode;
import com.p2p.protocol.Messages.ConnectRequest;
import com.p2p.protocol.Messages.ConnectResult;
import com.p2p.protocol.Messages.CreditReport;
import com.p2p.protocol.Messages.FileEntry;
import com.p2p.protocol.Messages.FileMeta;
import com.p2p.protocol.Messages.FileUpdate;
import com.p2p.protocol.Messages.Register;
import com.p2p.protocol.Messages.Search;
import com.p2p.protocol.MsgType;
import com.p2p.protocol.ProtocolCodec;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.web.socket.CloseStatus;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;
import org.springframework.web.socket.client.standard.StandardWebSocketClient;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 信令服务集成测试：真实启动 Tomcat + WebSocket 端点，用 WS 客户端驱动。
 * 超时参数调快，每个用例重建上下文，保证状态隔离。
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "p2p.heartbeat-timeout-ms=1000",
        "p2p.heartbeat-scan-ms=100",
        "p2p.register-timeout-ms=1500",
        "p2p.relay-addr=127.0.0.1:9000",
        "p2p.stun-enabled=false"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class SignalingIntegrationTest {

    static final String PEER_A = "11111111-1111-1111-1111-111111111111";
    static final String PEER_B = "22222222-2222-2222-2222-222222222222";
    static final String PEER_C = "33333333-3333-3333-3333-333333333333";

    @LocalServerPort
    int port;

    @Autowired
    TestRestTemplate rest;

    // ───────────────────── 测试数据 ─────────────────────

    static FileEntry movie() {
        List<String> hashes = IntStream.rangeClosed(1, 4)
                .mapToObj(i -> String.format("%064x", i))
                .toList();
        return new FileEntry("f".repeat(64), "movie.mp4", 1000, 256, 4, hashes);
    }

    static Register register(String peerId, String addr, List<FileEntry> files) {
        return new Register(1, peerId, List.of(addr), files);
    }

    // ───────────────────── 用例 ─────────────────────

    @Test
    void registerThenSearchAndFetchMeta() throws Exception {
        try (TestClient a = TestClient.connect(port); TestClient b = TestClient.connect(port)) {
            a.send(MsgType.REGISTER, null, register(PEER_A, "192.168.1.10:40001", List.of(movie())));
            assertThat(a.await(MsgType.REGISTER_OK).path("payload").path("score").asInt()).isZero();

            b.send(MsgType.REGISTER, null, register(PEER_B, "10.0.0.2:40002", List.of()));
            b.await(MsgType.REGISTER_OK);

            b.send(MsgType.SEARCH, "r-1", new Search("movie", null));
            JsonNode result = b.await(MsgType.SEARCH_RESULT);
            assertThat(result.path("reqId").asText()).isEqualTo("r-1");

            JsonNode files = result.path("payload").path("files");
            assertThat(files.size()).isEqualTo(1);
            assertThat(files.get(0).path("fileId").asText()).isEqualTo(movie().fileId());
            assertThat(files.get(0).path("name").asText()).isEqualTo("movie.mp4");

            JsonNode holders = files.get(0).path("holders");
            assertThat(holders.size()).isEqualTo(1);
            assertThat(holders.get(0).path("peerId").asText()).isEqualTo(PEER_A);

            b.send(MsgType.FILE_META, "m-1", new FileMeta(movie().fileId()));
            JsonNode meta = b.await(MsgType.FILE_META_RESULT);
            assertThat(meta.path("payload").path("file").path("chunkHashes").size()).isEqualTo(4);
        }
    }

    @Test
    void badRegisterIsRejectedThenValidSucceeds() throws Exception {
        try (TestClient c = TestClient.connect(port)) {
            FileEntry broken = new FileEntry("f".repeat(64), "x.bin", 1000, 256, 4,
                    List.of("a".repeat(64)));
            c.send(MsgType.REGISTER, null, register(PEER_C, "1.1.1.1:1", List.of(broken)));
            assertThat(c.await(MsgType.ERROR).path("payload").path("code").asText())
                    .isEqualTo("BAD_REQUEST");

            c.send(MsgType.REGISTER, null, register(PEER_C, "1.1.1.1:1", List.of(movie())));
            c.await(MsgType.REGISTER_OK);
        }
    }

    @Test
    void unsupportedProtoGetsErrorAndClose() throws Exception {
        try (TestClient c = TestClient.connect(port)) {
            c.send(MsgType.REGISTER, null,
                    new Register(2, PEER_C, List.of("1.1.1.1:1"), List.of(movie())));
            assertThat(c.await(MsgType.ERROR).path("payload").path("code").asText())
                    .isEqualTo("UNSUPPORTED_VERSION");
            assertThat(c.closeCode.get(3, TimeUnit.SECONDS)).isEqualTo(4002);
        }
    }

    @Test
    void duplicatePeerIdKicksOldConnection() throws Exception {
        try (TestClient a1 = TestClient.connect(port); TestClient a2 = TestClient.connect(port)) {
            a1.send(MsgType.REGISTER, null, register(PEER_A, "1.1.1.1:1", List.of()));
            a1.await(MsgType.REGISTER_OK);

            a2.send(MsgType.REGISTER, null, register(PEER_A, "2.2.2.2:2", List.of()));
            a2.await(MsgType.REGISTER_OK);

            assertThat(a1.closeCode.get(3, TimeUnit.SECONDS)).isEqualTo(4001);
        }
    }

    @Test
    void connectRequestDistributesCandidatesAndStatsWork() throws Exception {
        try (TestClient a = TestClient.connect(port); TestClient b = TestClient.connect(port)) {
            a.send(MsgType.REGISTER, null, register(PEER_A, "192.168.1.10:40001", List.of(movie())));
            a.await(MsgType.REGISTER_OK);
            b.send(MsgType.REGISTER, null, register(PEER_B, "10.0.0.2:40002", List.of()));
            b.await(MsgType.REGISTER_OK);

            a.send(MsgType.CONNECT_REQUEST, "c-1", new ConnectRequest(PEER_B, movie().fileId()));

            JsonNode toA = a.await(MsgType.CANDIDATES).path("payload");
            assertThat(toA.path("peerId").asText()).isEqualTo(PEER_B);
            assertThat(toA.path("candidates").get(0).asText()).isEqualTo("10.0.0.2:40002");
            assertThat(toA.path("relayAddr").asText()).isEqualTo("127.0.0.1:9000");
            String sessionId = toA.path("sessionId").asText();

            JsonNode toB = b.await(MsgType.CANDIDATES).path("payload");
            assertThat(toB.path("peerId").asText()).isEqualTo(PEER_A);
            assertThat(toB.path("candidates").get(0).asText()).isEqualTo("192.168.1.10:40001");

            a.send(MsgType.CONNECT_RESULT, null, new ConnectResult(sessionId, "P2P", 321));

            awaitStat("onlinePeers", 2);
            awaitStat("p2pSessions", 1);

            a.send(MsgType.CONNECT_REQUEST, "c-2",
                    new ConnectRequest("99999999-9999-9999-9999-999999999999", null));
            assertThat(a.await(MsgType.ERROR).path("payload").path("code").asText())
                    .isEqualTo("PEER_NOT_FOUND");
        }
    }

    @Test
    void creditReportChangesHolderOrdering() throws Exception {
        try (TestClient a = TestClient.connect(port); TestClient b = TestClient.connect(port)) {
            a.send(MsgType.REGISTER, null, register(PEER_A, "1.1.1.1:1", List.of(movie())));
            a.await(MsgType.REGISTER_OK);
            b.send(MsgType.REGISTER, null, register(PEER_B, "2.2.2.2:2", List.of(movie())));
            b.await(MsgType.REGISTER_OK);

            a.send(MsgType.SEARCH, "r-1", new Search("movie", null));
            JsonNode holders = a.await(MsgType.SEARCH_RESULT)
                    .path("payload").path("files").get(0).path("holders");
            assertThat(holders.size()).isEqualTo(2);
            assertThat(holders.get(0).path("peerId").asText()).isEqualTo(PEER_A);

            a.send(MsgType.CREDIT_REPORT, null,
                    new CreditReport(PEER_B, movie().fileId(), 5, 5120));

            JsonNode updated = searchUntil(a, node -> {
                JsonNode files = node.path("payload").path("files");
                if (files.isEmpty()) {
                    return false;
                }
                JsonNode list = files.get(0).path("holders");
                return !list.isEmpty() && PEER_B.equals(list.get(0).path("peerId").asText());
            });
            assertThat(updated.path("payload").path("files").get(0)
                    .path("holders").get(0).path("score").asInt()).isEqualTo(5);
        }
    }

    @Test
    void fileUpdateRemovesFromIndex() throws Exception {
        try (TestClient a = TestClient.connect(port); TestClient b = TestClient.connect(port)) {
            a.send(MsgType.REGISTER, null, register(PEER_A, "1.1.1.1:1", List.of(movie())));
            a.await(MsgType.REGISTER_OK);
            b.send(MsgType.REGISTER, null, register(PEER_B, "2.2.2.2:2", List.of()));
            b.await(MsgType.REGISTER_OK);

            b.send(MsgType.SEARCH, "r-1", new Search("movie", null));
            assertThat(b.await(MsgType.SEARCH_RESULT)
                    .path("payload").path("files").size()).isEqualTo(1);

            a.send(MsgType.FILE_UPDATE, null,
                    new FileUpdate(List.of(), List.of(movie().fileId())));

            searchUntil(b, node -> node.path("payload").path("files").isEmpty());
        }
    }

    @Test
    void heartbeatTimeoutOfflinesPeerButKeepsScore() throws Exception {
        try (TestClient a = TestClient.connect(port); TestClient b = TestClient.connect(port)) {
            a.send(MsgType.REGISTER, null, register(PEER_A, "1.1.1.1:1", List.of(movie())));
            a.await(MsgType.REGISTER_OK);
            b.send(MsgType.REGISTER, null, register(PEER_B, "2.2.2.2:2", List.of()));
            b.await(MsgType.REGISTER_OK);

            b.send(MsgType.CREDIT_REPORT, null,
                    new CreditReport(PEER_A, movie().fileId(), 3, 3072));

            // A 停止发消息；B 用持续搜索保活，等待 A 被摘除
            searchUntil(b, node -> node.path("payload").path("files").isEmpty());
            assertThat(a.closeCode.get(5, TimeUnit.SECONDS)).isEqualTo(4004);

            // 重连注册：积分保留
            try (TestClient a2 = TestClient.connect(port)) {
                a2.send(MsgType.REGISTER, null, register(PEER_A, "3.3.3.3:3", List.of()));
                assertThat(a2.await(MsgType.REGISTER_OK).path("payload").path("score").asInt())
                        .isEqualTo(3);
            }
        }
    }

    // ───────────────────── 工具 ─────────────────────

    private JsonNode searchUntil(TestClient client, Predicate<JsonNode> condition) throws Exception {
        long deadline = System.currentTimeMillis() + 3_000;
        JsonNode last = null;
        while (System.currentTimeMillis() < deadline) {
            client.send(MsgType.SEARCH, "r", new Search("movie", null));
            last = client.await(MsgType.SEARCH_RESULT);
            if (condition.test(last)) {
                return last;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("search condition not met; last=" + last);
    }

    private void awaitStat(String key, long expected) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 3_000;
        while (System.currentTimeMillis() < deadline) {
            Map<?, ?> stats = rest.getForObject("/api/stats", Map.class);
            Object value = stats.get(key);
            if (value instanceof Number number && number.longValue() == expected) {
                return;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("stat '" + key + "' never reached " + expected);
    }

    /** 极简 WebSocket 测试客户端：收消息进队列，可按 type 等待。 */
    static final class TestClient extends TextWebSocketHandler implements AutoCloseable {

        final BlockingQueue<JsonNode> inbox = new LinkedBlockingQueue<>();
        final CompletableFuture<Integer> closeCode = new CompletableFuture<>();
        private WebSocketSession session;

        static TestClient connect(int port) throws Exception {
            TestClient client = new TestClient();
            client.session = new StandardWebSocketClient()
                    .execute(client, "ws://127.0.0.1:" + port + "/ws")
                    .get(5, TimeUnit.SECONDS);
            return client;
        }

        @Override
        protected void handleTextMessage(WebSocketSession session, TextMessage message) throws Exception {
            inbox.add(ProtocolCodec.read(message.getPayload()));
        }

        @Override
        public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
            closeCode.complete(status.getCode());
        }

        void send(String type, String reqId, Object payload) throws IOException {
            session.sendMessage(new TextMessage(ProtocolCodec.encode(type, reqId, payload)));
        }

        JsonNode await(String type) throws InterruptedException {
            long deadline = System.currentTimeMillis() + 3_000;
            List<JsonNode> skipped = new ArrayList<>();
            try {
                while (System.currentTimeMillis() < deadline) {
                    JsonNode node = inbox.poll(deadline - System.currentTimeMillis(),
                            TimeUnit.MILLISECONDS);
                    if (node == null) {
                        break;
                    }
                    if (type.equals(node.path("type").asText())) {
                        return node;
                    }
                    skipped.add(node);
                }
            } finally {
                inbox.addAll(skipped);
            }
            throw new AssertionError("timeout waiting for " + type);
        }

        @Override
        public void close() {
            try {
                if (session != null && session.isOpen()) {
                    session.close(new CloseStatus(1000, "bye"));
                }
            } catch (IOException ignored) {
                // already closed
            }
        }
    }
}
