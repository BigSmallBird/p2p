package com.p2p.peer.net;

import com.p2p.protocol.Messages.FileEntry;
import com.p2p.server.SignalingApplication;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;

import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * 端到端：在测试里启动真实信令服务，用两个 SignalingClient 驱动。
 */
@SpringBootTest(classes = SignalingApplication.class,
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "p2p.heartbeat-timeout-ms=1200",
                "p2p.heartbeat-scan-ms=100",
                "p2p.relay-addr=127.0.0.1:9000",
                "p2p.stun-enabled=false"
        })
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class SignalingClientIntegrationTest {

    static final String PEER_A = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    static final String PEER_B = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";

    @LocalServerPort
    int port;

    static FileEntry movie() {
        List<String> hashes = IntStream.rangeClosed(1, 4)
                .mapToObj(i -> String.format("%064x", i))
                .toList();
        return new FileEntry("f".repeat(64), "movie.mp4", 1000, 256, 4, hashes);
    }

    @Test
    void twoPeersRegisterSearchAndStayAliveByHeartbeat() throws Exception {
        SignalingClient a = client(PEER_A, "127.0.0.1:50001", List.of(movie()));
        SignalingClient b = client(PEER_B, "127.0.0.1:50002", List.of());
        try {
            a.start();
            b.start();
            a.whenRegistered().get(5, TimeUnit.SECONDS);
            b.whenRegistered().get(5, TimeUnit.SECONDS);

            var result = b.search("movie", null).get(3, TimeUnit.SECONDS);
            assertThat(result.files()).hasSize(1);
            assertThat(result.files().get(0).fileId()).isEqualTo(movie().fileId());
            assertThat(result.files().get(0).holders().get(0).peerId()).isEqualTo(PEER_A);
            assertThat(result.files().get(0).holders().get(0).score()).isZero();

            var meta = b.fileMeta(movie().fileId()).get(3, TimeUnit.SECONDS);
            assertThat(meta.file().chunkHashes()).hasSize(4);

            // 心跳 200ms << 服务器 1200ms 超时：空闲 2 秒后仍在线可检索
            Thread.sleep(2_000);
            var again = b.search("movie", null).get(3, TimeUnit.SECONDS);
            assertThat(again.files()).hasSize(1);
            assertThat(again.files().get(0).holders())
                    .extracting(holder -> holder.peerId())
                    .contains(PEER_A);
        } finally {
            a.close();
            b.close();
        }
    }

    @Test
    void errorResponseCompletesFutureExceptionally() throws Exception {
        SignalingClient b = client(PEER_B, "127.0.0.1:50002", List.of());
        try {
            b.start();
            b.whenRegistered().get(5, TimeUnit.SECONDS);

            try {
                b.fileMeta("0".repeat(64)).get(3, TimeUnit.SECONDS);
                fail("expected FILE_NOT_FOUND");
            } catch (ExecutionException e) {
                assertThat(e.getCause()).isInstanceOf(SignalingException.class);
                assertThat(((SignalingException) e.getCause()).code()).isEqualTo("FILE_NOT_FOUND");
            }
        } finally {
            b.close();
        }
    }

    @Test
    void fileUpdateIsReflectedInSearch() throws Exception {
        SignalingClient a = client(PEER_A, "127.0.0.1:50001", List.of(movie()));
        SignalingClient b = client(PEER_B, "127.0.0.1:50002", List.of());
        try {
            a.start();
            b.start();
            a.whenRegistered().get(5, TimeUnit.SECONDS);
            b.whenRegistered().get(5, TimeUnit.SECONDS);

            assertThat(b.search("movie", null).get(3, TimeUnit.SECONDS).files()).hasSize(1);

            a.fileUpdate(List.of(), List.of(movie().fileId()));

            long deadline = System.currentTimeMillis() + 3_000;
            int files = -1;
            while (System.currentTimeMillis() < deadline) {
                files = b.search("movie", null).get(3, TimeUnit.SECONDS).files().size();
                if (files == 0) {
                    break;
                }
                Thread.sleep(50);
            }
            assertThat(files).isZero();
        } finally {
            a.close();
            b.close();
        }
    }

    private SignalingClient client(String peerId, String candidate, List<FileEntry> files) {
        return new SignalingClient("ws://127.0.0.1:" + port + "/ws", peerId,
                () -> List.of(candidate), () -> files, 200);
    }
}
