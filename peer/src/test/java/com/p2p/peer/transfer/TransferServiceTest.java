package com.p2p.peer.transfer;

import com.p2p.peer.files.FileIndexer;
import com.p2p.peer.net.ConnectionManager;
import com.p2p.peer.net.DataProtocol;
import com.p2p.peer.net.LocalUdp;
import com.p2p.protocol.Messages.FileEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 端到端传输测试：两个连接管理器（回环直连）+ 两个传输引擎，
 * 完整走一遍 CHUNK_REQ → DATA 分片 → 校验 → CHUNK_ACK → .part 落盘 → 原子改名。
 */
class TransferServiceTest {

    static final String PEER_A = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    static final String PEER_B = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";

    @TempDir
    Path dir;

    @Test
    void downloadsFileAcrossDirectConnection() throws Exception {
        Path shared = Files.createDirectory(dir.resolve("shared"));
        byte[] content = new byte[600_000];
        new Random(7).nextBytes(content);
        Path source = shared.resolve("big.bin");
        Files.write(source, content);
        FileEntry entry = FileIndexer.index(source, 256 * 1024);
        assertThat(entry.chunkCount()).isEqualTo(3);

        LocalUdp udpA = new LocalUdp(0);
        LocalUdp udpB = new LocalUdp(0);
        AtomicReference<TransferService> transferA = new AtomicReference<>();
        AtomicReference<TransferService> transferB = new AtomicReference<>();

        ConnectionManager.Timings timings = new ConnectionManager.Timings();
        timings.punchIntervalMs = 50;
        timings.punchTimeoutMs = 5_000;

        ConnectionManager managerA = new ConnectionManager(udpA, PEER_A, timings,
                new ForwardingListener(transferA));
        ConnectionManager managerB = new ConnectionManager(udpB, PEER_B, timings,
                new ForwardingListener(transferB));
        try {
            managerA.start();
            managerB.start();

            TransferService serviceA = new TransferService(managerA,
                    id -> id.equals(entry.fileId())
                            ? new FileIndexer.IndexedFile(entry, source) : null,
                    (uploader, fileId, chunks, bytes) -> {
                    });
            java.util.List<String> creditReports = new java.util.concurrent.CopyOnWriteArrayList<>();
            TransferService serviceB = new TransferService(managerB, id -> null,
                    (uploader, fileId, chunks, bytes) ->
                            creditReports.add(uploader + "|" + fileId + "|" + chunks + "|" + bytes));
            transferA.set(serviceA);
            transferB.set(serviceB);

            UUID room = UUID.randomUUID();
            InetSocketAddress noRelay = new InetSocketAddress("127.0.0.1", 9);
            assertThat(managerA.connect(PEER_B, room,
                    List.of("127.0.0.1:" + udpB.port()), noRelay)
                    .get(5, TimeUnit.SECONDS)).isEqualTo("DIRECT");
            assertThat(managerB.connect(PEER_A, room,
                    List.of("127.0.0.1:" + udpA.port()), noRelay)
                    .get(5, TimeUnit.SECONDS)).isEqualTo("DIRECT");

            Path downloadDir = Files.createDirectory(dir.resolve("downloads"));
            TransferService.DownloadTask task = serviceB.startDownload(
                    entry, List.of(PEER_A), downloadDir);

            long deadline = System.currentTimeMillis() + 20_000;
            while (task.status() == TransferService.DownloadTask.Status.RUNNING
                    && System.currentTimeMillis() < deadline) {
                Thread.sleep(100);
            }

            assertThat(task.status())
                    .isEqualTo(TransferService.DownloadTask.Status.COMPLETED);
            Path downloaded = downloadDir.resolve("big.bin");
            assertThat(downloaded).exists();
            assertThat(Files.readAllBytes(downloaded)).containsExactly(content);

            assertThat(creditReports).hasSize(entry.chunkCount());
            assertThat(creditReports).allMatch(report ->
                    report.startsWith(PEER_A + "|" + entry.fileId() + "|1|"));

            serviceA.close();
            serviceB.close();
        } finally {
            managerA.close();
            managerB.close();
            udpA.close();
            udpB.close();
        }
    }

    static final class ForwardingListener implements ConnectionManager.Listener {
        private final AtomicReference<TransferService> target;

        ForwardingListener(AtomicReference<TransferService> target) {
            this.target = target;
        }

        @Override
        public void onConnected(String peerId, String mode, long costMs) {
        }

        @Override
        public void onFailed(String peerId, String reason) {
        }

        @Override
        public void onPacket(String peerId, DataProtocol.Packet packet) {
            TransferService service = target.get();
            if (service != null) {
                service.onPacket(peerId, packet);
            }
        }
    }
}
