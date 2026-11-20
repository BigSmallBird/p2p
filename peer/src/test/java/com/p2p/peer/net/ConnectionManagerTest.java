package com.p2p.peer.net;

import com.p2p.relay.RelayServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 连接层集成测试：真实 UDP 回环 + 真实中继进程内服务。
 */
class ConnectionManagerTest {

    static final String PEER_A = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    static final String PEER_B = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
    static final byte[] FILE_ID = new byte[32];

    @Test
    void punchesDirectlyBetweenLoopbackPeers() throws Exception {
        LocalUdp udpA = new LocalUdp(0);
        LocalUdp udpB = new LocalUdp(0);
        TestListener listenerA = new TestListener();
        TestListener listenerB = new TestListener();

        ConnectionManager.Timings timings = new ConnectionManager.Timings();
        timings.punchIntervalMs = 50;
        timings.punchTimeoutMs = 5_000;

        ConnectionManager a = new ConnectionManager(udpA, PEER_A, timings, listenerA);
        ConnectionManager b = new ConnectionManager(udpB, PEER_B, timings, listenerB);
        try {
            a.start();
            b.start();
            UUID room = UUID.randomUUID();
            InetSocketAddress noRelay = new InetSocketAddress("127.0.0.1", 9);

            var futureA = a.connect(PEER_B, room,
                    List.of("127.0.0.1:" + udpB.port()), noRelay);
            var futureB = b.connect(PEER_A, room,
                    List.of("127.0.0.1:" + udpA.port()), noRelay);

            assertThat(futureA.get(5, TimeUnit.SECONDS)).isEqualTo("DIRECT");
            assertThat(futureB.get(5, TimeUnit.SECONDS)).isEqualTo("DIRECT");

            a.send(PEER_B, DataProtocol.chunkReq(FILE_ID, 7));
            DataProtocol.Packet received = listenerB.packets.poll(3, TimeUnit.SECONDS);
            assertThat(received).isNotNull();
            assertThat(received.type()).isEqualTo(DataProtocol.CHUNK_REQ);
            assertThat(received.chunkIndex()).isEqualTo(7);
            assertThat(listenerB.lastPeer).isEqualTo(PEER_A);
        } finally {
            a.close();
            b.close();
            udpA.close();
            udpB.close();
        }
    }

    @Test
    void fallsBackToRelayWhenPunchingFails() throws Exception {
        RelayServer relay = new RelayServer(0, 120_000, 5_000);
        relay.start();
        LocalUdp udpA = new LocalUdp(0);
        LocalUdp udpB = new LocalUdp(0);
        TestListener listenerA = new TestListener();
        TestListener listenerB = new TestListener();

        ConnectionManager.Timings timings = new ConnectionManager.Timings();
        timings.punchIntervalMs = 50;
        timings.punchTimeoutMs = 300;
        timings.attachIntervalMs = 100;
        timings.attachTimeoutMs = 5_000;

        ConnectionManager a = new ConnectionManager(udpA, PEER_A, timings, listenerA);
        ConnectionManager b = new ConnectionManager(udpB, PEER_B, timings, listenerB);
        try {
            a.start();
            b.start();
            UUID room = UUID.randomUUID();
            InetSocketAddress relayAddr = new InetSocketAddress("127.0.0.1", relay.port());

            var futureA = a.connect(PEER_B, room, List.of("127.0.0.1:9"), relayAddr);
            var futureB = b.connect(PEER_A, room, List.of("127.0.0.1:9"), relayAddr);

            assertThat(futureA.get(8, TimeUnit.SECONDS)).isEqualTo("RELAY");
            assertThat(futureB.get(8, TimeUnit.SECONDS)).isEqualTo("RELAY");

            a.send(PEER_B, DataProtocol.chunkReq(FILE_ID, 3));
            DataProtocol.Packet received = listenerB.packets.poll(3, TimeUnit.SECONDS);
            assertThat(received).isNotNull();
            assertThat(received.type()).isEqualTo(DataProtocol.CHUNK_REQ);
            assertThat(received.chunkIndex()).isEqualTo(3);
            assertThat(listenerB.lastPeer).isEqualTo(PEER_A);
        } finally {
            a.close();
            b.close();
            udpA.close();
            udpB.close();
            relay.close();
        }
    }

    static final class TestListener implements ConnectionManager.Listener {
        final BlockingQueue<DataProtocol.Packet> packets = new LinkedBlockingQueue<>();
        volatile String lastPeer;

        @Override
        public void onConnected(String peerId, String mode, long costMs) {
        }

        @Override
        public void onFailed(String peerId, String reason) {
        }

        @Override
        public void onPacket(String peerId, DataProtocol.Packet packet) {
            lastPeer = peerId;
            packets.add(packet);
        }
    }
}
