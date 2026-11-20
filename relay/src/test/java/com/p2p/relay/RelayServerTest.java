package com.p2p.relay;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 中继服务集成测试：真实 UDP 回环，验证转发、房间规则、重连与空闲回收。
 */
class RelayServerTest {

    RelayServer relay;
    TestPeer a;
    TestPeer b;
    TestPeer c;

    @BeforeEach
    void setUp() throws Exception {
        relay = new RelayServer(0, 120_000, 5_000);
        relay.start();
        a = new TestPeer(relay.port());
        b = new TestPeer(relay.port());
        c = new TestPeer(relay.port());
    }

    @AfterEach
    void tearDown() {
        a.close();
        b.close();
        c.close();
        relay.close();
    }

    @Test
    void forwardsDataBothWaysAfterBothAttach() throws Exception {
        UUID room = UUID.randomUUID();
        a.attach(room, "peer-a");
        assertThat(a.receive(2000).status()).isEqualTo(RelayProtocol.STATUS_WAITING);

        b.attach(room, "peer-b");
        assertThat(b.receive(2000).status()).isEqualTo(RelayProtocol.STATUS_READY);

        a.data(room, "hello".getBytes(StandardCharsets.UTF_8));
        Received got = b.receive(2000);
        assertThat(got.type()).isEqualTo(RelayProtocol.TYPE_DATA);
        assertThat(got.payload()).containsExactly("hello".getBytes(StandardCharsets.UTF_8));

        b.data(room, "world".getBytes(StandardCharsets.UTF_8));
        assertThat(a.receive(2000).payload())
                .containsExactly("world".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void rejectsThirdPeerInSameRoom() throws Exception {
        UUID room = UUID.randomUUID();
        a.attach(room, "peer-a");
        a.receive(2000);
        b.attach(room, "peer-b");
        b.receive(2000);

        c.attach(room, "peer-c");
        assertThat(c.receive(2000).status()).isEqualTo(RelayProtocol.STATUS_REJECTED);

        c.data(room, "intrusion".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> a.receive(400)).isInstanceOf(SocketTimeoutException.class);
        assertThat(relay.rejectedAttaches()).isEqualTo(1);
    }

    @Test
    void dropsDataUntilPeerPresent() throws Exception {
        UUID room = UUID.randomUUID();
        a.attach(room, "peer-a");
        a.receive(2000);

        a.data(room, "early".getBytes(StandardCharsets.UTF_8));

        b.attach(room, "peer-b");
        b.receive(2000);
        a.data(room, "late".getBytes(StandardCharsets.UTF_8));
        assertThat(b.receive(2000).payload())
                .containsExactly("late".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> b.receive(300)).isInstanceOf(SocketTimeoutException.class);
    }

    @Test
    void detachFreesRoomSlotForNewPeer() throws Exception {
        UUID room = UUID.randomUUID();
        a.attach(room, "peer-a");
        a.receive(2000);
        b.attach(room, "peer-b");
        b.receive(2000);

        b.detach(room);
        Received ack = attachUntilAccepted(c, room, "peer-c");
        assertThat(ack.status()).isEqualTo(RelayProtocol.STATUS_READY);

        a.data(room, "to-c".getBytes(StandardCharsets.UTF_8));
        assertThat(c.receive(2000).payload())
                .containsExactly("to-c".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void reattachWithSamePeerIdMovesAddress() throws Exception {
        UUID room = UUID.randomUUID();
        TestPeer a2 = new TestPeer(relay.port());
        try {
            a.attach(room, "peer-a");
            a.receive(2000);

            a2.attach(room, "peer-a");
            assertThat(a2.receive(2000).status()).isEqualTo(RelayProtocol.STATUS_WAITING);

            b.attach(room, "peer-b");
            b.receive(2000);

            b.data(room, "moved".getBytes(StandardCharsets.UTF_8));
            assertThat(a2.receive(2000).payload())
                    .containsExactly("moved".getBytes(StandardCharsets.UTF_8));
            assertThatThrownBy(() -> a.receive(400)).isInstanceOf(SocketTimeoutException.class);
        } finally {
            a2.close();
        }
    }

    @Test
    void idleRoomIsReclaimedAndCanBeRecreated() throws Exception {
        restartRelay(300, 100);

        UUID room = UUID.randomUUID();
        a.attach(room, "peer-a");
        a.receive(2000);
        b.attach(room, "peer-b");
        b.receive(2000);

        long deadline = System.currentTimeMillis() + 3000;
        while (relay.activeRooms() != 0 && System.currentTimeMillis() < deadline) {
            Thread.sleep(50);
        }
        assertThat(relay.activeRooms()).isZero();

        a.data(room, "stale".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> b.receive(300)).isInstanceOf(SocketTimeoutException.class);

        a.attach(room, "peer-a");
        assertThat(a.receive(2000).status()).isEqualTo(RelayProtocol.STATUS_WAITING);
    }

    @Test
    void ignoresMalformedPackets() throws Exception {
        a.sendRaw(new byte[]{1, 2, 3});
        a.sendRaw(new byte[]{'X', 'Y', 1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                11, 12, 13, 14, 15, 16, 17, 18, 19, 20});

        UUID room = UUID.randomUUID();
        a.attach(room, "peer-a");
        assertThat(a.receive(2000).status()).isEqualTo(RelayProtocol.STATUS_WAITING);
    }

    // ─────────── 工具 ───────────

    private void restartRelay(long idleMillis, long sweepMillis) throws Exception {
        a.close();
        b.close();
        c.close();
        relay.close();
        relay = new RelayServer(0, idleMillis, sweepMillis);
        relay.start();
        a = new TestPeer(relay.port());
        b = new TestPeer(relay.port());
        c = new TestPeer(relay.port());
    }

    private Received attachUntilAccepted(TestPeer peer, UUID room, String peerId) throws Exception {
        long deadline = System.currentTimeMillis() + 2000;
        while (System.currentTimeMillis() < deadline) {
            peer.attach(room, peerId);
            Received ack = peer.receive(500);
            if (ack.status() != RelayProtocol.STATUS_REJECTED) {
                return ack;
            }
            Thread.sleep(20);
        }
        throw new AssertionError("attach never accepted");
    }

    record Received(byte type, UUID roomId, byte[] payload) {
        byte status() {
            return payload[0];
        }
    }

    /** 极简 UDP 测试客户端。 */
    static final class TestPeer implements AutoCloseable {

        private final DatagramSocket socket;
        private final InetSocketAddress relay;

        TestPeer(int relayPort) throws IOException {
            socket = new DatagramSocket();
            socket.setSoTimeout(100);
            relay = new InetSocketAddress("127.0.0.1", relayPort);
        }

        void attach(UUID room, String peerId) throws IOException {
            sendRaw(RelayProtocol.packet(RelayProtocol.TYPE_ATTACH, room,
                    peerId.getBytes(StandardCharsets.UTF_8)));
        }

        void data(UUID room, byte[] payload) throws IOException {
            sendRaw(RelayProtocol.packet(RelayProtocol.TYPE_DATA, room, payload));
        }

        void detach(UUID room) throws IOException {
            sendRaw(RelayProtocol.packet(RelayProtocol.TYPE_DETACH, room, null));
        }

        void sendRaw(byte[] packet) throws IOException {
            socket.send(new DatagramPacket(packet, packet.length, relay));
        }

        Received receive(long timeoutMillis) throws IOException {
            socket.setSoTimeout((int) timeoutMillis);
            byte[] buffer = new byte[RelayProtocol.MAX_PACKET];
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            socket.receive(packet);
            byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());
            return new Received(RelayProtocol.type(data),
                    RelayProtocol.roomId(data),
                    RelayProtocol.payload(data, data.length));
        }

        @Override
        public void close() {
            socket.close();
        }
    }
}
