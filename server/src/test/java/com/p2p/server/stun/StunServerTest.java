package com.p2p.server.stun;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class StunServerTest {

    StunServer stun;
    DatagramSocket client;

    @BeforeEach
    void setUp() throws Exception {
        stun = new StunServer(0);
        stun.start();
        client = new DatagramSocket();
        client.setSoTimeout(700);
    }

    @AfterEach
    void tearDown() {
        client.close();
        stun.close();
    }

    @Test
    void reportsObservedAddressAndEchoesNonce() throws Exception {
        send("PING abc123");
        assertThat(receive())
                .isEqualTo("MAPPED 127.0.0.1:" + client.getLocalPort() + " abc123");
        assertThat(stun.queries()).isEqualTo(1);
    }

    @Test
    void worksWithoutNonce() throws Exception {
        send("PING");
        assertThat(receive()).isEqualTo("MAPPED 127.0.0.1:" + client.getLocalPort());
    }

    @Test
    void ignoresNonPingTraffic() {
        assertThatThrownBy(() -> {
            send("HELLO");
            receive();
        }).isInstanceOf(SocketTimeoutException.class);
        assertThat(stun.queries()).isZero();
    }

    @Test
    void ignoresInvalidNonce() {
        assertThatThrownBy(() -> {
            send("PING bad nonce");
            receive();
        }).isInstanceOf(SocketTimeoutException.class);
        assertThat(stun.queries()).isZero();
    }

    private void send(String text) throws Exception {
        byte[] data = text.getBytes(StandardCharsets.UTF_8);
        client.send(new DatagramPacket(data, data.length,
                new InetSocketAddress("127.0.0.1", stun.port())));
    }

    private String receive() throws Exception {
        byte[] buffer = new byte[512];
        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
        client.receive(packet);
        return new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8);
    }
}
