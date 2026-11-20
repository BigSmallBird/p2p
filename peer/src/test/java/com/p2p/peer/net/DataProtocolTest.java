package com.p2p.peer.net;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

class DataProtocolTest {

    static final byte[] FILE_ID = new byte[32];

    @Test
    void punchRoundTrip() {
        byte[] encoded = DataProtocol.punch(DataProtocol.PUNCH, "peer-a");
        DataProtocol.Packet packet = DataProtocol.parse(encoded, encoded.length);

        assertThat(packet).isNotNull();
        assertThat(packet.type()).isEqualTo(DataProtocol.PUNCH);
        assertThat(packet.peerId()).isEqualTo("peer-a");
    }

    @Test
    void chunkRequestRoundTrip() {
        byte[] encoded = DataProtocol.chunkReq(FILE_ID, 42);
        DataProtocol.Packet packet = DataProtocol.parse(encoded, encoded.length);

        assertThat(packet).isNotNull();
        assertThat(packet.type()).isEqualTo(DataProtocol.CHUNK_REQ);
        assertThat(packet.chunkIndex()).isEqualTo(42);
        assertThat(packet.fileId()).containsExactly(FILE_ID);
    }

    @Test
    void dataRoundTrip() {
        byte[] payload = "hello-fragment".getBytes(StandardCharsets.UTF_8);
        byte[] encoded = DataProtocol.data(FILE_ID, 5, 3, 12, payload);
        DataProtocol.Packet packet = DataProtocol.parse(encoded, encoded.length);

        assertThat(packet).isNotNull();
        assertThat(packet.type()).isEqualTo(DataProtocol.DATA);
        assertThat(packet.chunkIndex()).isEqualTo(5);
        assertThat(packet.fragIndex()).isEqualTo(3);
        assertThat(packet.fragCount()).isEqualTo(12);
        assertThat(packet.payload()).containsExactly(payload);
    }

    @Test
    void nackRoundTrip() {
        byte[] mask = new byte[]{(byte) 0b1010_0000};
        byte[] encoded = DataProtocol.chunkNack(FILE_ID, 2, mask);
        DataProtocol.Packet packet = DataProtocol.parse(encoded, encoded.length);

        assertThat(packet).isNotNull();
        assertThat(packet.type()).isEqualTo(DataProtocol.CHUNK_NACK);
        assertThat(packet.chunkIndex()).isEqualTo(2);
        assertThat(packet.missingMask()).containsExactly(mask);
    }

    @Test
    void rejectsGarbage() {
        assertThat(DataProtocol.parse(new byte[]{1, 2, 3, 4}, 4)).isNull();

        byte[] wrongMagic = DataProtocol.punch(DataProtocol.PUNCH, "x");
        wrongMagic[0] = 'X';
        assertThat(DataProtocol.parse(wrongMagic, wrongMagic.length)).isNull();
    }
}
