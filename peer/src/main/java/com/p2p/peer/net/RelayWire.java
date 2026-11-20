package com.p2p.peer.net;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * 中继包（外层，见 docs/protocol-relay.md）：
 * [magic "PR"][version 1][type 1][roomId 16B][payload]
 *
 * Peer 侧用它：发 ATTACH / 发封装后的 DATA / 收 ATTACH_ACK 与 DATA。
 */
public final class RelayWire {

    public static final byte MAGIC0 = 'P';
    public static final byte MAGIC1 = 'R';
    public static final byte VERSION = 1;
    public static final int HEADER_LEN = 20;

    public static final byte TYPE_ATTACH = 1;
    public static final byte TYPE_DATA = 2;
    public static final byte TYPE_DETACH = 3;
    public static final byte TYPE_ATTACH_ACK = 4;

    public static final byte STATUS_WAITING = 0;
    public static final byte STATUS_READY = 1;
    public static final byte STATUS_REJECTED = 2;

    private RelayWire() {
    }

    public static byte[] attach(UUID room, String peerId) {
        return packet(TYPE_ATTACH, room, peerId.getBytes(StandardCharsets.UTF_8));
    }

    public static byte[] detach(UUID room) {
        return packet(TYPE_DETACH, room, new byte[0]);
    }

    public static byte[] wrappedData(UUID room, byte[] inner) {
        return packet(TYPE_DATA, room, inner);
    }

    private static byte[] packet(byte type, UUID room, byte[] payload) {
        byte[] out = new byte[HEADER_LEN + payload.length];
        out[0] = MAGIC0;
        out[1] = MAGIC1;
        out[2] = VERSION;
        out[3] = type;
        ByteBuffer.wrap(out, 4, 16)
                .putLong(room.getMostSignificantBits())
                .putLong(room.getLeastSignificantBits());
        System.arraycopy(payload, 0, out, HEADER_LEN, payload.length);
        return out;
    }

    public static boolean isRelay(byte[] data, int length) {
        return length >= HEADER_LEN
                && data[0] == MAGIC0
                && data[1] == MAGIC1
                && data[2] == VERSION;
    }

    public record Parsed(byte type, UUID room, byte[] payload) {
    }

    public static Parsed parse(byte[] data, int length) {
        if (!isRelay(data, length)) {
            return null;
        }
        ByteBuffer buf = ByteBuffer.wrap(data, 4, 16);
        UUID room = new UUID(buf.getLong(), buf.getLong());
        byte[] payload = new byte[length - HEADER_LEN];
        System.arraycopy(data, HEADER_LEN, payload, 0, payload.length);
        return new Parsed(data[3], room, payload);
    }
}
