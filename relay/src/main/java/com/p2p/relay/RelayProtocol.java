package com.p2p.relay;

import java.nio.ByteBuffer;
import java.util.UUID;

/**
 * 中继包格式（见 docs/protocol-relay.md）：
 * [magic 2B "PR"][version 1B][type 1B][roomId 16B][payload ...]
 */
public final class RelayProtocol {

    public static final byte MAGIC_0 = 'P';
    public static final byte MAGIC_1 = 'R';
    public static final byte VERSION = 1;

    public static final int HEADER_LEN = 20;

    public static final byte TYPE_ATTACH = 1;
    public static final byte TYPE_DATA = 2;
    public static final byte TYPE_DETACH = 3;
    public static final byte TYPE_ATTACH_ACK = 4;

    public static final byte STATUS_WAITING = 0;
    public static final byte STATUS_READY = 1;
    public static final byte STATUS_REJECTED = 2;

    public static final int MAX_PACKET = 65_507;

    private RelayProtocol() {
    }

    public static byte[] packet(byte type, UUID roomId, byte[] payload) {
        int payloadLen = payload == null ? 0 : payload.length;
        byte[] out = new byte[HEADER_LEN + payloadLen];
        out[0] = MAGIC_0;
        out[1] = MAGIC_1;
        out[2] = VERSION;
        out[3] = type;
        ByteBuffer.wrap(out, 4, 16)
                .putLong(roomId.getMostSignificantBits())
                .putLong(roomId.getLeastSignificantBits());
        if (payloadLen > 0) {
            System.arraycopy(payload, 0, out, HEADER_LEN, payloadLen);
        }
        return out;
    }

    public static boolean isValid(byte[] data, int length) {
        return length >= HEADER_LEN
                && data[0] == MAGIC_0
                && data[1] == MAGIC_1
                && data[2] == VERSION;
    }

    public static byte type(byte[] data) {
        return data[3];
    }

    public static UUID roomId(byte[] data) {
        ByteBuffer buffer = ByteBuffer.wrap(data, 4, 16);
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    public static byte[] payload(byte[] data, int length) {
        int offset = Math.min(HEADER_LEN, length);
        return java.util.Arrays.copyOfRange(data, offset, length);
    }
}
