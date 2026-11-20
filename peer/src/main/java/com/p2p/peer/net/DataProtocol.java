package com.p2p.peer.net;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Peer 间内层数据报文（见 docs/protocol-data.md）：
 * [magic "DP"][version 1][type 1][body ...]
 */
public final class DataProtocol {

    public static final byte MAGIC0 = 'D';
    public static final byte MAGIC1 = 'P';
    public static final byte VERSION = 1;

    public static final byte PUNCH = 1;
    public static final byte PUNCH_ACK = 2;
    public static final byte KEEPALIVE = 3;
    public static final byte CHUNK_REQ = 4;
    public static final byte DATA = 5;
    public static final byte CHUNK_ACK = 6;
    public static final byte CHUNK_NACK = 7;

    public static final int HEADER_LEN = 4;
    public static final int FILE_ID_LEN = 32;
    public static final int MAX_DATAGRAM = 1200;

    private DataProtocol() {
    }

    /** 统一解析结果；与消息类型无关的字段为 null / -1。 */
    public record Packet(
            byte type,
            String peerId,
            byte[] fileId,
            int chunkIndex,
            int fragIndex,
            int fragCount,
            byte[] payload,
            byte[] missingMask) {
    }

    // ─────────── 编码 ───────────

    public static byte[] punch(byte type, String peerId) {
        byte[] id = peerId.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buf = ByteBuffer.allocate(HEADER_LEN + id.length);
        header(buf, type);
        buf.put(id);
        return buf.array();
    }

    public static byte[] keepalive(String peerId) {
        return punch(KEEPALIVE, peerId);
    }

    public static byte[] chunkReq(byte[] fileId, int chunkIndex) {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_LEN + FILE_ID_LEN + 4);
        header(buf, CHUNK_REQ);
        buf.put(fileId).putInt(chunkIndex);
        return buf.array();
    }

    public static byte[] data(byte[] fileId, int chunkIndex, int fragIndex, int fragCount,
                              byte[] payload) {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_LEN + FILE_ID_LEN + 4 + 2 + 2 + payload.length);
        header(buf, DATA);
        buf.put(fileId).putInt(chunkIndex)
                .putShort((short) fragIndex).putShort((short) fragCount)
                .put(payload);
        return buf.array();
    }

    public static byte[] chunkAck(byte[] fileId, int chunkIndex) {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_LEN + FILE_ID_LEN + 4);
        header(buf, CHUNK_ACK);
        buf.put(fileId).putInt(chunkIndex);
        return buf.array();
    }

    public static byte[] chunkNack(byte[] fileId, int chunkIndex, byte[] mask) {
        ByteBuffer buf = ByteBuffer.allocate(HEADER_LEN + FILE_ID_LEN + 4 + 2 + mask.length);
        header(buf, CHUNK_NACK);
        buf.put(fileId).putInt(chunkIndex).putShort((short) mask.length).put(mask);
        return buf.array();
    }

    private static void header(ByteBuffer buf, byte type) {
        buf.put(MAGIC0).put(MAGIC1).put(VERSION).put(type);
    }

    // ─────────── 解析 ───────────

    public static Packet parse(byte[] data, int length) {
        if (length < HEADER_LEN || data[0] != MAGIC0 || data[1] != MAGIC1
                || data[2] != VERSION) {
            return null;
        }
        byte type = data[3];
        ByteBuffer buf = ByteBuffer.wrap(data, HEADER_LEN, length - HEADER_LEN);
        try {
            switch (type) {
                case PUNCH, PUNCH_ACK, KEEPALIVE -> {
                    byte[] id = new byte[buf.remaining()];
                    buf.get(id);
                    String peerId = new String(id, StandardCharsets.UTF_8);
                    if (peerId.isEmpty() || peerId.length() > 64) {
                        return null;
                    }
                    return new Packet(type, peerId, null, -1, -1, -1, null, null);
                }
                case CHUNK_REQ, CHUNK_ACK -> {
                    if (buf.remaining() < FILE_ID_LEN + 4) {
                        return null;
                    }
                    byte[] fileId = new byte[FILE_ID_LEN];
                    buf.get(fileId);
                    int chunkIndex = buf.getInt();
                    return new Packet(type, null, fileId, chunkIndex, -1, -1, null, null);
                }
                case DATA -> {
                    if (buf.remaining() < FILE_ID_LEN + 8) {
                        return null;
                    }
                    byte[] fileId = new byte[FILE_ID_LEN];
                    buf.get(fileId);
                    int chunkIndex = buf.getInt();
                    int fragIndex = Short.toUnsignedInt(buf.getShort());
                    int fragCount = Short.toUnsignedInt(buf.getShort());
                    byte[] payload = new byte[buf.remaining()];
                    buf.get(payload);
                    return new Packet(type, null, fileId, chunkIndex, fragIndex, fragCount,
                            payload, null);
                }
                case CHUNK_NACK -> {
                    if (buf.remaining() < FILE_ID_LEN + 6) {
                        return null;
                    }
                    byte[] fileId = new byte[FILE_ID_LEN];
                    buf.get(fileId);
                    int chunkIndex = buf.getInt();
                    int maskLen = Short.toUnsignedInt(buf.getShort());
                    if (buf.remaining() < maskLen) {
                        return null;
                    }
                    byte[] mask = new byte[maskLen];
                    buf.get(mask);
                    return new Packet(type, null, fileId, chunkIndex, -1, -1, null, mask);
                }
                default -> {
                    return null;
                }
            }
        } catch (RuntimeException e) {
            return null;
        }
    }
}
