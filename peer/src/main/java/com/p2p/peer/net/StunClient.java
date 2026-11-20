package com.p2p.peer.net;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Optional;
import java.util.UUID;

/**
 * mini-STUN 客户端：查询自己的公网映射地址（srflx 候选）。
 *
 * 必须使用与打洞/传输相同的 DatagramSocket。
 * 服务端协议见 docs/protocol.md 第 12 节：PING [nonce] → MAPPED ip:port [nonce]
 */
public final class StunClient {

    public record Result(String publicAddr, long rttMs) {
    }

    private StunClient() {
    }

    public static Optional<Result> query(DatagramSocket socket, InetSocketAddress server,
                                         long timeoutMs) {
        String nonce = UUID.randomUUID().toString().substring(0, 8);
        byte[] request = ("PING " + nonce).getBytes(StandardCharsets.UTF_8);
        long start = System.currentTimeMillis();
        try {
            socket.setSoTimeout((int) timeoutMs);
            socket.send(new DatagramPacket(request, request.length, server));

            byte[] buffer = new byte[512];
            DatagramPacket response = new DatagramPacket(buffer, buffer.length);
            socket.receive(response);

            String reply = new String(response.getData(), 0, response.getLength(),
                    StandardCharsets.UTF_8).trim();
            String[] parts = reply.split("\\s+");
            if (parts.length >= 2 && "MAPPED".equals(parts[0])) {
                if (parts.length >= 3 && !nonce.equals(parts[2])) {
                    return Optional.empty();          // nonce 不匹配：不是本次查询的回包
                }
                return Optional.of(new Result(parts[1], System.currentTimeMillis() - start));
            }
        } catch (IOException ignored) {
            // 超时 / 网络错误
        }
        return Optional.empty();
    }
}
