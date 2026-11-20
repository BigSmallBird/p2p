package com.p2p.server.stun;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * mini-STUN：无状态 UDP 地址回显服务。
 *
 * 请求：PING [nonce]
 * 响应：MAPPED &lt;ip&gt;:&lt;port&gt; [nonce]
 *
 * 只做"你在我眼里是谁"，不注册、不存储、不转发；只回应 PING，防 UDP 放大。
 */
public class StunServer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(StunServer.class);
    private static final int MAX_REQUEST = 512;
    private static final int MAX_NONCE = 64;

    private final DatagramSocket socket;
    private final AtomicBoolean running = new AtomicBoolean();
    private final AtomicLong queries = new AtomicLong();
    private Thread receiver;

    public StunServer(int port) throws SocketException {
        this.socket = new DatagramSocket(port);
    }

    public int port() {
        return socket.getLocalPort();
    }

    public long queries() {
        return queries.get();
    }

    public synchronized void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        receiver = new Thread(this::receiveLoop, "stun-receiver");
        receiver.setDaemon(true);
        receiver.start();
        log.info("mini-STUN listening on udp :{}", port());
    }

    private void receiveLoop() {
        byte[] buffer = new byte[MAX_REQUEST];
        while (running.get()) {
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            try {
                socket.receive(packet);
            } catch (IOException e) {
                if (!running.get()) {
                    return;
                }
                log.warn("stun receive failed: {}", e.getMessage());
                continue;
            }
            try {
                handle(packet);
            } catch (RuntimeException e) {
                log.debug("stun handle failed: {}", e.toString());
            }
        }
    }

    private void handle(DatagramPacket packet) {
        String request = new String(packet.getData(), 0, packet.getLength(),
                StandardCharsets.UTF_8).trim();

        String nonce;
        if (request.equals("PING")) {
            nonce = "";
        } else if (request.startsWith("PING ")) {
            nonce = request.substring(5).trim();
            if (nonce.isEmpty() || nonce.length() > MAX_NONCE
                    || nonce.chars().anyMatch(Character::isWhitespace)) {
                return;
            }
        } else {
            return;   // 只认 PING，不对任意包回应（防 UDP 放大）
        }

        InetSocketAddress source = (InetSocketAddress) packet.getSocketAddress();
        String mapped = source.getAddress().getHostAddress() + ":" + source.getPort();
        String reply = nonce.isEmpty() ? "MAPPED " + mapped : "MAPPED " + mapped + " " + nonce;
        byte[] out = reply.getBytes(StandardCharsets.UTF_8);
        try {
            socket.send(new DatagramPacket(out, out.length, source));
            queries.incrementAndGet();
        } catch (IOException e) {
            log.debug("stun reply failed: {}", e.getMessage());
        }
    }

    @Override
    public synchronized void close() {
        boolean wasRunning = running.compareAndSet(true, false);
        socket.close();
        if (wasRunning) {
            log.info("mini-STUN stopped; queries={}", queries.get());
        }
    }
}
