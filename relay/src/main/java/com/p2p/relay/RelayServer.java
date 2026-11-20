package com.p2p.relay;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

/**
 * 中继服务：UDP 不透明转发。
 *
 * - 房间键 = sessionId（16 字节原始 UUID）
 * - 每房最多 2 个 peerId；同 peerId 重复 ATTACH 视为更新地址
 * - DATA 原样转发给房间内另一方；不解析、不修改、不重传
 * - 空闲超时回收房间
 */
public class RelayServer implements AutoCloseable {

    private static final Logger log = Logger.getLogger(RelayServer.class.getName());

    private final DatagramSocket socket;
    private final long idleTimeoutMillis;
    private final long sweepIntervalMillis;
    private final Map<UUID, Room> rooms = new ConcurrentHashMap<>();
    private final AtomicBoolean running = new AtomicBoolean();

    private final AtomicLong forwardedPackets = new AtomicLong();
    private final AtomicLong forwardedBytes = new AtomicLong();
    private final AtomicLong rejectedAttaches = new AtomicLong();

    private final ScheduledExecutorService sweeper = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread thread = new Thread(r, "relay-sweeper");
        thread.setDaemon(true);
        return thread;
    });

    private Thread receiver;

    public RelayServer(int port, long idleTimeoutMillis, long sweepIntervalMillis) throws IOException {
        this.socket = new DatagramSocket(port);
        this.idleTimeoutMillis = idleTimeoutMillis;
        this.sweepIntervalMillis = sweepIntervalMillis;
    }

    public int port() {
        return socket.getLocalPort();
    }

    public int activeRooms() {
        return rooms.size();
    }

    public long forwardedPackets() {
        return forwardedPackets.get();
    }

    public long forwardedBytes() {
        return forwardedBytes.get();
    }

    public long rejectedAttaches() {
        return rejectedAttaches.get();
    }

    public synchronized void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        receiver = new Thread(this::receiveLoop, "relay-receiver");
        receiver.setDaemon(true);
        receiver.start();
        sweeper.scheduleWithFixedDelay(this::sweep, sweepIntervalMillis, sweepIntervalMillis,
                TimeUnit.MILLISECONDS);
        log.info("relay listening on udp :" + port()
                + " (idle=" + idleTimeoutMillis + "ms, sweep=" + sweepIntervalMillis + "ms)");
    }

    private void receiveLoop() {
        byte[] buffer = new byte[RelayProtocol.MAX_PACKET];
        while (running.get()) {
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            try {
                socket.receive(packet);
            } catch (IOException e) {
                if (!running.get()) {
                    return;
                }
                log.warning("receive failed: " + e.getMessage());
                continue;
            }
            try {
                handle(packet);
            } catch (RuntimeException e) {
                log.warning("handle failed: " + e);
            }
        }
    }

    private void handle(DatagramPacket packet) {
        byte[] data = packet.getData();
        int length = packet.getLength();
        if (!RelayProtocol.isValid(data, length)) {
            return;
        }
        InetSocketAddress from = (InetSocketAddress) packet.getSocketAddress();
        UUID roomId = RelayProtocol.roomId(data);
        switch (RelayProtocol.type(data)) {
            case RelayProtocol.TYPE_ATTACH -> handleAttach(data, length, roomId, from);
            case RelayProtocol.TYPE_DATA -> handleData(data, length, roomId, from);
            case RelayProtocol.TYPE_DETACH -> handleDetach(roomId, from);
            default -> {
                // 未知类型静默丢弃
            }
        }
    }

    private void handleAttach(byte[] data, int length, UUID roomId, InetSocketAddress from) {
        String peerId = new String(data, RelayProtocol.HEADER_LEN,
                length - RelayProtocol.HEADER_LEN, StandardCharsets.UTF_8).trim();
        if (peerId.isEmpty() || peerId.length() > 64) {
            return;
        }

        Room room = rooms.computeIfAbsent(roomId, Room::new);
        synchronized (room) {
            room.touch();
            Room.Member existing = room.findByPeerId(peerId);
            if (existing != null) {
                existing.address = from;               // 重连 / 地址迁移
                existing.lastSeen = System.currentTimeMillis();
                sendAck(room, from, room.size() >= 2
                        ? RelayProtocol.STATUS_READY : RelayProtocol.STATUS_WAITING);
                return;
            }
            if (room.size() >= 2) {
                rejectedAttaches.incrementAndGet();
                sendAck(room, from, RelayProtocol.STATUS_REJECTED);
                return;
            }
            room.add(peerId, from);
            sendAck(room, from, room.size() >= 2
                    ? RelayProtocol.STATUS_READY : RelayProtocol.STATUS_WAITING);
            log.fine("attach room=" + roomId + " peer=" + peerId + " size=" + room.size());
        }
    }

    private void handleData(byte[] data, int length, UUID roomId, InetSocketAddress from) {
        Room room = rooms.get(roomId);
        if (room == null) {
            return;
        }
        InetSocketAddress target;
        synchronized (room) {
            Room.Member sender = room.findByAddress(from);
            if (sender == null) {
                return;                                // 非房间成员，丢弃
            }
            sender.lastSeen = System.currentTimeMillis();
            room.touch();
            Room.Member other = room.other(sender);
            if (other == null) {
                return;                                // 对方未到，丢弃
            }
            sender.packetsForwarded++;
            sender.bytesForwarded += length;
            target = other.address;
        }
        try {
            socket.send(new DatagramPacket(data, length, target));  // 原样转发（含头）
            forwardedPackets.incrementAndGet();
            forwardedBytes.addAndGet(length);
        } catch (IOException e) {
            log.warning("forward failed: " + e.getMessage());
        }
    }

    private void handleDetach(UUID roomId, InetSocketAddress from) {
        Room room = rooms.get(roomId);
        if (room == null) {
            return;
        }
        synchronized (room) {
            Room.Member member = room.findByAddress(from);
            if (member == null) {
                return;
            }
            room.remove(member);
            room.touch();
            if (room.size() == 0) {
                rooms.remove(roomId, room);
                log.fine("room closed (detach) " + roomId);
            }
        }
    }

    private void sendAck(Room room, InetSocketAddress to, byte status) {
        byte[] ack = RelayProtocol.packet(RelayProtocol.TYPE_ATTACH_ACK, room.id,
                new byte[]{status});
        try {
            socket.send(new DatagramPacket(ack, ack.length, to));
        } catch (IOException e) {
            log.warning("ack failed: " + e.getMessage());
        }
    }

    private void sweep() {
        long now = System.currentTimeMillis();
        rooms.forEach((id, room) -> {
            if (now - room.lastActivity() <= idleTimeoutMillis) {
                return;
            }
            synchronized (room) {
                if (now - room.lastActivity() > idleTimeoutMillis
                        && rooms.remove(id, room)) {
                    log.info("room idle-reclaimed " + id + " stats=" + room.stats());
                }
            }
        });
    }

    @Override
    public synchronized void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        socket.close();
        sweeper.shutdownNow();
        log.info("relay stopped; rooms=" + rooms.size()
                + " forwarded=" + forwardedPackets.get() + "pkts/"
                + forwardedBytes.get() + "bytes");
    }
}
