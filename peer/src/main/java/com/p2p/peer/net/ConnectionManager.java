package com.p2p.peer.net;

import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;

/**
 * 连接管理器：UDP 打洞 → 直连，失败自动降级中继（见 docs/protocol-data.md）。
 *
 * - 同一个 LocalUdp socket 承载 STUN/打洞/传输/中继
 * - 双方对候选地址同时发 PUNCH；以实际来源地址建立直连
 * - 打洞超时 → ATTACH 中继房间（room = sessionId）→ READY 后走中继
 * - DIRECT 每 5s KEEPALIVE；RELAY 的 KEEPALIVE 经中继封装（兼作房间保活）
 */
public class ConnectionManager implements AutoCloseable {

    public enum State { UNKNOWN, PUNCHING, RELAY_WAIT, DIRECT, RELAY, FAILED }

    public interface Listener {
        void onConnected(String peerId, String mode, long costMs);

        void onFailed(String peerId, String reason);

        void onPacket(String peerId, DataProtocol.Packet packet);
    }

    /** 可调参数（测试里调快）。 */
    public static final class Timings {
        public long punchIntervalMs = 100;
        public long punchTimeoutMs = 30_000;
        public long attachIntervalMs = 300;
        public long attachTimeoutMs = 15_000;
        public long keepaliveMs = 5_000;
    }

    private static final Logger log = Logger.getLogger(ConnectionManager.class.getName());
    private static final int RECEIVE_TIMEOUT_MS = 500;

    private final LocalUdp udp;
    private final String peerId;
    private final Timings timings;
    private final Listener listener;

    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(2, runnable -> {
                Thread thread = new Thread(runnable, "conn-mgr");
                thread.setDaemon(true);
                return thread;
            });
    private final AtomicBoolean running = new AtomicBoolean();
    private final Map<String, Connection> connections = new ConcurrentHashMap<>();
    private final Map<InetSocketAddress, String> directByAddr = new ConcurrentHashMap<>();
    private final Map<UUID, String> relayRooms = new ConcurrentHashMap<>();

    private Thread receiver;

    public ConnectionManager(LocalUdp udp, String peerId, Timings timings, Listener listener) {
        this.udp = udp;
        this.peerId = peerId;
        this.timings = timings;
        this.listener = listener;
    }

    public void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        try {
            udp.socket().setSoTimeout(RECEIVE_TIMEOUT_MS);
        } catch (SocketException ignored) {
            // 用阻塞接收也能在 close 时靠 socket 关闭退出
        }
        receiver = new Thread(this::receiveLoop, "conn-receiver");
        receiver.setDaemon(true);
        receiver.start();
    }

    /**
     * 发起连接（双方收到 CANDIDATES 后都应调用）。
     * 返回 future：成功值为 "DIRECT" 或 "RELAY"，失败抛 IOException。
     */
    public CompletableFuture<String> connect(String remotePeerId, UUID sessionId,
                                             List<String> candidates,
                                             InetSocketAddress relayAddr) {
        Connection existing = connections.get(remotePeerId);
        if (existing != null
                && (existing.state == State.DIRECT || existing.state == State.RELAY)) {
            return CompletableFuture.completedFuture(existing.state.name());
        }
        Connection connection = new Connection(remotePeerId, sessionId,
                List.copyOf(candidates), relayAddr);
        Connection previous = connections.put(remotePeerId, connection);
        if (previous != null) {
            previous.cancelTasks();
        }
        relayRooms.put(sessionId, remotePeerId);

        connection.punchTask = scheduler.scheduleWithFixedDelay(
                () -> punchTick(connection), 0, timings.punchIntervalMs, TimeUnit.MILLISECONDS);
        return connection.established;
    }

    public void send(String remotePeerId, byte[] innerPacket) {
        Connection connection = connections.get(remotePeerId);
        if (connection == null) {
            throw new IllegalStateException("no connection to " + remotePeerId);
        }
        switch (connection.state) {
            case DIRECT -> send(connection.remote, innerPacket);
            case RELAY -> send(connection.relayAddr,
                    RelayWire.wrappedData(connection.sessionId, innerPacket));
            default -> throw new IllegalStateException(
                    "connection not ready (" + connection.state + ")");
        }
    }

    public State stateOf(String remotePeerId) {
        Connection connection = connections.get(remotePeerId);
        return connection == null ? State.UNKNOWN : connection.state;
    }

    // ─────────── 打洞 / 中继 ───────────

    private void punchTick(Connection connection) {
        if (!running.get() || connection.state != State.PUNCHING) {
            return;
        }
        if (System.currentTimeMillis() - connection.startedAt > timings.punchTimeoutMs) {
            startRelay(connection);
            return;
        }
        byte[] punch = DataProtocol.punch(DataProtocol.PUNCH, peerId);
        for (String candidate : connection.candidates) {
            try {
                send(NetAddr.parse(candidate), punch);
            } catch (RuntimeException ignored) {
                // 单个候选地址非法不影响其他地址
            }
        }
    }

    private void startRelay(Connection connection) {
        if (connection.relayAddr == null) {
            fail(connection, "no relay address");
            return;
        }
        connection.state = State.RELAY_WAIT;
        connection.relayStartedAt = System.currentTimeMillis();
        if (connection.punchTask != null) {
            connection.punchTask.cancel(false);
        }
        connection.attachTask = scheduler.scheduleWithFixedDelay(
                () -> attachTick(connection), 0, timings.attachIntervalMs, TimeUnit.MILLISECONDS);
    }

    private void attachTick(Connection connection) {
        if (!running.get() || connection.state != State.RELAY_WAIT) {
            return;
        }
        if (System.currentTimeMillis() - connection.relayStartedAt > timings.attachTimeoutMs) {
            fail(connection, "relay attach timeout");
            return;
        }
        send(connection.relayAddr, RelayWire.attach(connection.sessionId, peerId));
    }

    private void establishDirect(Connection connection, InetSocketAddress remote) {
        synchronized (connection) {
            if (connection.state == State.DIRECT || connection.state == State.RELAY) {
                return;
            }
            connection.state = State.DIRECT;
            connection.remote = remote;
            directByAddr.put(remote, connection.peerId);
        }
        connection.cancelTasks();
        scheduleKeepalive(connection);
        log.info("connection to " + connection.peerId + " established: DIRECT");
        listener.onConnected(connection.peerId, "DIRECT",
                System.currentTimeMillis() - connection.startedAt);
        connection.established.complete("DIRECT");
    }

    private void establishRelay(Connection connection) {
        synchronized (connection) {
            if (connection.state == State.DIRECT || connection.state == State.RELAY) {
                return;
            }
            connection.state = State.RELAY;
        }
        connection.cancelTasks();
        scheduleKeepalive(connection);
        log.info("connection to " + connection.peerId + " established: RELAY");
        listener.onConnected(connection.peerId, "RELAY",
                System.currentTimeMillis() - connection.startedAt);
        connection.established.complete("RELAY");
    }

    private void fail(Connection connection, String reason) {
        synchronized (connection) {
            if (connection.state == State.DIRECT || connection.state == State.RELAY
                    || connection.state == State.FAILED) {
                return;
            }
            connection.state = State.FAILED;
        }
        connection.cancelTasks();
        log.info("connection to " + connection.peerId + " failed: " + reason);
        listener.onFailed(connection.peerId, reason);
        connection.established.completeExceptionally(new IOException(reason));
    }

    private void scheduleKeepalive(Connection connection) {
        connection.keepaliveTask = scheduler.scheduleWithFixedDelay(() -> {
            if (!running.get()) {
                return;
            }
            try {
                byte[] keepalive = DataProtocol.keepalive(peerId);
                if (connection.state == State.DIRECT && connection.remote != null) {
                    send(connection.remote, keepalive);
                } else if (connection.state == State.RELAY) {
                    send(connection.relayAddr,
                            RelayWire.wrappedData(connection.sessionId, keepalive));
                }
            } catch (RuntimeException ignored) {
                // 下一轮继续
            }
        }, timings.keepaliveMs, timings.keepaliveMs, TimeUnit.MILLISECONDS);
    }

    // ─────────── 收包 ───────────

    private void receiveLoop() {
        DatagramSocket socket = udp.socket();
        byte[] buffer = new byte[2048];
        while (running.get()) {
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            try {
                socket.receive(packet);
            } catch (SocketTimeoutException e) {
                continue;
            } catch (IOException e) {
                if (!running.get()) {
                    return;
                }
                continue;
            }
            int length = packet.getLength();
            InetSocketAddress source = (InetSocketAddress) packet.getSocketAddress();
            byte[] data = Arrays.copyOf(packet.getData(), length);
            try {
                if (RelayWire.isRelay(data, length)) {
                    handleRelay(data, length, source);
                } else {
                    handleInner(data, length, source, null);
                }
            } catch (RuntimeException e) {
                log.fine("packet handling failed: " + e);
            }
        }
    }

    private void handleRelay(byte[] data, int length, InetSocketAddress source) {
        RelayWire.Parsed parsed = RelayWire.parse(data, length);
        if (parsed == null) {
            return;
        }
        String remotePeerId = relayRooms.get(parsed.room());
        if (remotePeerId == null) {
            return;
        }
        Connection connection = connections.get(remotePeerId);
        if (connection == null) {
            return;
        }
        if (parsed.type() == RelayWire.TYPE_ATTACH_ACK) {
            byte status = parsed.payload().length > 0
                    ? parsed.payload()[0] : RelayWire.STATUS_REJECTED;
            if (status == RelayWire.STATUS_READY) {
                establishRelay(connection);
            } else if (status == RelayWire.STATUS_REJECTED) {
                fail(connection, "relay room full");
            }
        } else if (parsed.type() == RelayWire.TYPE_DATA) {
            handleInner(parsed.payload(), parsed.payload().length, source, remotePeerId);
        }
    }

    private void handleInner(byte[] data, int length, InetSocketAddress source,
                             String relayPeerId) {
        DataProtocol.Packet packet = DataProtocol.parse(data, length);
        if (packet == null) {
            return;
        }
        switch (packet.type()) {
            case DataProtocol.PUNCH -> {
                send(source, DataProtocol.punch(DataProtocol.PUNCH_ACK, peerId));
                Connection connection = connections.get(packet.peerId());
                if (connection != null) {
                    establishDirect(connection, source);
                }
            }
            case DataProtocol.PUNCH_ACK -> {
                Connection connection = connections.get(packet.peerId());
                if (connection != null) {
                    establishDirect(connection, source);
                }
            }
            case DataProtocol.KEEPALIVE -> {
                Connection connection = connections.get(packet.peerId());
                if (connection != null) {
                    connection.lastRecv = System.currentTimeMillis();
                }
            }
            default -> {
                String remotePeerId = relayPeerId != null
                        ? relayPeerId : directByAddr.get(source);
                if (remotePeerId != null) {
                    Connection connection = connections.get(remotePeerId);
                    if (connection != null) {
                        connection.lastRecv = System.currentTimeMillis();
                    }
                    listener.onPacket(remotePeerId, packet);
                }
            }
        }
    }

    // ─────────── 工具 ───────────

    private void send(InetSocketAddress target, byte[] data) {
        try {
            udp.socket().send(new DatagramPacket(data, data.length, target));
        } catch (IOException e) {
            log.fine("udp send failed: " + e.getMessage());
        }
    }

    @Override
    public synchronized void close() {
        if (!running.compareAndSet(true, false)) {
            return;
        }
        connections.values().forEach(connection -> {
            try {
                if (connection.state == State.RELAY) {
                    send(connection.relayAddr, RelayWire.detach(connection.sessionId));
                }
            } catch (RuntimeException ignored) {
                // 尽力而为
            }
            connection.cancelTasks();
            connection.established.completeExceptionally(
                    new IOException("connection manager closed"));
        });
        scheduler.shutdownNow();
    }

    private static final class Connection {
        final String peerId;
        final UUID sessionId;
        final List<String> candidates;
        final InetSocketAddress relayAddr;
        final long startedAt = System.currentTimeMillis();
        final CompletableFuture<String> established = new CompletableFuture<>();

        volatile State state = State.PUNCHING;
        volatile InetSocketAddress remote;
        volatile long relayStartedAt;
        volatile long lastRecv = System.currentTimeMillis();
        volatile ScheduledFuture<?> punchTask;
        volatile ScheduledFuture<?> attachTask;
        volatile ScheduledFuture<?> keepaliveTask;

        Connection(String peerId, UUID sessionId, List<String> candidates,
                   InetSocketAddress relayAddr) {
            this.peerId = peerId;
            this.sessionId = sessionId;
            this.candidates = candidates;
            this.relayAddr = relayAddr;
        }

        void cancelTasks() {
            cancel(punchTask);
            cancel(attachTask);
            cancel(keepaliveTask);
        }

        private static void cancel(ScheduledFuture<?> task) {
            if (task != null) {
                task.cancel(false);
            }
        }
    }
}
