package com.p2p.peer.transfer;

import com.p2p.peer.files.FileIndexer;
import com.p2p.peer.files.FileIndexer.IndexedFile;
import com.p2p.peer.net.ConnectionManager;
import com.p2p.peer.net.DataProtocol;
import com.p2p.protocol.Messages.FileEntry;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Deque;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.logging.Logger;

/**
 * 分块传输引擎（见 docs/protocol-data.md）：
 * - 上传：响应 CHUNK_REQ，切分片发送；按 CHUNK_NACK 补发；CHUNK_ACK 清理
 * - 下载：多源调度、分片重组、逐块 SHA-256 校验、.part + 位图断点续传、原子改名
 */
public class TransferService implements AutoCloseable {

    static final int MAX_FRAGMENT = 1156;           // 1200 - DATA 头(44)
    static final long REQUEST_TIMEOUT_MS = 1500;
    static final long NACK_IDLE_MS = 500;
    static final int MAX_NACKS = 5;
    static final int MAX_REQUEST_ATTEMPTS = 3;
    static final long UPLOAD_TTL_MS = 10_000;
    static final int MAX_UPLOAD_STATES = 64;
    static final long PUMP_INTERVAL_MS = 100;

    private static final Logger log = Logger.getLogger(TransferService.class.getName());

    private final ConnectionManager connections;
    private final Function<String, IndexedFile> fileLocator;
    private final CreditReporter creditReporter;
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "transfer");
                thread.setDaemon(true);
                return thread;
            });
    private final Map<String, DownloadTask> downloads = new ConcurrentHashMap<>();
    private final Map<String, UploadState> uploads = new ConcurrentHashMap<>();

    /** 接收方校验通过一块后，为上传者申报积分。 */
    public interface CreditReporter {
        void report(String uploaderPeerId, String fileId, int chunks, long bytes);
    }

    public TransferService(ConnectionManager connections,
                           Function<String, IndexedFile> fileLocator,
                           CreditReporter creditReporter) {
        this.connections = connections;
        this.fileLocator = fileLocator;
        this.creditReporter = creditReporter;
        scheduler.scheduleWithFixedDelay(this::pumpAll,
                PUMP_INTERVAL_MS, PUMP_INTERVAL_MS, TimeUnit.MILLISECONDS);
        scheduler.scheduleWithFixedDelay(this::sweepUploads, 5_000, 5_000, TimeUnit.MILLISECONDS);
    }

    void reportCredit(String uploaderPeerId, String fileId, long bytes) {
        if (creditReporter == null) {
            return;
        }
        try {
            creditReporter.report(uploaderPeerId, fileId, 1, bytes);
        } catch (RuntimeException ignored) {
            // 积分上报失败不影响传输
        }
    }

    // ─────────── 收包分发 ───────────

    public void onPacket(String peerId, DataProtocol.Packet packet) {
        try {
            switch (packet.type()) {
                case DataProtocol.CHUNK_REQ -> serveUpload(peerId, packet);
                case DataProtocol.CHUNK_NACK -> resendMissing(peerId, packet);
                case DataProtocol.CHUNK_ACK -> uploads.remove(uploadKey(peerId, packet));
                case DataProtocol.DATA -> {
                    DownloadTask task = downloads.get(hex(packet.fileId()));
                    if (task != null) {
                        task.onData(peerId, packet);
                    }
                }
                default -> {
                    // 其他类型由连接层处理
                }
            }
        } catch (RuntimeException e) {
            log.warning("transfer packet failed: " + e);
        }
    }

    // ─────────── 下载 ───────────

    public synchronized DownloadTask startDownload(FileEntry meta, List<String> sources,
                                                   Path downloadDir) throws IOException {
        DownloadTask existing = downloads.get(meta.fileId());
        if (existing != null && existing.status() == DownloadTask.Status.RUNNING) {
            return existing;
        }
        DownloadTask task = new DownloadTask(this, meta, sources, downloadDir);
        downloads.put(meta.fileId(), task);
        task.start();
        return task;
    }

    public List<DownloadTask> downloads() {
        return new ArrayList<>(downloads.values());
    }

    private void pumpAll() {
        for (DownloadTask task : downloads.values()) {
            try {
                task.pump();
            } catch (RuntimeException e) {
                log.fine("pump failed: " + e);
            }
        }
    }

    boolean isReady(String peerId) {
        ConnectionManager.State state = connections.stateOf(peerId);
        return state == ConnectionManager.State.DIRECT
                || state == ConnectionManager.State.RELAY;
    }

    void sendSafe(String peerId, byte[] packet) {
        try {
            connections.send(peerId, packet);
        } catch (RuntimeException ignored) {
            // 连接暂不可用：等待重试或换源
        }
    }

    // ─────────── 上传 ───────────

    private void serveUpload(String peerId, DataProtocol.Packet packet) {
        IndexedFile indexed = fileLocator.apply(hex(packet.fileId()));
        if (indexed == null) {
            return;
        }
        FileEntry meta = indexed.entry();
        int chunkIndex = packet.chunkIndex();
        if (chunkIndex < 0 || chunkIndex >= meta.chunkCount()) {
            return;
        }
        String key = uploadKey(peerId, packet);
        if (uploads.size() >= MAX_UPLOAD_STATES && !uploads.containsKey(key)) {
            return;
        }
        long offset = (long) chunkIndex * meta.chunkSize();
        int length = (int) Math.min(meta.chunkSize(), meta.size() - offset);
        byte[] data;
        try {
            data = readRange(indexed.path(), offset, length);
        } catch (IOException e) {
            return;
        }
        UploadState state = new UploadState(peerId, packet.fileId(), chunkIndex, data);
        uploads.put(key, state);
        sendFragments(state, null);
    }

    private void resendMissing(String peerId, DataProtocol.Packet packet) {
        UploadState state = uploads.get(uploadKey(peerId, packet));
        byte[] mask = packet.missingMask();
        if (state == null || mask == null) {
            return;
        }
        sendFragments(state, mask);
        state.lastActivity = System.currentTimeMillis();
    }

    private void sendFragments(UploadState state, byte[] mask) {
        int fragCount = state.fragCount();
        for (int i = 0; i < fragCount; i++) {
            if (mask != null && (mask[i / 8] & (1 << (i % 8))) == 0) {
                continue;
            }
            int offset = i * MAX_FRAGMENT;
            int length = Math.min(MAX_FRAGMENT, state.data.length - offset);
            byte[] fragment = Arrays.copyOfRange(state.data, offset, offset + length);
            try {
                connections.send(state.peerId,
                        DataProtocol.data(state.fileId, state.chunkIndex, i, fragCount, fragment));
            } catch (RuntimeException e) {
                uploads.remove(uploadKey(state.peerId, state.fileId, state.chunkIndex));
                return;
            }
        }
        state.lastActivity = System.currentTimeMillis();
    }

    private void sweepUploads() {
        long now = System.currentTimeMillis();
        uploads.entrySet().removeIf(entry -> now - entry.getValue().lastActivity > UPLOAD_TTL_MS);
    }

    private static String uploadKey(String peerId, DataProtocol.Packet packet) {
        return uploadKey(peerId, packet.fileId(), packet.chunkIndex());
    }

    private static String uploadKey(String peerId, byte[] fileId, int chunkIndex) {
        return peerId + "|" + hex(fileId) + "|" + chunkIndex;
    }

    private static byte[] readRange(Path path, long offset, int length) throws IOException {
        byte[] out = new byte[length];
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.READ)) {
            ByteBuffer buffer = ByteBuffer.wrap(out);
            long position = offset;
            while (buffer.hasRemaining()) {
                int read = channel.read(buffer, position);
                if (read < 0) {
                    break;
                }
                position += read;
            }
        }
        return out;
    }

    // ─────────── 工具 ───────────

    static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(bytes);
    }

    static String sha256Hex(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
        downloads.values().forEach(DownloadTask::close);
    }

    // ─────────── 上传状态 ───────────

    private static final class UploadState {
        final String peerId;
        final byte[] fileId;
        final int chunkIndex;
        final byte[] data;
        volatile long lastActivity = System.currentTimeMillis();

        UploadState(String peerId, byte[] fileId, int chunkIndex, byte[] data) {
            this.peerId = peerId;
            this.fileId = fileId;
            this.chunkIndex = chunkIndex;
            this.data = data;
        }

        int fragCount() {
            return (data.length + MAX_FRAGMENT - 1) / MAX_FRAGMENT;
        }
    }

    // ─────────── 下载任务 ───────────

    public static final class DownloadTask {

        public enum Status { RUNNING, COMPLETED, FAILED }

        private final TransferService service;
        private final FileEntry meta;
        private final byte[] fileId;
        private final List<String> sources;
        private final Path downloadDir;
        private final Path partFile;
        private final Path bitmapFile;
        private final RandomAccessFile raf;
        private final BitSet done;
        private final int totalChunks;
        private final long chunkSize;
        private final AtomicInteger doneCount = new AtomicInteger();
        private final Deque<Integer> pending = new ConcurrentLinkedDeque<>();
        private final Map<Integer, InFlight> inFlight = new ConcurrentHashMap<>();
        private final Map<Integer, Assembly> assemblies = new ConcurrentHashMap<>();

        private volatile Status status = Status.RUNNING;
        private volatile String error;

        DownloadTask(TransferService service, FileEntry meta, List<String> sources,
                     Path downloadDir) throws IOException {
            this.service = service;
            this.meta = meta;
            this.sources = List.copyOf(sources);
            this.downloadDir = downloadDir;
            this.fileId = HexFormat.of().parseHex(meta.fileId());
            this.totalChunks = meta.chunkCount();
            this.chunkSize = meta.chunkSize();

            Path parts = downloadDir.resolve(".parts");
            Files.createDirectories(parts);
            this.partFile = parts.resolve(meta.fileId() + ".part");
            this.bitmapFile = parts.resolve(meta.fileId() + ".bitmap");
            boolean partExisted = Files.exists(partFile);
            this.raf = new RandomAccessFile(partFile.toFile(), "rw");
            raf.setLength(meta.size());
            this.done = loadBitmap(partExisted);
            for (int i = 0; i < totalChunks; i++) {
                if (!done.get(i)) {
                    pending.addLast(i);
                }
            }
            doneCount.set(totalChunks - pending.size());
        }

        void start() {
            if (doneCount.get() >= totalChunks) {
                complete();
            }
        }

        public FileEntry meta() {
            return meta;
        }

        public String fileId() {
            return meta.fileId();
        }

        public int doneChunks() {
            return doneCount.get();
        }

        public int totalChunks() {
            return totalChunks;
        }

        public int percent() {
            if (totalChunks == 0) {
                return 100;
            }
            return (int) Math.min(100L, doneCount.get() * 100L / totalChunks);
        }

        public Status status() {
            return status;
        }

        public String error() {
            return error;
        }

        // ── 接收分片 ──

        void onData(String peerId, DataProtocol.Packet packet) {
            if (status != Status.RUNNING) {
                return;
            }
            int chunkIndex = packet.chunkIndex();
            if (chunkIndex < 0 || chunkIndex >= totalChunks || done.get(chunkIndex)) {
                return;
            }
            int expectedLength = chunkLength(chunkIndex);
            int expectedFrags = (expectedLength + MAX_FRAGMENT - 1) / MAX_FRAGMENT;
            if (packet.fragCount() != expectedFrags) {
                return;
            }
            Assembly assembly = assemblies.computeIfAbsent(chunkIndex,
                    index -> new Assembly(index, expectedLength, expectedFrags));

            int offset = packet.fragIndex() * MAX_FRAGMENT;
            byte[] payload = packet.payload();
            if (packet.fragIndex() < 0 || offset + payload.length > assembly.buffer.length) {
                return;
            }
            boolean complete;
            synchronized (assembly) {
                System.arraycopy(payload, 0, assembly.buffer, offset, payload.length);
                if (!assembly.received.get(packet.fragIndex())) {
                    assembly.received.set(packet.fragIndex());
                    assembly.receivedCount++;
                }
                assembly.lastFragmentAt = System.currentTimeMillis();
                assembly.sourcePeer = peerId;
                complete = assembly.receivedCount == expectedFrags;
            }
            if (complete) {
                verifyAndStore(chunkIndex, assembly, peerId);
            }
        }

        private void verifyAndStore(int chunkIndex, Assembly assembly, String peerId) {
            String actual = sha256Hex(assembly.buffer);
            String expected = meta.chunkHashes().get(chunkIndex);
            if (!actual.equals(expected)) {
                assemblies.remove(chunkIndex);
                service.sendSafe(peerId, DataProtocol.chunkNack(fileId, chunkIndex,
                        fullMask(assembly.fragCount)));
                requeue(chunkIndex);
                return;
            }
            try {
                synchronized (this) {
                    raf.seek((long) chunkIndex * chunkSize);
                    raf.write(assembly.buffer);
                }
            } catch (IOException e) {
                fail("写入失败：" + e.getMessage());
                return;
            }
            synchronized (this) {
                done.set(chunkIndex);
                persistBitmap();
            }
            assemblies.remove(chunkIndex);
            inFlight.remove(chunkIndex);
            int count = doneCount.incrementAndGet();
            service.sendSafe(peerId, DataProtocol.chunkAck(fileId, chunkIndex));
            service.reportCredit(peerId, meta.fileId(), assembly.buffer.length);
            if (count >= totalChunks) {
                complete();
            } else {
                pump();
            }
        }

        // ── 调度循环 ──

        void pump() {
            if (status != Status.RUNNING) {
                return;
            }
            long now = System.currentTimeMillis();

            for (Assembly assembly : List.copyOf(assemblies.values())) {
                if (done.get(assembly.chunkIndex)) {
                    assemblies.remove(assembly.chunkIndex);
                    continue;
                }
                if (now - assembly.lastFragmentAt < NACK_IDLE_MS
                        || now - assembly.lastNackAt < NACK_IDLE_MS) {
                    continue;
                }
                if (assembly.nackCount >= MAX_NACKS) {
                    assemblies.remove(assembly.chunkIndex);
                    inFlight.remove(assembly.chunkIndex);
                    requeue(assembly.chunkIndex);
                    continue;
                }
                assembly.nackCount++;
                assembly.lastNackAt = now;
                service.sendSafe(assembly.sourcePeer, DataProtocol.chunkNack(
                        fileId, assembly.chunkIndex, assembly.missingMask()));
            }

            for (InFlight flight : List.copyOf(inFlight.values())) {
                if (now <= flight.deadline) {
                    continue;
                }
                if (flight.attempts >= MAX_REQUEST_ATTEMPTS) {
                    inFlight.remove(flight.chunkIndex);
                    requeue(flight.chunkIndex);
                } else {
                    flight.attempts++;
                    flight.deadline = now + REQUEST_TIMEOUT_MS;
                    service.sendSafe(flight.source,
                            DataProtocol.chunkReq(fileId, flight.chunkIndex));
                }
            }

            for (String source : sources) {
                if (!service.isReady(source)) {
                    continue;
                }
                boolean busy = inFlight.values().stream()
                        .anyMatch(flight -> flight.source.equals(source));
                if (busy) {
                    continue;
                }
                Integer chunkIndex = nextPending();
                if (chunkIndex == null) {
                    break;
                }
                inFlight.put(chunkIndex, new InFlight(chunkIndex, source,
                        now + REQUEST_TIMEOUT_MS));
                service.sendSafe(source, DataProtocol.chunkReq(fileId, chunkIndex));
            }
        }

        private Integer nextPending() {
            Integer chunkIndex;
            while ((chunkIndex = pending.poll()) != null) {
                if (!done.get(chunkIndex) && !inFlight.containsKey(chunkIndex)) {
                    return chunkIndex;
                }
            }
            return null;
        }

        private void requeue(int chunkIndex) {
            if (!done.get(chunkIndex)) {
                pending.addLast(chunkIndex);
            }
        }

        // ── 完成 / 失败 ──

        private void complete() {
            synchronized (this) {
                if (status != Status.RUNNING) {
                    return;
                }
                try {
                    raf.close();
                    Path target = nextFreeName(downloadDir.resolve(meta.name()));
                    Files.move(partFile, target, StandardCopyOption.REPLACE_EXISTING);
                    Files.deleteIfExists(bitmapFile);
                    status = Status.COMPLETED;
                } catch (IOException e) {
                    status = Status.FAILED;
                    error = e.getMessage();
                }
            }
        }

        private void fail(String message) {
            synchronized (this) {
                if (status == Status.RUNNING) {
                    status = Status.FAILED;
                    error = message;
                }
            }
            close();
        }

        void close() {
            try {
                raf.close();
            } catch (IOException ignored) {
                // already closed
            }
        }

        // ── 持久化与工具 ──

        private BitSet loadBitmap(boolean partExisted) {
            BitSet bits = new BitSet(totalChunks);
            if (!partExisted || !Files.exists(bitmapFile)) {
                return bits;
            }
            try {
                byte[] bytes = Files.readAllBytes(bitmapFile);
                for (int i = 0; i < totalChunks && i / 8 < bytes.length; i++) {
                    if ((bytes[i / 8] & (1 << (i % 8))) != 0) {
                        bits.set(i);
                    }
                }
            } catch (IOException ignored) {
                // 位图损坏视为从头下载
            }
            return bits;
        }

        private void persistBitmap() {
            byte[] bytes = new byte[(totalChunks + 7) / 8];
            for (int i = 0; i < totalChunks; i++) {
                if (done.get(i)) {
                    bytes[i / 8] |= (byte) (1 << (i % 8));
                }
            }
            try {
                Files.write(bitmapFile, bytes);
            } catch (IOException ignored) {
                // 位图丢失只影响续传能力
            }
        }

        private int chunkLength(int chunkIndex) {
            long offset = (long) chunkIndex * chunkSize;
            return (int) Math.min(chunkSize, meta.size() - offset);
        }

        private static byte[] fullMask(int fragCount) {
            byte[] mask = new byte[(fragCount + 7) / 8];
            Arrays.fill(mask, (byte) 0xFF);
            return mask;
        }

        private static Path nextFreeName(Path desired) {
            if (!Files.exists(desired)) {
                return desired;
            }
            String name = desired.getFileName().toString();
            String base = name;
            String extension = "";
            int dot = name.lastIndexOf('.');
            if (dot > 0) {
                base = name.substring(0, dot);
                extension = name.substring(dot);
            }
            for (int i = 1; i < 1000; i++) {
                Path candidate = desired.resolveSibling(base + " (" + i + ")" + extension);
                if (!Files.exists(candidate)) {
                    return candidate;
                }
            }
            return desired.resolveSibling(base + "-" + UUID.randomUUID() + extension);
        }

        // ── 内部结构 ──

        private static final class InFlight {
            final int chunkIndex;
            final String source;
            int attempts = 1;
            long deadline;

            InFlight(int chunkIndex, String source, long deadline) {
                this.chunkIndex = chunkIndex;
                this.source = source;
                this.deadline = deadline;
            }
        }

        private static final class Assembly {
            final int chunkIndex;
            final byte[] buffer;
            final BitSet received = new BitSet();
            final int fragCount;
            int receivedCount;
            long lastFragmentAt = System.currentTimeMillis();
            long lastNackAt = 0;
            int nackCount = 0;
            volatile String sourcePeer = "";

            Assembly(int chunkIndex, int length, int fragCount) {
                this.chunkIndex = chunkIndex;
                this.buffer = new byte[length];
                this.fragCount = fragCount;
            }

            byte[] missingMask() {
                byte[] mask = new byte[(fragCount + 7) / 8];
                for (int i = 0; i < fragCount; i++) {
                    if (!received.get(i)) {
                        mask[i / 8] |= (byte) (1 << (i % 8));
                    }
                }
                return mask;
            }
        }
    }
}
