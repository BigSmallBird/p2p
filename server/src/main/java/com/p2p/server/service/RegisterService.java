package com.p2p.server.service;

import com.p2p.protocol.ErrorCode;
import com.p2p.protocol.Messages.FileEntry;
import com.p2p.protocol.Messages.FileUpdate;
import com.p2p.protocol.Messages.Register;
import com.p2p.protocol.Messages.RegisterOk;
import com.p2p.protocol.MsgType;
import com.p2p.server.ProtocolException;
import com.p2p.server.config.P2pProperties;
import com.p2p.server.store.PeerSession;
import com.p2p.server.store.SessionRegistry;
import org.springframework.stereotype.Service;
import org.springframework.web.socket.WebSocketSession;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Pattern;

/**
 * 注册工作机理：
 * 校验 → 顶号 → 摘旧索引 → 建新索引 → 回积分。
 */
@Service
public class RegisterService {

    private static final Pattern HEX64 = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern ADDR = Pattern.compile("([0-9]{1,3}\\.){3}[0-9]{1,3}:\\d{1,5}");
    private static final int MAX_CHUNK_COUNT = 1_000_000;

    private final SessionRegistry registry;
    private final P2pProperties props;

    public RegisterService(SessionRegistry registry, P2pProperties props) {
        this.registry = registry;
        this.props = props;
    }

    // ─────────── 注册 ───────────

    public void register(WebSocketSession raw, Register m) {
        validateRegister(m);
        List<FileEntry> files = dedupe(m.files());
        for (FileEntry f : files) {
            validateFileEntry(f);
        }
        precheckConflicts(files);

        // 同一连接换了身份：先把旧身份下线
        String bound = registry.peerIdOf(raw);
        if (bound != null && !bound.equals(m.peerId())) {
            offline(bound);
        }

        PeerSession previous = registry.attach(raw, m.peerId(), m.candidates());
        if (previous != null && previous.raw() != raw) {
            SessionRegistry.closeQuietly(previous.raw(), 4001, "duplicate login");
        }
        detachFiles(m.peerId());

        int score = registry.scores.computeIfAbsent(m.peerId(), k -> 0);
        for (FileEntry f : files) {
            indexFile(m.peerId(), f);
        }

        registry.send(m.peerId(), MsgType.REGISTER_OK, null,
                new RegisterOk(m.peerId(), System.currentTimeMillis(), score));
    }

    // ─────────── 增量更新 ───────────

    public void fileUpdate(String peerId, FileUpdate m) {
        if (m.remove() != null) {
            for (String fileId : m.remove()) {
                if (fileId == null || !HEX64.matcher(fileId).matches()) {
                    throw new ProtocolException(ErrorCode.BAD_REQUEST, "invalid fileId");
                }
                Set<String> mine = registry.peerFiles.get(peerId);
                if (mine != null && mine.remove(fileId)) {
                    removeHolder(fileId, peerId);
                }
            }
        }
        if (m.add() != null) {
            List<FileEntry> files = dedupe(m.add());
            for (FileEntry f : files) {
                validateFileEntry(f);
            }
            precheckConflicts(files);
            for (FileEntry f : files) {
                indexFile(peerId, f);
            }
        }
    }

    // ─────────── 离线清理 ───────────

    public void onClose(WebSocketSession raw) {
        registry.removePending(raw);
        String peerId = registry.peerIdOf(raw);
        registry.forgetRaw(raw);
        if (peerId == null) {
            return;
        }
        PeerSession current = registry.peers.get(peerId);
        // 顶号场景：旧连接关闭时不允许把新会话清掉
        if (current != null && current.raw() == raw) {
            offline(peerId);
        }
    }

    /** 下线：摘索引、删会话；积分保留。 */
    public void offline(String peerId) {
        PeerSession removed = registry.peers.remove(peerId);
        if (removed == null) {
            return;
        }
        registry.forgetRaw(removed.raw());
        detachFiles(peerId);
    }

    private void detachFiles(String peerId) {
        Set<String> fileIds = registry.peerFiles.remove(peerId);
        if (fileIds == null) {
            return;
        }
        for (String fileId : fileIds) {
            removeHolder(fileId, peerId);
        }
    }

    private void removeHolder(String fileId, String peerId) {
        registry.fileHolders.computeIfPresent(fileId, (k, set) -> {
            set.remove(peerId);
            return set.isEmpty() ? null : set;
        });
        if (!registry.fileHolders.containsKey(fileId)) {
            registry.fileMetas.remove(fileId);
        }
    }

    private void indexFile(String peerId, FileEntry f) {
        FileEntry existing = registry.fileMetas.putIfAbsent(f.fileId(), f);
        if (existing != null && !existing.chunkHashes().equals(f.chunkHashes())) {
            throw new ProtocolException(ErrorCode.FILE_CONFLICT,
                    "fileId " + f.fileId() + " has different manifest");
        }
        registry.fileHolders.computeIfAbsent(f.fileId(), k -> ConcurrentHashMap.newKeySet()).add(peerId);
        registry.peerFiles.computeIfAbsent(peerId, k -> ConcurrentHashMap.newKeySet()).add(f.fileId());
    }

    private void precheckConflicts(List<FileEntry> files) {
        for (FileEntry f : files) {
            FileEntry existing = registry.fileMetas.get(f.fileId());
            if (existing != null && !existing.chunkHashes().equals(f.chunkHashes())) {
                throw new ProtocolException(ErrorCode.FILE_CONFLICT,
                        "fileId " + f.fileId() + " has different manifest");
            }
        }
    }

    private List<FileEntry> dedupe(List<FileEntry> files) {
        if (files == null) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "files required");
        }
        LinkedHashMap<String, FileEntry> map = new LinkedHashMap<>();
        for (FileEntry f : files) {
            if (f == null || f.fileId() == null) {
                throw new ProtocolException(ErrorCode.BAD_REQUEST, "file entry missing fileId");
            }
            map.putIfAbsent(f.fileId(), f);
        }
        return new ArrayList<>(map.values());
    }

    // ─────────── 校验 ───────────

    private void validateRegister(Register m) {
        if (m == null) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "payload required");
        }
        if (m.proto() != 1) {
            throw new ProtocolException(ErrorCode.UNSUPPORTED_VERSION, "proto must be 1");
        }
        if (m.peerId() == null || m.peerId().length() != 36) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "peerId must be a UUID");
        }
        try {
            UUID.fromString(m.peerId());
        } catch (IllegalArgumentException e) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "peerId must be a UUID");
        }
        if (m.candidates() == null || m.candidates().isEmpty()) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "candidates required");
        }
        if (m.candidates().size() > props.getMaxCandidates()) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "too many candidates");
        }
        for (String candidate : m.candidates()) {
            validateAddr(candidate);
        }
    }

    private void validateAddr(String addr) {
        if (addr == null || !ADDR.matcher(addr).matches()) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "invalid candidate address: " + addr);
        }
        int port = Integer.parseInt(addr.substring(addr.lastIndexOf(':') + 1));
        if (port < 1 || port > 65535) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "invalid port: " + addr);
        }
    }

    private void validateFileEntry(FileEntry f) {
        if (f.fileId() == null || !HEX64.matcher(f.fileId()).matches()) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "fileId must be 64 lowercase hex");
        }
        if (f.name() == null || f.name().isBlank() || f.name().length() > 255) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "invalid file name");
        }
        if (f.size() < 0) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "size must be >= 0");
        }
        if (f.chunkSize() <= 0) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "chunkSize must be > 0");
        }
        if (f.chunkCount() > MAX_CHUNK_COUNT) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "too many chunks");
        }
        long expected = (f.size() + f.chunkSize() - 1) / f.chunkSize();
        if (expected != f.chunkCount()) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "chunkCount mismatch");
        }
        if (f.chunkHashes() == null || f.chunkHashes().size() != f.chunkCount()) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "chunkHashes size mismatch");
        }
        for (String hash : f.chunkHashes()) {
            if (hash == null || !HEX64.matcher(hash).matches()) {
                throw new ProtocolException(ErrorCode.BAD_REQUEST, "invalid chunk hash");
            }
        }
    }
}
