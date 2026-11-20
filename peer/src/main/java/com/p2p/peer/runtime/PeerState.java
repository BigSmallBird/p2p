package com.p2p.peer.runtime;

import com.p2p.peer.config.PeerProperties;
import com.p2p.peer.files.FileIndexer;
import com.p2p.peer.files.FileIndexer.IndexedFile;
import com.p2p.peer.net.ConnectionManager;
import com.p2p.peer.net.DataProtocol;
import com.p2p.peer.net.LocalUdp;
import com.p2p.peer.net.NetAddr;
import com.p2p.peer.net.SignalingClient;
import com.p2p.peer.net.StunClient;
import com.p2p.peer.transfer.TransferService;
import com.p2p.protocol.Messages.Candidates;
import com.p2p.protocol.Messages.FileEntry;
import com.p2p.protocol.Messages.FileMetaResult;
import com.p2p.protocol.Messages.FileSummary;
import com.p2p.protocol.Messages.Holder;
import com.p2p.protocol.Messages.SearchResult;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Component;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

/**
 * Peer 运行时状态：UDP 通道、STUN、信令客户端、连接管理器、传输引擎、共享目录与索引。
 * 由 Web 页面驱动（增删目录、重扫、搜索、连接、下载）。
 */
@Component
public class PeerState {

    private final PeerProperties props;
    private final List<String> sharedDirs = new CopyOnWriteArrayList<>();
    private final Set<String> pendingReport = ConcurrentHashMap.newKeySet();
    private final Map<String, UUID> sessionByPeer = new ConcurrentHashMap<>();

    private volatile String peerId;
    private volatile LocalUdp localUdp;
    private volatile String srflxCandidate;
    private volatile SignalingClient client;
    private volatile ConnectionManager connectionManager;
    private volatile TransferService transferService;
    private volatile String signalingUrl;
    private volatile List<IndexedFile> indexedFiles = List.of();
    private volatile List<FileEntry> currentFiles = List.of();
    private volatile Map<String, IndexedFile> fileById = Map.of();
    private volatile String downloadDir;
    private volatile long startedAt;
    private volatile Candidates lastCandidates;
    private volatile String lastConnectMode;
    private volatile long lastConnectCostMs;
    private volatile String lastConnectError;

    public PeerState(PeerProperties props) {
        this.props = props;
        this.downloadDir = props.getDownloadDir();
        this.signalingUrl = props.getSignalingUrl();
    }

    public synchronized void start() throws Exception {
        if (client != null) {
            return;
        }
        peerId = (props.getId() == null || props.getId().isBlank())
                ? UUID.randomUUID().toString()
                : props.getId();
        sharedDirs.addAll(props.getSharedDirs());

        localUdp = new LocalUdp(props.getUdpPort());
        queryStun();
        rescanLocalOnly();

        connectionManager = new ConnectionManager(localUdp, peerId,
                new ConnectionManager.Timings(), new ConnectionListener());
        connectionManager.start();
        transferService = new TransferService(connectionManager, this::lookupFile,
                this::reportCredit);

        client = newClient();
        client.start();
        startedAt = System.currentTimeMillis();
    }

    private SignalingClient newClient() {
        SignalingClient signaling = new SignalingClient(signalingUrl, peerId,
                this::candidates, () -> currentFiles, props.getHeartbeatMs());
        signaling.setCandidatesListener(this::onCandidates);
        return signaling;
    }

    /** 页面修改信令服务器地址：校验 → 关闭旧连接 → 用新地址重连并重新注册。 */
    public synchronized void setSignalingUrl(String rawUrl) {
        String url = rawUrl == null ? "" : rawUrl.trim();
        URI uri;
        try {
            uri = URI.create(url);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("地址格式不正确：" + url);
        }
        String scheme = uri.getScheme();
        if (!"ws".equalsIgnoreCase(scheme) && !"wss".equalsIgnoreCase(scheme)) {
            throw new IllegalArgumentException("地址必须以 ws:// 或 wss:// 开头");
        }
        if (uri.getHost() == null) {
            throw new IllegalArgumentException("地址缺少主机名：" + url);
        }
        signalingUrl = url;
        lastCandidates = null;

        if (client != null) {
            client.close();
            client = null;
        }
        if (peerId == null || localUdp == null) {
            return;
        }
        client = newClient();
        client.start();
    }

    // ─────────── STUN 与候选地址 ───────────

    private void queryStun() {
        String server = props.getStunServer();
        if (server == null || server.isBlank()) {
            return;
        }
        try {
            var result = StunClient.query(localUdp.socket(), NetAddr.parse(server), 2000);
            if (result.isPresent()) {
                srflxCandidate = result.get().publicAddr();
                System.out.println("[STUN] 公网映射: " + result.get().publicAddr()
                        + "（RTT " + result.get().rttMs() + " ms）");
            } else {
                System.out.println("[STUN] 查询失败，只上报内网候选地址");
            }
        } catch (RuntimeException e) {
            System.out.println("[STUN] 查询失败：" + e.getMessage());
        }
    }

    public List<String> candidates() {
        LocalUdp udp = localUdp;
        if (udp == null) {
            return List.of();
        }
        List<String> all = new ArrayList<>(udp.candidates());
        String srflx = srflxCandidate;
        if (srflx != null && !all.contains(srflx)) {
            all.add(srflx);
        }
        return all.size() > 10 ? all.subList(0, 10) : all;
    }

    // ─────────── 撮合与连接 ───────────

    private void onCandidates(Candidates candidates) {
        lastCandidates = candidates;
        System.out.println("[信令] 收到 CANDIDATES：对端=" + candidates.peerId()
                + " 地址=" + candidates.candidates()
                + " 中继=" + candidates.relayAddr());
        ConnectionManager manager = connectionManager;
        if (manager == null) {
            return;
        }
        try {
            UUID sessionId = UUID.fromString(candidates.sessionId());
            sessionByPeer.put(candidates.peerId(), sessionId);
            manager.connect(candidates.peerId(), sessionId, candidates.candidates(),
                    NetAddr.parse(candidates.relayAddr()));
        } catch (RuntimeException e) {
            lastConnectError = "撮合参数无效：" + e.getMessage();
        }
    }

    /** 页面"连接"按钮：发起信令撮合；收到 CANDIDATES 后双方自动开始打洞。 */
    public void requestConnect(String targetPeerId, String fileId) {
        pendingReport.add(targetPeerId);
        requireClient().connectRequest(targetPeerId, fileId);
    }

    /** 页面"下载"按钮：检索持有者 → 校验清单 → 建立连接 → 启动分块下载。 */
    public void startDownload(String fileId) throws Exception {
        SearchResult result = requireClient().search(null, fileId).get(5, TimeUnit.SECONDS);
        if (result.files().isEmpty()) {
            throw new IllegalArgumentException("索引中没有该文件");
        }
        FileSummary summary = result.files().get(0);
        String self = peerId;
        List<String> sources = summary.holders().stream()
                .map(Holder::peerId)
                .filter(id -> !id.equals(self))
                .limit(3)
                .toList();
        if (sources.isEmpty()) {
            throw new IllegalArgumentException("没有其他在线持有者");
        }
        FileEntry meta = requireClient().fileMeta(fileId).get(5, TimeUnit.SECONDS).file();
        if (!FileIndexer.verifyManifest(meta)) {
            throw new IllegalArgumentException("文件清单校验失败（fileId 与块哈希不一致）");
        }
        Path dir = Path.of(downloadDir).toAbsolutePath().normalize();
        requireTransfer().startDownload(meta, sources, dir);
        for (String source : sources) {
            try {
                requestConnect(source, fileId);
            } catch (RuntimeException ignored) {
                // 单个源失败不影响其他来源
            }
        }
    }

    private final class ConnectionListener implements ConnectionManager.Listener {

        @Override
        public void onConnected(String remotePeerId, String mode, long costMs) {
            lastConnectMode = mode;
            lastConnectCostMs = costMs;
            lastConnectError = null;
            System.out.println("[连接] " + remotePeerId + " 已建立：" + mode
                    + "（" + costMs + " ms）");
            if (pendingReport.remove(remotePeerId)) {
                UUID sessionId = sessionByPeer.get(remotePeerId);
                SignalingClient signaling = client;
                if (sessionId != null && signaling != null) {
                    try {
                        // 协议里直连叫 "P2P"，连接层内部叫 "DIRECT"
                        String reportMode = "DIRECT".equals(mode) ? "P2P" : mode;
                        signaling.connectResult(sessionId.toString(), reportMode, (int) costMs);
                    } catch (RuntimeException ignored) {
                        // 信令暂不可用不影响数据通道
                    }
                }
            }
        }

        @Override
        public void onFailed(String remotePeerId, String reason) {
            lastConnectMode = null;
            lastConnectError = "连接 " + remotePeerId + " 失败：" + reason;
            System.out.println("[" + lastConnectError + "]");
        }

        @Override
        public void onPacket(String remotePeerId, DataProtocol.Packet packet) {
            TransferService transfer = transferService;
            if (transfer != null) {
                transfer.onPacket(remotePeerId, packet);
            }
        }
    }

    // ─────────── 共享目录管理 ───────────

    public synchronized void addFolder(String rawPath) {
        Path path = Path.of(rawPath.trim()).toAbsolutePath().normalize();
        if (!Files.isDirectory(path)) {
            throw new IllegalArgumentException("目录不存在：" + path);
        }
        if (sharedDirs.contains(path.toString())) {
            throw new IllegalArgumentException("该目录已在共享列表中");
        }
        sharedDirs.add(path.toString());
        rescan();
    }

    public synchronized void removeFolder(String rawPath) {
        if (!sharedDirs.remove(rawPath)) {
            throw new IllegalArgumentException("目录不在共享列表中：" + rawPath);
        }
        rescan();
    }

    public synchronized void rescan() {
        Set<String> oldIds = new HashSet<>();
        indexedFiles.forEach(file -> oldIds.add(file.entry().fileId()));

        List<IndexedFile> updated = FileIndexer.indexAll(dirPaths(), props.getChunkSize());
        Set<String> newIds = new HashSet<>();
        updated.forEach(file -> newIds.add(file.entry().fileId()));
        List<String> removed = new ArrayList<>();
        oldIds.stream().filter(id -> !newIds.contains(id)).forEach(removed::add);

        applyIndex(updated);

        SignalingClient signaling = client;
        if (signaling != null && signaling.isConnected()) {
            try {
                signaling.fileUpdate(currentFiles, removed);
            } catch (RuntimeException ignored) {
                // 断线时跳过；重连 REGISTER 会带上当前文件表
            }
        }
    }

    private void rescanLocalOnly() {
        applyIndex(FileIndexer.indexAll(dirPaths(), props.getChunkSize()));
    }

    private void applyIndex(List<IndexedFile> updated) {
        Map<String, IndexedFile> byId = new HashMap<>();
        updated.forEach(file -> byId.put(file.entry().fileId(), file));
        indexedFiles = updated;
        fileById = byId;
        currentFiles = updated.stream().map(IndexedFile::entry).toList();
    }

    private IndexedFile lookupFile(String fileId) {
        return fileById.get(fileId);
    }

    /** 接收方校验通过一块后，经信令为上传者申报积分。 */
    private void reportCredit(String uploaderPeerId, String fileId, int chunks, long bytes) {
        SignalingClient signaling = client;
        if (signaling == null) {
            return;
        }
        try {
            signaling.creditReport(uploaderPeerId, fileId, chunks, bytes);
        } catch (RuntimeException ignored) {
            // 信令暂不可用不影响传输
        }
    }

    // ─────────── 信令操作 ───────────

    public SearchResult search(String keyword) throws Exception {
        return requireClient().search(keyword, null).get(5, TimeUnit.SECONDS);
    }

    public FileMetaResult fileMeta(String fileId) throws Exception {
        return requireClient().fileMeta(fileId).get(5, TimeUnit.SECONDS);
    }

    private SignalingClient requireClient() {
        SignalingClient signaling = client;
        if (signaling == null) {
            throw new IllegalStateException("Peer 尚未启动");
        }
        return signaling;
    }

    private TransferService requireTransfer() {
        TransferService transfer = transferService;
        if (transfer == null) {
            throw new IllegalStateException("Peer 尚未启动");
        }
        return transfer;
    }

    // ─────────── 只读视图 ───────────

    public String peerId() {
        return peerId == null ? "" : peerId;
    }

    public int score() {
        SignalingClient signaling = client;
        return signaling == null ? 0 : signaling.score();
    }

    public boolean connected() {
        SignalingClient signaling = client;
        return signaling != null && signaling.isConnected();
    }

    public String signalingUrl() {
        return signalingUrl;
    }

    public List<String> sharedDirs() {
        return List.copyOf(sharedDirs);
    }

    public List<FileEntry> files() {
        return currentFiles;
    }

    public List<TransferService.DownloadTask> downloads() {
        TransferService transfer = transferService;
        return transfer == null ? List.of() : transfer.downloads();
    }

    public String downloadDir() {
        return downloadDir;
    }

    public void setDownloadDir(String downloadDir) {
        this.downloadDir = downloadDir;
    }

    public long uptimeSeconds() {
        return startedAt == 0 ? 0 : (System.currentTimeMillis() - startedAt) / 1000;
    }

    public Candidates lastCandidates() {
        return lastCandidates;
    }

    public String connectionState(String remotePeerId) {
        ConnectionManager manager = connectionManager;
        return manager == null ? "UNKNOWN" : manager.stateOf(remotePeerId).name();
    }

    public String lastConnectMode() {
        return lastConnectMode;
    }

    public long lastConnectCostMs() {
        return lastConnectCostMs;
    }

    public String lastConnectError() {
        return lastConnectError;
    }

    private List<Path> dirPaths() {
        return sharedDirs.stream().map(Path::of).toList();
    }

    @PreDestroy
    public synchronized void shutdown() {
        if (transferService != null) {
            transferService.close();
        }
        if (connectionManager != null) {
            connectionManager.close();
        }
        if (client != null) {
            client.close();
        }
        if (localUdp != null) {
            localUdp.close();
        }
    }
}
