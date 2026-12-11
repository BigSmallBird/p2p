package com.p2p.server.web;

import com.p2p.protocol.Messages.FileEntry;
import com.p2p.protocol.Messages.Holder;
import com.p2p.server.config.P2pProperties;
import com.p2p.server.store.PeerSession;
import com.p2p.server.store.SessionRegistry;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** 信令服务控制台：在线设备 + 文件索引（Thymeleaf，页面自动刷新）。 */
@Controller
public class DashboardController {

    private static final DateTimeFormatter TIME = DateTimeFormatter
            .ofPattern("MM-dd HH:mm:ss")
            .withZone(ZoneId.systemDefault());

    private final SessionRegistry registry;
    private final P2pProperties props;

    public DashboardController(SessionRegistry registry, P2pProperties props) {
        this.registry = registry;
        this.props = props;
    }

    @GetMapping("/")
    public String dashboard(Model model) {
        fill(model);
        return "dashboard";
    }

    @GetMapping("/ui/status")
    public String status(Model model) {
        fill(model);
        return "dashboard :: content";
    }

    private void fill(Model model) {
        long now = System.currentTimeMillis();

        List<PeerRow> peers = registry.peers.values().stream()
                .sorted(Comparator.comparing(PeerSession::peerId))
                .map(peer -> new PeerRow(
                        peer.peerId(),
                        String.join(", ", peer.candidates()),
                        registry.scores.getOrDefault(peer.peerId(), 0),
                        registry.peerFiles.getOrDefault(peer.peerId(), Set.of()).size(),
                        TIME.format(Instant.ofEpochMilli(peer.registeredAt())),
                        Math.max(0, (now - peer.lastSeen()) / 1000)))
                .toList();

        List<FileRow> files = registry.fileMetas.values().stream()
                .sorted(Comparator.comparing(FileEntry::name).thenComparing(FileEntry::fileId))
                .map(file -> new FileRow(
                        file.fileId(),
                        file.name(),
                        humanSize(file.size()),
                        file.chunkSize(),
                        file.chunkCount(),
                        holders(file.fileId())))
                .toList();

        model.addAttribute("peers", peers);
        model.addAttribute("files", files);
        model.addAttribute("onlineCount", peers.size());
        model.addAttribute("fileCount", files.size());
        model.addAttribute("sessionCount", registry.connSessions.size());
        model.addAttribute("now", TIME.format(Instant.now()));
        model.addAttribute("relayAddr", props.getRelayAddr());
        model.addAttribute("stunEnabled", props.isStunEnabled());
        model.addAttribute("stunPort", props.getStunPort());
    }

    private List<Holder> holders(String fileId) {
        return registry.fileHolders.getOrDefault(fileId, Set.of()).stream()
                .filter(registry.peers::containsKey)
                .map(peerId -> new Holder(peerId, registry.scores.getOrDefault(peerId, 0)))
                .sorted(Comparator.comparingInt(Holder::score).reversed()
                        .thenComparing(Holder::peerId))
                .toList();
    }

    private static String humanSize(long bytes) {
        if (bytes < 1024) {
            return bytes + " B";
        }
        double kb = bytes / 1024.0;
        if (kb < 1024) {
            return String.format(Locale.ROOT, "%.1f KB", kb);
        }
        double mb = kb / 1024.0;
        if (mb < 1024) {
            return String.format(Locale.ROOT, "%.1f MB", mb);
        }
        return String.format(Locale.ROOT, "%.2f GB", mb / 1024.0);
    }

    public record PeerRow(String peerId, String candidates, int score, int fileCount,
                          String registeredAt, long idleSeconds) {
    }

    public record FileRow(String fileId, String name, String size, int chunkSize,
                          int chunkCount, List<Holder> holders) {
    }
}
