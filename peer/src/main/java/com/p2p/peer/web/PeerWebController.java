package com.p2p.peer.web;

import com.p2p.peer.runtime.PeerState;
import com.p2p.peer.transfer.TransferService;
import com.p2p.protocol.Messages.Candidates;
import com.p2p.protocol.Messages.Holder;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;

import java.util.Comparator;
import java.util.List;
import java.util.Locale;

/** Peer 本地管理页面：状态展示 + 共享目录/搜索/连接等操作表单。 */
@Controller
public class PeerWebController {

    private final PeerState state;
    private final DirectoryChooserService directoryChooser;

    public PeerWebController(PeerState state, DirectoryChooserService directoryChooser) {
        this.state = state;
        this.directoryChooser = directoryChooser;
    }

    @PostMapping("/folders/pick")
    public String pickFolder(RedirectAttributes ra) {
        try {
            var chosen = directoryChooser.chooseDirectory("选择要共享的文件夹");
            if (chosen.isEmpty()) {
                ra.addFlashAttribute("message", "未选择目录");
            } else {
                state.addFolder(chosen.get());
                ra.addFlashAttribute("message", "已添加共享目录：" + chosen.get());
            }
        } catch (RuntimeException e) {
            ra.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/";
    }

    @GetMapping("/")
    public String index(Model model) {
        fill(model);
        return "peer";
    }

    @GetMapping("/ui/status")
    public String status(Model model) {
        fillStatus(model);
        return "peer-status :: snapshot";
    }

    @PostMapping("/signaling")
    public String signaling(@RequestParam("url") String url, RedirectAttributes ra) {
        try {
            state.setSignalingUrl(url);
            ra.addFlashAttribute("message",
                    "已切换信令服务器：" + state.signalingUrl() + "，正在连接并重新注册…");
        } catch (RuntimeException e) {
            ra.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/";
    }

    @PostMapping("/folders/add")
    public String addFolder(@RequestParam("path") String path, RedirectAttributes ra) {
        try {
            state.addFolder(path);
            ra.addFlashAttribute("message", "已添加共享目录：" + path.trim());
        } catch (RuntimeException e) {
            ra.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/";
    }

    @PostMapping("/folders/remove")
    public String removeFolder(@RequestParam("path") String path, RedirectAttributes ra) {
        try {
            state.removeFolder(path);
            ra.addFlashAttribute("message", "已移除共享目录：" + path);
        } catch (RuntimeException e) {
            ra.addFlashAttribute("error", e.getMessage());
        }
        return "redirect:/";
    }

    @PostMapping("/folders/rescan")
    public String rescan(RedirectAttributes ra) {
        try {
            state.rescan();
            ra.addFlashAttribute("message", "已重新扫描，共 " + state.files().size() + " 个文件");
        } catch (RuntimeException e) {
            ra.addFlashAttribute("error", "扫描失败：" + e.getMessage());
        }
        return "redirect:/";
    }

    @PostMapping("/download-dir")
    public String downloadDir(@RequestParam("path") String path, RedirectAttributes ra) {
        if (path == null || path.isBlank()) {
            ra.addFlashAttribute("error", "下载目录不能为空");
            return "redirect:/";
        }
        state.setDownloadDir(path.trim());
        ra.addFlashAttribute("message", "下载目录已更新：" + path.trim());
        return "redirect:/";
    }

    @PostMapping("/download")
    public String download(@RequestParam("fileId") String fileId,
                           @RequestParam(value = "keyword", required = false) String keyword,
                           RedirectAttributes ra) {
        try {
            state.startDownload(fileId);
            ra.addFlashAttribute("message", "已开始下载，进度见页面下方「下载任务」");
        } catch (Exception e) {
            ra.addFlashAttribute("error", "下载失败：" + e.getMessage());
        }
        return backToSearch(keyword, ra);
    }

    @GetMapping("/search")
    public String search(@RequestParam(value = "keyword", required = false) String keyword,
                         Model model) {
        fill(model);
        if (keyword != null && !keyword.isBlank()) {
            String query = keyword.trim();
            model.addAttribute("keyword", query);
            try {
                String localPeerId = state.peerId();
                List<SearchRow> results = state.search(query).files().stream()
                        .map(file -> new SearchRow(file.fileId(), file.name(), humanSize(file.size()),
                                file.chunkCount(), file.holders(), file.holders().stream()
                                        .anyMatch(holder -> !holder.peerId().equals(localPeerId))))
                        .toList();
                model.addAttribute("searchFiles", results);
            } catch (Exception e) {
                model.addAttribute("error", "搜索失败：" + e.getMessage());
            }
        }
        return "peer";
    }

    @GetMapping("/meta")
    public String meta(@RequestParam("fileId") String fileId,
                       @RequestParam(value = "keyword", required = false) String keyword, Model model) {
        fill(model);
        model.addAttribute("keyword", keyword);
        try {
            model.addAttribute("meta", state.fileMeta(fileId));
        } catch (Exception e) {
            model.addAttribute("error", "获取清单失败：" + e.getMessage());
        }
        return "peer";
    }

    @PostMapping("/connect")
    public String connect(@RequestParam("targetPeerId") String targetPeerId,
                          @RequestParam(value = "fileId", required = false) String fileId,
                          @RequestParam(value = "keyword", required = false) String keyword,
                          RedirectAttributes ra) {
        try {
            state.requestConnect(targetPeerId,
                    (fileId == null || fileId.isBlank()) ? null : fileId);
            ra.addFlashAttribute("message", "已向 " + targetPeerId
                    + " 发送连接请求：双方收到候选地址后会自动打洞（失败降级中继）");
        } catch (RuntimeException e) {
            ra.addFlashAttribute("error", "发送失败：" + e.getMessage());
        }
        return backToSearch(keyword, ra);
    }

    private static String backToSearch(String keyword, RedirectAttributes ra) {
        if (keyword == null || keyword.isBlank()) {
            return "redirect:/";
        }
        ra.addAttribute("keyword", keyword.trim());
        return "redirect:/search";
    }

    private void fill(Model model) {
        List<FileRow> rows = state.files().stream()
                .map(file -> new FileRow(file.name(), humanSize(file.size()),
                        file.chunkSize(), file.chunkCount(), file.fileId()))
                .toList();

        model.addAttribute("peerId", state.peerId());
        model.addAttribute("signalingUrl", state.signalingUrl());
        model.addAttribute("sharedDirs", state.sharedDirs());
        model.addAttribute("files", rows);
        model.addAttribute("downloadDir", state.downloadDir());
        fillStatus(model);
    }

    private void fillStatus(Model model) {
        model.addAttribute("candidates", String.join(", ", state.candidates()));
        model.addAttribute("score", state.score());
        model.addAttribute("connected", state.connected());
        model.addAttribute("fileCount", state.files().size());
        model.addAttribute("uptime", state.uptimeSeconds());

        Candidates last = state.lastCandidates();
        model.addAttribute("lastPeerId", last == null ? null : last.peerId());
        model.addAttribute("lastCandidates",
                last == null ? null : String.join(", ", last.candidates()));
        model.addAttribute("lastRelay", last == null ? null : last.relayAddr());
        model.addAttribute("connectionState",
                last == null ? null : state.connectionState(last.peerId()));
        model.addAttribute("lastConnectMode", state.lastConnectMode());
        model.addAttribute("lastConnectCostMs", state.lastConnectCostMs());
        model.addAttribute("lastConnectError", state.lastConnectError());

        List<DownloadRow> downloads = state.downloads().stream()
                .map(task -> new DownloadRow(
                        task.meta().name(), task.doneChunks(), task.totalChunks(),
                        task.percent(), task.status(), task.error()))
                .sorted(Comparator.comparing(DownloadRow::name))
                .toList();
        model.addAttribute("downloads", downloads);
        model.addAttribute("runningCount", downloads.stream()
                .filter(row -> row.status() == TransferService.DownloadTask.Status.RUNNING)
                .count());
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

    public record FileRow(String name, String sizeText, int chunkSize,
                          int chunkCount, String fileId) {
    }

    public record SearchRow(String fileId, String name, String sizeText,
                            int chunkCount, List<Holder> holders, boolean downloadable) {
    }

    public record DownloadRow(String name, int done, int total, int percent,
                              TransferService.DownloadTask.Status status, String error) {
    }
}
