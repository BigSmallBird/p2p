package com.p2p.protocol;

import java.util.List;

/**
 * 全部信令消息的 payload 定义（与 docs/protocol.md 保持一致）。
 * server 与 peer 编译同一份代码 —— 字段统一的唯一来源。
 */
public final class Messages {

    /** 完整文件条目：REGISTER / FILE_UPDATE.add / FILE_META_RESULT 共用。 */
    public record FileEntry(
            String fileId,
            String name,
            long size,
            int chunkSize,
            int chunkCount,
            List<String> chunkHashes) {
    }

    /** 检索结果里的文件摘要（不含清单）。 */
    public record FileSummary(
            String fileId,
            String name,
            long size,
            int chunkCount,
            List<Holder> holders) {
    }

    public record Holder(String peerId, int score) {
    }

    // ─────────── Peer → Server ───────────

    public record Register(int proto, String peerId, List<String> candidates, List<FileEntry> files) {
    }

    public record FileUpdate(List<FileEntry> add, List<String> remove) {
    }

    public record Search(String keyword, String fileId) {
    }

    public record FileMeta(String fileId) {
    }

    public record ConnectRequest(String targetPeerId, String fileId) {
    }

    public record ConnectResult(String sessionId, String result, int costMs) {
    }

    public record CreditReport(String uploaderPeerId, String fileId, int chunks, long bytes) {
    }

    // ─────────── Server → Peer ───────────

    public record RegisterOk(String peerId, long serverTime, int score) {
    }

    public record SearchResult(List<FileSummary> files) {
    }

    public record FileMetaResult(FileEntry file) {
    }

    public record Candidates(String sessionId, String peerId, List<String> candidates, String relayAddr) {
    }

    public record ErrorMsg(String code, String message) {
    }

    private Messages() {
    }
}
