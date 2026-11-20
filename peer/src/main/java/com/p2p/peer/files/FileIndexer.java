package com.p2p.peer.files;

import com.p2p.protocol.Messages.FileEntry;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;

/**
 * 文件分块 + 哈希索引。
 *
 * fileId = SHA-256(按序拼接的各块原始哈希值)，内容寻址：
 * 同一份内容无论在哪台机器、哪个目录，fileId 恒定 —— 多源下载一致性的根基。
 */
public final class FileIndexer {

    private static final int MAX_CHUNK_COUNT = 1_000_000;

    private FileIndexer() {
    }

    /** 索引项：元数据 + 本地路径（上传时按 fileId 定位文件）。 */
    public record IndexedFile(FileEntry entry, Path path) {
    }

    public static FileEntry index(Path file, int chunkSize) throws IOException {
        try {
            long size = Files.size(file);
            long chunkCountLong = (size + chunkSize - 1) / chunkSize;
            if (chunkCountLong > MAX_CHUNK_COUNT) {
                throw new IOException("文件过大（块数超过上限）: " + file);
            }
            int chunkCount = (int) chunkCountLong;

            MessageDigest chunkDigest = MessageDigest.getInstance("SHA-256");
            MessageDigest idDigest = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[chunkSize];
            List<String> hashes = new ArrayList<>(chunkCount);

            try (InputStream in = Files.newInputStream(file)) {
                for (int i = 0; i < chunkCount; i++) {
                    int read = in.readNBytes(buffer, 0, chunkSize);
                    chunkDigest.update(buffer, 0, read);
                    byte[] chunkHash = chunkDigest.digest();
                    hashes.add(HexFormat.of().formatHex(chunkHash));
                    idDigest.update(chunkHash);
                }
            }

            String fileId = HexFormat.of().formatHex(idDigest.digest());
            return new FileEntry(fileId, file.getFileName().toString(), size,
                    chunkSize, chunkCount, hashes);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /** 扫描多个共享目录：过滤隐藏/临时文件、跳过符号链接、按 fileId 去重。 */
    public static List<IndexedFile> indexAll(List<Path> dirs, int chunkSize) {
        LinkedHashMap<String, IndexedFile> byId = new LinkedHashMap<>();
        for (Path dir : dirs) {
            if (dir == null || !Files.isDirectory(dir)) {
                continue;
            }
            List<Path> files = new ArrayList<>();
            try (var stream = Files.walk(dir)) {
                stream.filter(Files::isRegularFile)
                        .filter(path -> !Files.isSymbolicLink(path))
                        .filter(FileIndexer::shouldInclude)
                        .sorted()
                        .forEach(files::add);
            } catch (IOException e) {
                continue;
            }
            for (Path file : files) {
                try {
                    FileEntry entry = index(file, chunkSize);
                    byId.putIfAbsent(entry.fileId(), new IndexedFile(entry, file));
                } catch (IOException ignored) {
                    // 单个文件失败不影响整体扫描
                }
            }
        }
        return new ArrayList<>(byId.values());
    }

    public static List<FileEntry> scan(List<Path> dirs, int chunkSize) {
        return indexAll(dirs, chunkSize).stream().map(IndexedFile::entry).toList();
    }

    /** 由块哈希清单重算 fileId，用于校验 FILE_META 下发的清单是否被篡改。 */
    public static String fileIdOf(List<String> chunkHashes) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            HexFormat hex = HexFormat.of();
            for (String hash : chunkHashes) {
                digest.update(hex.parseHex(hash));
            }
            return hex.formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static boolean verifyManifest(FileEntry entry) {
        return entry != null
                && entry.chunkHashes() != null
                && fileIdOf(entry.chunkHashes()).equals(entry.fileId());
    }

    private static boolean shouldInclude(Path path) {
        String name = path.getFileName().toString();
        if (name.startsWith(".")) {
            return false;
        }
        if (name.endsWith(".part") || name.endsWith(".tmp")) {
            return false;
        }
        return !path.toString().contains("/.parts/");
    }
}
