package com.p2p.peer.files;

import com.p2p.protocol.Messages.FileEntry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

class FileIndexerTest {

    @TempDir
    Path dir;

    @Test
    void indexesChunksAndIsContentAddressed() throws Exception {
        byte[] content = new byte[1000];
        new Random(42).nextBytes(content);
        Path original = dir.resolve("movie.mp4");
        Files.write(original, content);

        FileEntry entry = FileIndexer.index(original, 256);
        assertThat(entry.chunkCount()).isEqualTo(4);          // 1000 / 256 向上取整
        assertThat(entry.chunkHashes()).hasSize(4);
        assertThat(entry.fileId()).matches("[0-9a-f]{64}");
        assertThat(entry.chunkHashes()).allMatch(hash -> hash.matches("[0-9a-f]{64}"));

        Path copy = dir.resolve("copy.mp4");
        Files.write(copy, content);
        assertThat(FileIndexer.index(copy, 256).fileId()).isEqualTo(entry.fileId());
    }

    @Test
    void differentContentGivesDifferentFileId() throws Exception {
        Path a = dir.resolve("a.bin");
        Path b = dir.resolve("b.bin");
        Files.write(a, new byte[]{1, 2, 3});
        Files.write(b, new byte[]{1, 2, 4});

        assertThat(FileIndexer.index(a, 256).fileId())
                .isNotEqualTo(FileIndexer.index(b, 256).fileId());
    }

    @Test
    void emptyFileHasZeroChunks() throws Exception {
        Path empty = dir.resolve("empty.txt");
        Files.write(empty, new byte[0]);

        FileEntry entry = FileIndexer.index(empty, 256);
        assertThat(entry.size()).isZero();
        assertThat(entry.chunkCount()).isZero();
        assertThat(entry.chunkHashes()).isEmpty();
    }

    @Test
    void scanFiltersTempFilesAndDedupesSameContent() throws Exception {
        Path shared = Files.createDirectory(dir.resolve("shared"));
        Files.write(shared.resolve("a.txt"), "hello".getBytes());
        Files.write(shared.resolve(".hidden"), "x".getBytes());
        Files.write(shared.resolve("b.part"), "partial".getBytes());
        Path parts = Files.createDirectory(shared.resolve(".parts"));
        Files.write(parts.resolve("c.txt"), "tmp".getBytes());
        Path sub = Files.createDirectory(shared.resolve("sub"));
        Files.write(sub.resolve("a-copy.txt"), "hello".getBytes());

        List<FileEntry> files = FileIndexer.scan(List.of(shared), 256);

        assertThat(files).hasSize(1);                          // 同内容去重
        assertThat(files.get(0).name()).isIn("a.txt", "a-copy.txt");
    }

    @Test
    void scanSkipsMissingDirectories() {
        assertThat(FileIndexer.scan(List.of(dir.resolve("not-exist")), 256)).isEmpty();
    }
}
