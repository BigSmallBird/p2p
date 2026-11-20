package com.p2p.server.service;

import com.p2p.protocol.ErrorCode;
import com.p2p.protocol.Messages.FileEntry;
import com.p2p.protocol.Messages.FileMeta;
import com.p2p.protocol.Messages.FileMetaResult;
import com.p2p.protocol.Messages.FileSummary;
import com.p2p.protocol.Messages.Holder;
import com.p2p.protocol.Messages.Search;
import com.p2p.protocol.Messages.SearchResult;
import com.p2p.server.ProtocolException;
import com.p2p.server.config.P2pProperties;
import com.p2p.server.store.SessionRegistry;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;

/** 检索：fileId 精确 / keyword 模糊；持有者按积分降序、限量。 */
@Service
public class IndexService {

    private final SessionRegistry registry;
    private final P2pProperties props;

    public IndexService(SessionRegistry registry, P2pProperties props) {
        this.registry = registry;
        this.props = props;
    }

    public SearchResult search(Search m) {
        if (m == null) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "payload required");
        }
        List<FileSummary> out = new ArrayList<>();
        if (m.fileId() != null && !m.fileId().isBlank()) {
            FileEntry f = registry.fileMetas.get(m.fileId());
            if (f != null) {
                out.add(summary(f));
            }
        } else if (m.keyword() != null && !m.keyword().isBlank()) {
            String keyword = m.keyword().toLowerCase();
            registry.fileMetas.values().stream()
                    .filter(f -> f.name().toLowerCase().contains(keyword))
                    .sorted(Comparator.comparing(FileEntry::name).thenComparing(FileEntry::fileId))
                    .limit(props.getSearchLimit())
                    .forEach(f -> out.add(summary(f)));
        } else {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "keyword or fileId required");
        }
        return new SearchResult(out);
    }

    public FileMetaResult fileMeta(FileMeta m) {
        if (m == null || m.fileId() == null) {
            throw new ProtocolException(ErrorCode.BAD_REQUEST, "fileId required");
        }
        FileEntry f = registry.fileMetas.get(m.fileId());
        if (f == null) {
            throw new ProtocolException(ErrorCode.FILE_NOT_FOUND, "unknown fileId: " + m.fileId());
        }
        return new FileMetaResult(f);
    }

    private FileSummary summary(FileEntry f) {
        List<Holder> holders = registry.fileHolders.getOrDefault(f.fileId(), Set.of()).stream()
                .filter(registry.peers::containsKey)
                .map(peerId -> new Holder(peerId, registry.scores.getOrDefault(peerId, 0)))
                .sorted(Comparator.comparingInt(Holder::score).reversed()
                        .thenComparing(Holder::peerId))
                .limit(props.getSearchLimit())
                .toList();
        return new FileSummary(f.fileId(), f.name(), f.size(), f.chunkCount(), holders);
    }
}
