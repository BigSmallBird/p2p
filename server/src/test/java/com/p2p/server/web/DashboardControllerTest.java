package com.p2p.server.web;

import com.p2p.protocol.Messages.FileEntry;
import com.p2p.server.store.PeerSession;
import com.p2p.server.store.SessionRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.annotation.DirtiesContext;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "p2p.stun-enabled=false"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class DashboardControllerTest {

    static final String PEER_ID = "11111111-1111-1111-1111-111111111111";
    static final String FILE_ID = "f".repeat(64);

    @Autowired
    TestRestTemplate rest;

    @Autowired
    SessionRegistry registry;

    @Test
    void dashboardShowsOnlinePeersAndFileIndex() {
        long now = System.currentTimeMillis();
        registry.peers.put(PEER_ID, new PeerSession(PEER_ID, null, null,
                List.of("10.0.0.2:40002"), now));
        registry.scores.put(PEER_ID, 7);
        registry.peerFiles.put(PEER_ID, new HashSet<>(Set.of(FILE_ID)));

        FileEntry file = new FileEntry(FILE_ID, "movie.mp4", 1024, 256, 4,
                List.of("a".repeat(64), "b".repeat(64), "c".repeat(64), "d".repeat(64)));
        registry.fileMetas.put(FILE_ID, file);
        registry.fileHolders.put(FILE_ID, new HashSet<>(Set.of(PEER_ID)));

        String html = rest.getForObject("/", String.class);

        assertThat(html).contains("在线设备");
        assertThat(html).contains("文件索引");
        assertThat(html).contains(PEER_ID);
        assertThat(html).contains("10.0.0.2:40002");
        assertThat(html).contains("movie.mp4");
        assertThat(html).contains("7");                 // 积分
    }
}
