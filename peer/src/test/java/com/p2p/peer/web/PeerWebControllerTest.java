package com.p2p.peer.web;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "peer.id=33333333-3333-3333-3333-333333333333"
})
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_EACH_TEST_METHOD)
class PeerWebControllerTest {

    static final Path SHARED = createShared();

    static Path createShared() {
        try {
            Path dir = Files.createTempDirectory("p2p-peer-ui");
            Files.write(dir.resolve("demo.txt"), "hello".getBytes());
            return dir;
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("peer.shared-dirs[0]", SHARED::toString);
    }

    @Autowired
    TestRestTemplate rest;

    @Test
    void pageShowsPeerInfoAndIndexedFiles() {
        String html = rest.getForObject("/", String.class);

        assertThat(html).contains("P2P Peer");
        assertThat(html).contains("33333333-3333-3333-3333-333333333333");
        assertThat(html).contains("共享文件夹");
        assertThat(html).contains("浏览选择目录");
        assertThat(html).contains("demo.txt");
        assertThat(html).contains(SHARED.toString());
    }
}
