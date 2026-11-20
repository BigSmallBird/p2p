package com.p2p.peer.runtime;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;

/** 启动流程（非阻塞）：绑 UDP → 扫描共享目录 → 连信令注册；页面由 Tomcat 提供。 */
@Component
public class PeerStartup implements CommandLineRunner {

    private final PeerState state;

    @Value("${server.port:8081}")
    private int webPort;

    public PeerStartup(PeerState state) {
        this.state = state;
    }

    @Override
    public void run(String... args) throws Exception {
        state.start();
        System.out.println("========================================");
        System.out.println(" P2P Peer 已启动");
        System.out.println(" peerId   : " + state.peerId());
        System.out.println(" UDP      : " + String.join(", ", state.candidates()));
        System.out.println(" 共享文件 : " + state.files().size() + " 个");
        System.out.println(" 信令服务 : " + state.signalingUrl());
        System.out.println(" 本地页面 : http://localhost:" + webPort + "/");
        System.out.println("========================================");
    }
}
