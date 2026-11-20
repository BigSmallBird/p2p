package com.p2p.relay;

/** 中继服务入口：java -jar relay-1.0.0.jar [--port=9000] [--idle-seconds=120] */
public final class RelayMain {

    private RelayMain() {
    }

    public static void main(String[] args) throws Exception {
        int port = 9000;
        long idleSeconds = 120;
        for (String arg : args) {
            if (arg.startsWith("--port=")) {
                port = Integer.parseInt(arg.substring("--port=".length()));
            } else if (arg.startsWith("--idle-seconds=")) {
                idleSeconds = Long.parseLong(arg.substring("--idle-seconds=".length()));
            }
        }

        RelayServer server = new RelayServer(port, idleSeconds * 1000, 5_000);
        server.start();
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "relay-shutdown"));

        // 接收线程是 daemon，主线程保持存活
        Thread.currentThread().join();
    }
}
