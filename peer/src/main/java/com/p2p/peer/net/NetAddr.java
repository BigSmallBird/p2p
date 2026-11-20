package com.p2p.peer.net;

import java.net.InetSocketAddress;

/** "ip:port" 字符串与 InetSocketAddress 的互转。 */
public final class NetAddr {

    private NetAddr() {
    }

    public static InetSocketAddress parse(String addr) {
        if (addr == null || addr.isBlank()) {
            throw new IllegalArgumentException("address is blank");
        }
        String text = addr.trim();
        int idx = text.lastIndexOf(':');
        if (idx <= 0 || idx == text.length() - 1) {
            throw new IllegalArgumentException("invalid address: " + addr);
        }
        String host = text.substring(0, idx);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        int port = Integer.parseInt(text.substring(idx + 1));
        if (port < 1 || port > 65535) {
            throw new IllegalArgumentException("invalid port: " + addr);
        }
        return new InetSocketAddress(host, port);
    }
}
