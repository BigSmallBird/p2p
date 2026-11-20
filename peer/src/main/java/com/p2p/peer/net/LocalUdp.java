package com.p2p.peer.net;

import java.net.DatagramSocket;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.InterfaceAddress;
import java.net.NetworkInterface;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 本地 UDP 通道：一个固定端口的 socket，STUN 查询、打洞与传输都复用它。
 * 候选地址 = 各网卡 host 地址（srflx 由 STUN 查询后追加）。
 */
public class LocalUdp implements AutoCloseable {

    private static final int MAX_CANDIDATES = 10;

    private final DatagramSocket socket;

    public LocalUdp(int port) throws SocketException {
        this.socket = new DatagramSocket(port);
    }

    public DatagramSocket socket() {
        return socket;
    }

    public int port() {
        return socket.getLocalPort();
    }

    /** 本机非回环 IPv4 网卡地址 + 端口；全失败时退回 127.0.0.1。 */
    public List<String> candidates() {
        int localPort = socket.getLocalPort();
        List<String> out = new ArrayList<>();
        try {
            for (NetworkInterface networkInterface : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (!networkInterface.isUp() || networkInterface.isLoopback() || networkInterface.isVirtual()) {
                    continue;
                }
                for (InterfaceAddress interfaceAddress : networkInterface.getInterfaceAddresses()) {
                    InetAddress address = interfaceAddress.getAddress();
                    if (address instanceof Inet4Address) {
                        String candidate = address.getHostAddress() + ":" + localPort;
                        if (!out.contains(candidate)) {
                            out.add(candidate);
                        }
                    }
                }
                if (out.size() >= MAX_CANDIDATES) {
                    break;
                }
            }
        } catch (SocketException ignored) {
            // 枚举失败时退回回环
        }
        if (out.isEmpty()) {
            out.add("127.0.0.1:" + localPort);
        }
        return out.subList(0, Math.min(out.size(), MAX_CANDIDATES));
    }

    @Override
    public void close() {
        socket.close();
    }
}
