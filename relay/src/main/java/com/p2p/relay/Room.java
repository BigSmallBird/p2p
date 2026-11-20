package com.p2p.relay;

import java.net.InetSocketAddress;
import java.util.UUID;

/** 双人房间：最多两个不同 peerId 的成员，按最近一次 ATTACH 的源地址转发。 */
final class Room {

    final UUID id;
    private Member first;
    private Member second;
    private volatile long lastActivity = System.currentTimeMillis();

    Room(UUID id) {
        this.id = id;
    }

    synchronized Member findByPeerId(String peerId) {
        if (first != null && first.peerId.equals(peerId)) {
            return first;
        }
        if (second != null && second.peerId.equals(peerId)) {
            return second;
        }
        return null;
    }

    synchronized Member findByAddress(InetSocketAddress address) {
        if (first != null && first.address.equals(address)) {
            return first;
        }
        if (second != null && second.address.equals(address)) {
            return second;
        }
        return null;
    }

    synchronized boolean add(String peerId, InetSocketAddress address) {
        if (size() >= 2) {
            return false;
        }
        Member member = new Member(peerId, address);
        if (first == null) {
            first = member;
        } else {
            second = member;
        }
        return true;
    }

    synchronized void remove(Member member) {
        if (member == first) {
            first = null;
        } else if (member == second) {
            second = null;
        }
    }

    synchronized int size() {
        return (first != null ? 1 : 0) + (second != null ? 1 : 0);
    }

    synchronized Member other(Member member) {
        if (member == first) {
            return second;
        }
        if (member == second) {
            return first;
        }
        return null;
    }

    void touch() {
        lastActivity = System.currentTimeMillis();
    }

    long lastActivity() {
        return lastActivity;
    }

    synchronized String stats() {
        long packets = 0;
        long bytes = 0;
        for (Member member : new Member[]{first, second}) {
            if (member != null) {
                packets += member.packetsForwarded;
                bytes += member.bytesForwarded;
            }
        }
        return "packets=" + packets + " bytes=" + bytes + " members=" + size();
    }

    static final class Member {
        final String peerId;
        volatile InetSocketAddress address;
        volatile long lastSeen = System.currentTimeMillis();
        long packetsForwarded;
        long bytesForwarded;

        Member(String peerId, InetSocketAddress address) {
            this.peerId = peerId;
            this.address = address;
        }
    }
}
