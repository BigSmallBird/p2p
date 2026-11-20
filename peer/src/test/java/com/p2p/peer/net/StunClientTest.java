package com.p2p.peer.net;

import com.p2p.server.stun.StunServer;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;

import static org.assertj.core.api.Assertions.assertThat;

class StunClientTest {

    @Test
    void discoversObservedAddress() throws Exception {
        StunServer stun = new StunServer(0);
        stun.start();
        LocalUdp udp = new LocalUdp(0);
        try {
            var result = StunClient.query(udp.socket(),
                    new InetSocketAddress("127.0.0.1", stun.port()), 1000);

            assertThat(result).isPresent();
            assertThat(result.get().publicAddr()).isEqualTo("127.0.0.1:" + udp.port());
            assertThat(stun.queries()).isEqualTo(1);
        } finally {
            udp.close();
            stun.close();
        }
    }
}
