package com.p2p.peer.runtime;

import com.p2p.peer.config.PeerProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PeerStateTest {

    @Test
    void rejectsNonWebSocketUrl() {
        PeerState state = new PeerState(new PeerProperties());

        assertThatThrownBy(() -> state.setSignalingUrl("http://127.0.0.1:8080/ws"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ws://");
    }

    @Test
    void rejectsMalformedUrl() {
        PeerState state = new PeerState(new PeerProperties());

        assertThatThrownBy(() -> state.setSignalingUrl("not a url"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void storesValidUrlBeforeStartup() {
        PeerState state = new PeerState(new PeerProperties());

        state.setSignalingUrl("ws://192.168.1.20:8080/ws");

        assertThat(state.signalingUrl()).isEqualTo("ws://192.168.1.20:8080/ws");
    }
}
