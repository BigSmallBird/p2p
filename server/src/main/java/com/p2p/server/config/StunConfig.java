package com.p2p.server.config;

import com.p2p.server.stun.StunServer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;

/** mini-STUN 接入 Spring 生命周期：随应用启动/停止，可配置关闭。 */
@Configuration
public class StunConfig {

    @Bean(initMethod = "start", destroyMethod = "close")
    @ConditionalOnProperty(name = "p2p.stun-enabled", havingValue = "true", matchIfMissing = true)
    public StunServer stunServer(P2pProperties props) throws IOException {
        return new StunServer(props.getStunPort());
    }
}
