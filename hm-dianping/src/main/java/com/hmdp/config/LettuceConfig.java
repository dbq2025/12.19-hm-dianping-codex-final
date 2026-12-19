package com.hmdp.config;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.SocketOptions;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;

@Configuration
public class LettuceConfig {

    @Bean
    public LettuceClientConfigurationBuilderCustomizer lettuceConnectionBounds() {
        return builder -> {
            ClientOptions options = builder.build().getClientOptions().orElseGet(ClientOptions::create);
            SocketOptions socketOptions = options.getSocketOptions().mutate()
                    .connectTimeout(Duration.ofSeconds(1))
                    .build();
            builder.clientOptions(options.mutate()
                    .socketOptions(socketOptions)
                    .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
                    .build());
        };
    }
}
