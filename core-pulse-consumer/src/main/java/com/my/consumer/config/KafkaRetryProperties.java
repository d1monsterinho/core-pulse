package com.my.consumer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "core-pulse.kafka.retry")
public record KafkaRetryProperties(
        long intervalMs,
        long maxAttempts
) {
}
