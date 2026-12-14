package com.my.consumer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "core-pulse.kafka.compaction")
public record KafkaCompactionProperties (
        String segmentMsConfig,
        String minCleanDirtyRatioConfig,
        String deleteRetentionMsConfig
) {
}
