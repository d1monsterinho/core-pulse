package com.my.consumer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@EnableConfigurationProperties(KafkaCompactionProperties.class)
public class ConsumerTopicConfig {

    @Bean
    public NewTopic deviceLatestStateTopic(KafkaCompactionProperties compactionProperties) {
        return TopicBuilder.name("core-pulse-device-latest-state")
                .partitions(2)
                .replicas(1)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .config(TopicConfig.SEGMENT_MS_CONFIG, compactionProperties.segmentMsConfig())
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, compactionProperties.minCleanDirtyRatioConfig())
                .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, compactionProperties.deleteRetentionMsConfig())
                .build();
    }
}
