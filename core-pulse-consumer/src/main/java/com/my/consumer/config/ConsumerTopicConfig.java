package com.my.consumer.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@EnableConfigurationProperties(KafkaCompactionProperties.class)
public class ConsumerTopicConfig {

    @Bean
    public NewTopic telemetryTopic(
            @Value("${core-pulse.kafka.topic.partitions:3}") int partitions,
            @Value("${core-pulse.kafka.topic.replicas:3}") int replicas) {
        return TopicBuilder.name("core-pulse-telemetry")
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    public NewTopic telemetryDltTopic(
            @Value("${core-pulse.kafka.topic.partitions:3}") int partitions,
            @Value("${core-pulse.kafka.topic.replicas:3}") int replicas) {
        return TopicBuilder.name("core-pulse-telemetry-dlt")
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }

    @Bean
    public NewTopic deviceLatestStateTopic(KafkaCompactionProperties compactionProperties, @Value("${core-pulse.kafka.topic.replicas:3}") int replicas) {
        return TopicBuilder.name("core-pulse-device-latest-state")
                .partitions(2)
                .replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .config(TopicConfig.SEGMENT_MS_CONFIG, compactionProperties.segmentMsConfig())
                .config(TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG, compactionProperties.minCleanDirtyRatioConfig())
                .config(TopicConfig.DELETE_RETENTION_MS_CONFIG, compactionProperties.deleteRetentionMsConfig())
                .build();
    }
}
