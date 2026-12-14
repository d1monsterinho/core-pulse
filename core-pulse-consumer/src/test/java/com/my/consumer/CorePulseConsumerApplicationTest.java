package com.my.consumer;

import com.my.consumer.controller.StatisticsController;
import com.my.consumer.service.TelemetryConsumerService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(properties = "core-pulse.kafka.topic.replicas=1")
@EmbeddedKafka(count = 1)
@DirtiesContext
public class CorePulseConsumerApplicationTest {

    @Autowired
    private StatisticsController statisticsController;

    @Autowired
    private TelemetryConsumerService telemetryConsumerService;

    @Test
    public void contextLoads() {
        assertThat(statisticsController).isNotNull();
        assertThat(telemetryConsumerService).isNotNull();
    }
}
