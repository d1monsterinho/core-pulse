package com.my.producer;

import com.my.producer.controller.TelemetryController;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@EmbeddedKafka(count = 3)
@DirtiesContext
public class CorePulseProducerApplicationTest {

    @Autowired
    private TelemetryController telemetryController;

    @Autowired
    private KafkaTemplate<String, TelemetryData> kafkaTemplate;

    @Test
    public void contextLoads() {
        assertThat(telemetryController).isNotNull();
        assertThat(kafkaTemplate).isNotNull();
    }
}
