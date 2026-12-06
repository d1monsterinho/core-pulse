package com.my.consumer.service;

import com.my.consumer.TelemetryData;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Slf4j
@Service
public class TelemetryConsumerService {
    private static final String TOPIC = "core-pulse-telemetry";

    private final Map<String, LongAdder> deviceMessageCounts = new ConcurrentHashMap<>();

    @KafkaListener(topics = TOPIC, groupId = "${spring.kafka.consumer.group-id}")
    public void consume(TelemetryData data) {
        validateTelemetry(data);

        deviceMessageCounts
                .computeIfAbsent(data.deviceId(), _ -> new LongAdder())
                .increment();

        log.info("Successfully captured and processed telemetry message from device={}, CPU-usage={}, RAM-usage={}, timestamp={}",
                data.deviceId(), data.cpuUsage(), data.memoryUsage(), data.timestamp());
    }

    public Map<String, Long> getDeviceMessageCountsSnapshot() {
        Map<String, Long> snapshot = new ConcurrentHashMap<>();
        deviceMessageCounts.forEach((deviceId, count) -> snapshot.put(deviceId, count.sum()));

        return Collections.unmodifiableMap(snapshot);
    }

    private void validateTelemetry(TelemetryData data) {
        if (data.cpuUsage() < 0 || data.cpuUsage() > 100) {
            log.error("Received invalid CPU-usage telemetry data: {}%", data.cpuUsage());
            throw new IllegalArgumentException("CPU-usage must be between 0% and 100%");
        } else if (data.memoryUsage() < 0) {
            log.error("Received invalid RAM-usage telemetry data: {} MB", data.memoryUsage());
            throw new IllegalArgumentException("RAM-usage must be positive");
        }
    }
}
