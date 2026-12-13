package com.my.consumer.service;

import com.my.consumer.TelemetryData;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Slf4j
@Service
public class TelemetryConsumerService {
    private static final String TOPIC = "core-pulse-telemetry";
    private static final double MIN_CPU_USAGE = 0;
    private static final double MAX_CPU_USAGE = 100;
    private static final double MIN_MEMORY_USAGE = 0;
    private static final String CPU_USAGE_VALIDATION_ERROR = "CPU-usage must be between 0% and 100%";
    private static final String MEMORY_USAGE_VALIDATION_ERROR = "RAM-usage must be positive";

    private final Map<String, LongAdder> deviceMessageCounts = new ConcurrentHashMap<>();

    @KafkaListener(topics = TOPIC, groupId = "${spring.kafka.consumer.group-id}")
    public void consume(
            TelemetryData data,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        validateTelemetry(data, partition, offset);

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

    private void validateTelemetry(TelemetryData data, int partition, long offset) {
        validateCpuUsage(data, partition, offset);
        validateMemoryUsage(data, partition, offset);
    }

    private void validateCpuUsage(TelemetryData data, int partition, long offset) {
        double cpuUsage = data.cpuUsage();

        if (cpuUsage >= MIN_CPU_USAGE && cpuUsage <= MAX_CPU_USAGE) {
            return;
        }

        logInvalidTelemetryContext(data, partition, offset);
        log.error("Received invalid CPU-usage telemetry data: {}%", cpuUsage);
        throw new IllegalArgumentException(CPU_USAGE_VALIDATION_ERROR);
    }

    private void validateMemoryUsage(TelemetryData data, int partition, long offset) {
        double memoryUsage = data.memoryUsage();

        if (memoryUsage >= MIN_MEMORY_USAGE) {
            return;
        }

        logInvalidTelemetryContext(data, partition, offset);
        log.error("Received invalid RAM-usage telemetry data: {} MB", memoryUsage);
        throw new IllegalArgumentException(MEMORY_USAGE_VALIDATION_ERROR);
    }

    private void logInvalidTelemetryContext(TelemetryData data, int partition, long offset) {
        log.error("Invalid telemetry data on partition={} offset={} for device={}", partition, offset, data.deviceId());
    }
}

