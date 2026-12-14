package com.my.consumer.service;

import com.my.consumer.DeviceSnapshot;
import com.my.consumer.TelemetryData;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

@Slf4j
@RequiredArgsConstructor
@Service
public class TelemetryConsumerService {
    private static final String MAIN_TELEMETRY_TOPIC = "core-pulse-telemetry";
    private static final String TELEMETRY_LATEST_STATE_TOPIC = "core-pulse-device-latest-state";
    private static final double MIN_CPU_USAGE = 0;
    private static final double MAX_CPU_USAGE = 100;
    private static final double MIN_MEMORY_USAGE = 0;
    private static final String CPU_USAGE_VALIDATION_ERROR = "CPU-usage must be between 0% and 100%";
    private static final String MEMORY_USAGE_VALIDATION_ERROR = "RAM-usage must be positive";

    private final Map<String, LongAdder> deviceMessageCounts = new ConcurrentHashMap<>();
    private final KafkaTemplate<Object, Object> kafkaTemplate;

    @KafkaListener(topics = MAIN_TELEMETRY_TOPIC, groupId = "${spring.kafka.consumer.group-id}")
    public void consume(
            TelemetryData data,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        validateTelemetry(data, partition, offset);

        deviceMessageCounts
                .computeIfAbsent(data.deviceId(), _ -> new LongAdder())
                .increment();

        DeviceSnapshot snapshot = constructDeviceSnapshot(data);

        kafkaTemplate.send(TELEMETRY_LATEST_STATE_TOPIC, snapshot.deviceId(), snapshot);

        log.info("Successfully captured and processed telemetry message from device={}, CPU-usage={}, RAM-usage={}, timestamp={}",
                data.deviceId(), data.cpuUsage(), data.memoryUsage(), data.timestamp());
    }

    public Map<String, Long> getDeviceMessageCountsSnapshot() {
        Map<String, Long> snapshot = new ConcurrentHashMap<>();
        deviceMessageCounts.forEach((deviceId, count) -> snapshot.put(deviceId, count.sum()));

        return Collections.unmodifiableMap(snapshot);
    }

    public void removeDeviceAndPublishTombstone(String deviceId) {
        deviceMessageCounts.remove(deviceId);
        kafkaTemplate.send(TELEMETRY_LATEST_STATE_TOPIC, deviceId, null);

        log.info("Removed device={} from in-memory hash-map and publish tombstone for it in topic={}", deviceId, TELEMETRY_LATEST_STATE_TOPIC);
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

    private DeviceSnapshot constructDeviceSnapshot(TelemetryData data) {
        return new DeviceSnapshot(
                data.deviceId(),
                deviceMessageCounts.get(data.deviceId()).sum(),
                data.cpuUsage(),
                data.memoryUsage(),
                data.timestamp()
        );
    }
}

