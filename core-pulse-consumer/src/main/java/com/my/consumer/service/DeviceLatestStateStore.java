package com.my.consumer.service;

import com.my.consumer.DeviceSnapshot;
import com.my.consumer.TelemetryData;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Service
public class DeviceLatestStateStore extends AbstractConsumerSeekAware {
    public static final String TELEMETRY_LATEST_STATE_TOPIC = "core-pulse-device-latest-state";

    private final Map<String, DeviceSnapshot> stateByDevice = new ConcurrentHashMap<>();

    @Override
    public void onPartitionsAssigned(
            Map<TopicPartition, Long> assignments,
            ConsumerSeekCallback callback) {
        super.onPartitionsAssigned(assignments, callback);
        callback.seekToBeginning(assignments.keySet());

        log.info("Reset {} state partitions to offset 0 to hydrate local state cache", assignments.size());
    }

    @KafkaListener(
            topics = TELEMETRY_LATEST_STATE_TOPIC,
            groupId = "${spring.application.name}-state-sync-${core-pulse.instance-id:${server.port}}",
            properties = "spring.json.value.default.type=com.my.consumer.DeviceSnapshot"
    )
    public void syncState(
            @Header(KafkaHeaders.RECEIVED_KEY) String deviceId,
            @Payload(required = false) DeviceSnapshot snapshot) {

        if (snapshot == null) {
            stateByDevice.remove(deviceId);
            log.info("Synced tombstone: evicted device={} from local state cache", deviceId);
            return;
        }

        stateByDevice.merge(
                deviceId,
                snapshot,
                (existing, incoming) -> incoming.totalMessages() >= existing.totalMessages() ? incoming : existing
        );
        log.debug("Synced state for device={} | totalMessages={}", deviceId, snapshot.totalMessages());
    }

    public DeviceSnapshot nextSnapshot(TelemetryData data) {
        return stateByDevice.compute(data.deviceId(), (_, existing) -> {
            long nextCount = (existing == null) ? 1L : existing.totalMessages() + 1L;
            return new DeviceSnapshot(
                    data.deviceId(),
                    nextCount,
                    data.cpuUsage(),
                    data.memoryUsage(),
                    data.timestamp()
            );
        });
    }

    public void evict(String deviceId) {
        stateByDevice.remove(deviceId);
    }

    public Map<String, Long> getDeviceMessageCountsSnapshot() {
        Map<String, Long> counts = new HashMap<>();
        stateByDevice.forEach((deviceId, snapshot) -> counts.put(deviceId, snapshot.totalMessages()));
        return Collections.unmodifiableMap(counts);
    }
}
