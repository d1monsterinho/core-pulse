package com.my.consumer;

public record DeviceSnapshot (
        String deviceId,
        long totalMessages,
        double lastCpuUsage,
        double lastMemoryUsage,
        long snapshotTimestamp
) {
}
