package com.my.consumer.service;

import com.my.consumer.DeviceSnapshot;
import com.my.consumer.TelemetryData;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class DeviceLatestStateStoreTest {
    private final DeviceLatestStateStore stateStore = new DeviceLatestStateStore();

    @Test
    void syncState_shouldContinueCounterFromSyncedSnapshotOnFailover() {
        stateStore.syncState("server-01", new DeviceSnapshot("server-01", 5L, 40.0, 2048.0, 1000L));

        DeviceSnapshot next = stateStore.nextSnapshot(new TelemetryData("server-01", 55.0, 2048.0, 2000L));

        assertThat(next.totalMessages()).isEqualTo(6L);
        assertThat(stateStore.getDeviceMessageCountsSnapshot()).containsEntry("server-01", 6L);
    }

    @Test
    void syncState_shouldIgnoreStaleLoopbackAndEvictOnTombstone() {
        stateStore.nextSnapshot(new TelemetryData("server-01", 30.0, 1024.0, 1000L));
        stateStore.nextSnapshot(new TelemetryData("server-01", 35.0, 1024.0, 2000L));

        stateStore.syncState("server-01", new DeviceSnapshot("server-01", 1L, 30.0, 1024.0, 1000L));
        assertThat(stateStore.getDeviceMessageCountsSnapshot()).containsEntry("server-01", 2L);

        stateStore.syncState("server-01", null);
        assertThat(stateStore.getDeviceMessageCountsSnapshot()).doesNotContainKey("server-01");
    }
}
