package com.my.consumer.service;

import com.my.consumer.DeviceSnapshot;
import com.my.consumer.TelemetryData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
public class TelemetryConsumerServiceTest {

    private static final String TELEMETRY_LATEST_STATE_TOPIC = "core-pulse-device-latest-state";

    @Mock
    private KafkaTemplate<Object, Object> kafkaTemplate;

    private TelemetryConsumerService telemetryConsumerService;

    @BeforeEach
    public void setUp() {
        telemetryConsumerService = new TelemetryConsumerService(new DeviceLatestStateStore(), kafkaTemplate);
    }

    @Test
    public void consume_shouldIncrementMessageCountAndPublishDeviceSnapshotToKafka() {
        TelemetryData telemetryData = new TelemetryData("server_01", 25.5, 1421.2, 1795549802L);

        telemetryConsumerService.consume(telemetryData, 0, 10L);

        Map<String, Long> countsSnapshot = telemetryConsumerService.getDeviceMessageCountsSnapshot();
        assertThat(countsSnapshot)
                .hasSize(1)
                .containsEntry("server_01", 1L);

        DeviceSnapshot expectedSnapshot = new DeviceSnapshot("server_01", 1L, 25.5, 1421.2, 1795549802L);
        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_01", expectedSnapshot);
    }

    @Test
    public void consume_shouldTrackCumulativeCountAndPublishUpdatedSnapshotForSameDevice() {
        TelemetryData firstMessage = new TelemetryData("server_01", 20.0, 1000.0, 1795549800L);
        TelemetryData secondMessage = new TelemetryData("server_01", 40.0, 2000.0, 1795549810L);

        telemetryConsumerService.consume(firstMessage, 0, 1L);
        telemetryConsumerService.consume(secondMessage, 0, 2L);

        Map<String, Long> countsSnapshot = telemetryConsumerService.getDeviceMessageCountsSnapshot();
        assertThat(countsSnapshot)
                .hasSize(1)
                .containsEntry("server_01", 2L);

        DeviceSnapshot firstSnapshot = new DeviceSnapshot("server_01", 1L, 20.0, 1000.0, 1795549800L);
        DeviceSnapshot secondSnapshot = new DeviceSnapshot("server_01", 2L, 40.0, 2000.0, 1795549810L);

        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_01", firstSnapshot);
        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_01", secondSnapshot);
    }

    @Test
    public void consume_shouldIncrementMessageCountForGivenDeviceById() {
        telemetryConsumerService.consume(new TelemetryData("server_01", 25.5, 1421.2, 1795549802L), 0, 0L);
        telemetryConsumerService.consume(new TelemetryData("server_02", 34.3, 2221.9, 1795549805L), 0, 1L);
        telemetryConsumerService.consume(new TelemetryData("server_02", 36.7, 2475.7, 1795549810L), 0, 2L);

        Map<String, Long> countsSnapshot = telemetryConsumerService.getDeviceMessageCountsSnapshot();

        assertThat(countsSnapshot)
                .hasSize(2)
                .containsEntry("server_01", 1L)
                .containsEntry("server_02", 2L);

        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_01",
                new DeviceSnapshot("server_01", 1L, 25.5, 1421.2, 1795549802L));
        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_02",
                new DeviceSnapshot("server_02", 1L, 34.3, 2221.9, 1795549805L));
        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_02",
                new DeviceSnapshot("server_02", 2L, 36.7, 2475.7, 1795549810L));
    }

    @ParameterizedTest
    @ValueSource(doubles = {-5.0, -0.01, 100.01, 150.0})
    public void consume_shouldThrowIllegalArgumentException_whenCpuUsageIsOutOfRange(double invalidCpuUsage) {
        TelemetryData invalidData = new TelemetryData("node-01", invalidCpuUsage, 1024.0, 1795549800L);

        assertThatThrownBy(() -> telemetryConsumerService.consume(invalidData, 0, 10L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("CPU-usage must be between 0% and 100%");

        verifyNoInteractions(kafkaTemplate);
        assertThat(telemetryConsumerService.getDeviceMessageCountsSnapshot()).isEmpty();
    }

    @Test
    public void consume_shouldThrowIllegalArgumentException_whenCpuUsageIsNegative() {
        TelemetryData invalidData = new TelemetryData("node-01", -5.0, 1024.0, System.currentTimeMillis());

        assertThatThrownBy(() -> telemetryConsumerService.consume(invalidData, 0, 10L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("CPU-usage must be between 0% and 100%");

        verifyNoInteractions(kafkaTemplate);
        assertThat(telemetryConsumerService.getDeviceMessageCountsSnapshot()).isEmpty();
    }

    @Test
    public void consume_shouldThrowIllegalArgumentException_whenCpuUsageExceedsMaximum() {
        TelemetryData invalidData = new TelemetryData("node-01", 100.5, 1024.0, System.currentTimeMillis());

        assertThatThrownBy(() -> telemetryConsumerService.consume(invalidData, 0, 10L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("CPU-usage must be between 0% and 100%");

        verifyNoInteractions(kafkaTemplate);
        assertThat(telemetryConsumerService.getDeviceMessageCountsSnapshot()).isEmpty();
    }

    @Test
    public void consume_shouldThrowIllegalArgumentException_whenMemoryUsageIsNegative() {
        TelemetryData invalidData = new TelemetryData("node-01", 50.0, -1.0, System.currentTimeMillis());

        assertThatThrownBy(() -> telemetryConsumerService.consume(invalidData, 0, 10L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("RAM-usage must be positive");

        verifyNoInteractions(kafkaTemplate);
        assertThat(telemetryConsumerService.getDeviceMessageCountsSnapshot()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(doubles = {0.0, 50.0, 100.0})
    public void consume_shouldProcessTelemetry_whenCpuUsageIsAtBoundariesOrValid(double validCpuUsage) {
        TelemetryData validData = new TelemetryData("server_01", validCpuUsage, 1024.0, 1795549802L);

        telemetryConsumerService.consume(validData, 1, 5L);

        DeviceSnapshot expectedSnapshot = new DeviceSnapshot("server_01", 1L, validCpuUsage, 1024.0, 1795549802L);
        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_01", expectedSnapshot);
        assertThat(telemetryConsumerService.getDeviceMessageCountsSnapshot())
                .containsEntry("server_01", 1L);
    }

    @Test
    public void consume_shouldProcessTelemetry_whenMemoryUsageIsZero() {
        TelemetryData validData = new TelemetryData("server_01", 50.0, 0.0, 1795549802L);

        telemetryConsumerService.consume(validData, 0, 1L);

        DeviceSnapshot expectedSnapshot = new DeviceSnapshot("server_01", 1L, 50.0, 0.0, 1795549802L);
        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_01", expectedSnapshot);
        assertThat(telemetryConsumerService.getDeviceMessageCountsSnapshot())
                .containsEntry("server_01", 1L);
    }

    @Test
    public void getDeviceMessageCountsSnapshot_shouldReturnEmptyMap_whenNoTelemetryConsumed() {
        Map<String, Long> countsSnapshot = telemetryConsumerService.getDeviceMessageCountsSnapshot();

        assertThat(countsSnapshot).isEmpty();
    }

    @Test
    public void getDeviceCounts_shouldReturnImmutableMap() {
        Map<String, Long> countsSnapshot = telemetryConsumerService.getDeviceMessageCountsSnapshot();

        assertThatThrownBy(() -> countsSnapshot.put("server_99", 99L))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void removeDeviceAndPublishTombstone_shouldRemoveDeviceFromCountsAndPublishTombstone() {
        telemetryConsumerService.consume(new TelemetryData("server_01", 25.5, 1421.2, 1795549802L), 0, 0L);
        telemetryConsumerService.consume(new TelemetryData("server_02", 34.3, 2221.9, 1795549805L), 0, 1L);

        telemetryConsumerService.removeDeviceAndPublishTombstone("server_01");

        Map<String, Long> countsSnapshot = telemetryConsumerService.getDeviceMessageCountsSnapshot();
        assertThat(countsSnapshot)
                .hasSize(1)
                .doesNotContainKey("server_01")
                .containsEntry("server_02", 1L);

        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "server_01", null);
    }

    @Test
    public void removeDeviceAndPublishTombstone_shouldPublishTombstone_whenDeviceDoesNotExist() {
        telemetryConsumerService.removeDeviceAndPublishTombstone("non_existent_device");

        Map<String, Long> countsSnapshot = telemetryConsumerService.getDeviceMessageCountsSnapshot();
        assertThat(countsSnapshot).isEmpty();

        verify(kafkaTemplate).send(TELEMETRY_LATEST_STATE_TOPIC, "non_existent_device", null);
    }
}
