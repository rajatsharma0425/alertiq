package io.github.rajatsharma0425.alertiq.ingestion;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;
import io.github.rajatsharma0425.alertiq.common.ServiceUnavailableException;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
class IngestionServiceTest {

    private static final String SOURCE = "payments";

    @Mock
    AlertEventFactory alertEventFactory;

    @Mock
    AlertDeduplicator alertDeduplicator;

    @Mock
    AlertPublisher alertPublisher;

    @InjectMocks
    IngestionService ingestionService;

    private final AlertRequest request = new AlertRequest(
            "DbConnectionTimeout", "CRITICAL", "Timed out", Map.of("env", "prod"), Instant.now());

    private final AlertEvent event = new AlertEvent(
            UUID.randomUUID(), SOURCE, "fingerprint", "DbConnectionTimeout", "CRITICAL",
            "Timed out", Map.of("env", "prod"), Instant.now(), Instant.now());

    @Test
    void newAlertIsPublishedAndItsOwnAlertIdIsReturned() {
        when(alertEventFactory.create(request, SOURCE)).thenReturn(event);
        when(alertDeduplicator.claim(event)).thenReturn(Optional.empty());

        UUID result = ingestionService.ingest(request, SOURCE);

        assertThat(result).isEqualTo(event.alertId());
        InOrder order = inOrder(alertDeduplicator, alertPublisher);
        order.verify(alertDeduplicator).claim(event);
        order.verify(alertPublisher).publish(event);
        verify(alertDeduplicator, never()).release(any());
    }

    @Test
    void duplicateReturnsStoredAlertIdAndDoesNotPublish() {
        UUID storedAlertId = UUID.randomUUID();
        when(alertEventFactory.create(request, SOURCE)).thenReturn(event);
        when(alertDeduplicator.claim(event)).thenReturn(Optional.of(storedAlertId));

        UUID result = ingestionService.ingest(request, SOURCE);

        assertThat(result).isEqualTo(storedAlertId);
        assertThat(result).isNotEqualTo(event.alertId());
        verifyNoInteractions(alertPublisher);
        verify(alertDeduplicator, never()).release(any());
    }

    @Test
    void failedPublishReleasesTheKeyAndRethrows() {
        ServiceUnavailableException failure =
                new ServiceUnavailableException("kafka down", new RuntimeException("boom"));
        when(alertEventFactory.create(request, SOURCE)).thenReturn(event);
        when(alertDeduplicator.claim(event)).thenReturn(Optional.empty());
        doThrow(failure).when(alertPublisher).publish(event);

        assertThatThrownBy(() -> ingestionService.ingest(request, SOURCE)).isSameAs(failure);

        verify(alertDeduplicator).release(event);
    }

    @Test
    void unexpectedErrorDuringPublishAlsoReleasesTheKey() {
        IllegalStateException failure = new IllegalStateException("unexpected");
        when(alertEventFactory.create(request, SOURCE)).thenReturn(event);
        when(alertDeduplicator.claim(event)).thenReturn(Optional.empty());
        doThrow(failure).when(alertPublisher).publish(event);

        assertThatThrownBy(() -> ingestionService.ingest(request, SOURCE)).isSameAs(failure);

        verify(alertDeduplicator).release(event);
    }

    @Test
    void invalidRequestNeverTouchesRedisOrKafka() {
        when(alertEventFactory.create(request, SOURCE))
                .thenThrow(new io.github.rajatsharma0425.alertiq.common.BadRequestException("bad"));

        assertThatThrownBy(() -> ingestionService.ingest(request, SOURCE))
                .isInstanceOf(io.github.rajatsharma0425.alertiq.common.BadRequestException.class);

        verifyNoInteractions(alertDeduplicator, alertPublisher);
    }
}