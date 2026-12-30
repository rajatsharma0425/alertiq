package io.github.rajatsharma0425.alertiq.ingestion;

import io.github.rajatsharma0425.alertiq.common.AlertEvent;

import java.util.Optional;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
class IngestionService {
    
    private final AlertEventFactory alertEventFactory;
    private final AlertDeduplicator alertDeduplicator;
    private final AlertPublisher alertPublisher;

    IngestionService(AlertEventFactory alertEventFactory,
                     AlertDeduplicator alertDeduplicator,
                     AlertPublisher alertPublisher) {
        this.alertEventFactory = alertEventFactory;
        this.alertDeduplicator = alertDeduplicator;
        this.alertPublisher = alertPublisher;
    }

    UUID ingest(AlertRequest request, String source) {
        AlertEvent event = alertEventFactory.create(request, source);
        Optional<UUID> existing = alertDeduplicator.claim(event);
        if (existing.isPresent()) {
            return existing.get();
        }
        try {
            alertPublisher.publish(event);
        } catch (RuntimeException e) {
            alertDeduplicator.release(event);
            throw e;
        }
        return event.alertId();
    }
}
